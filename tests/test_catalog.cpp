// Step 9 / [E3]: the gossiped file catalog.
//  - wire format round trip, and strict rejection of bad / oversized messages
//  - merge rules with a fake clock (newer version wins, ages, tombstones, expiry)
//  - 5 catalogs in a LINE (A-B-C-D-E, each talks only to its neighbours):
//    A's file reaches E, who never talked to A
//  - 5 real peers on localhost: a file on A shows up in E's catalog, E
//    downloads it by name, it survives a relay peer crashing, and when A
//    crashes its entries go away and are not brought back by gossip
//  - no file descriptor leaks
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "check.hpp"
#include "p2p/catalog.hpp"
#include "p2p/file_io.hpp"
#include "p2p/peer.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/wire.hpp"

namespace fs = std::filesystem;
using namespace p2p;
using namespace std::chrono_literals;
using Kind = CatalogEvent::Kind;

static fs::path g_root;

static FileInfo file(const std::string& name, std::uint64_t size = 1000) {
    return FileInfo{Sha256::hash(name), name, size, static_cast<std::uint32_t>(size == 0 ? 0 : (size + kPieceSize - 1) / kPieceSize)};
}

static CatalogRecord rec(const FileInfo& f, const std::string& holder, std::uint64_t version, std::uint32_t age_ms = 0,
                         const std::string& ip = "10.0.0.9", std::uint16_t port = 7009) {
    return CatalogRecord{f, holder, ip, port, version, age_ms};
}

static bool rejected(const std::optional<std::string>& reply) {
    return reply.has_value() && !reply->empty() && static_cast<std::uint8_t>((*reply)[0]) != 0;
}

// ---------------- wire ----------------

static void test_wire_round_trip() {
    const std::vector<CatalogRecord> recs = {rec(file("a.txt"), "peerA", 5, 120), rec(file("b.bin", 0), "peerB", 7)};
    const CatalogRequest u = decode_catalog_request(encode_catalog_update("me", 7000, recs));
    CHECK(u.type == static_cast<std::uint8_t>(MessageType::CatalogUpdate));
    CHECK(u.sender_id == "me" && u.sender_port == 7000);
    CHECK(u.records.size() == 2 && u.records[0].info.name == "a.txt" && u.records[0].version == 5 &&
          u.records[0].age_ms == 120 && u.records[0].ip == "10.0.0.9" && u.records[1].info.piece_count == 0);

    const std::vector<DigestItem> dig = {{Sha256::hash("x"), "peerA", 9, 33}};
    const CatalogRequest d = decode_catalog_request(encode_catalog_digest("me", 7000, dig));
    CHECK(d.type == static_cast<std::uint8_t>(MessageType::CatalogDigest));
    CHECK(d.digest.size() == 1 && d.digest[0].holder_id == "peerA" && d.digest[0].version == 9 && d.digest[0].age_ms == 33);

    std::vector<CatalogRecord> got;
    std::vector<CatalogKey> wants;
    decode_digest_reply(encode_digest_reply(recs, {{Sha256::hash("y"), "peerC"}}), got, wants);
    CHECK(got.size() == 2 && wants.size() == 1 && wants[0].holder_id == "peerC" && wants[0].file_id == Sha256::hash("y"));
    CHECK_THROWS(std::runtime_error, decode_digest_reply(std::string("\x03" "no", 3), got, wants));  // error status
}

static void test_malformed_rejected() {
    const FileInfo ok = file("ok.txt");
    const std::vector<std::string> bad = {
        "",
        std::string(1, '\x06'),                                                        // no sender
        encode_catalog_update("bad id", 7000, {}),                                    // space in sender id
        encode_catalog_update("me", 0, {}),                                           // sender port 0
        encode_catalog_update("me", 7000, {rec(ok, "bad holder", 1)}),                // bad holder id
        encode_catalog_update("me", 7000, {rec(ok, "h", 1, 0, "not-an-ip")}),         // bad IP
        encode_catalog_update("me", 7000, {rec(ok, "h", 1, 0, "10.0.0.1", 0)}),       // port 0
        encode_catalog_update("me", 7000, {rec(ok, "h", 0)}),                         // version 0
        encode_catalog_update("me", 7000, {rec(file("../etc/passwd"), "h", 1)}),      // path traversal
        encode_catalog_update("me", 7000, {rec(FileInfo{Sha256::hash("z"), "z", 10, 11}, "h", 1)}),  // 11 pieces of 10 bytes
        encode_catalog_update("me", 7000, {rec(FileInfo{Sha256::hash("z"), "z", 10, 0}, "h", 1)}),   // data but no pieces
        encode_catalog_update("me", 7000, {rec(ok, "h", 1)}) + "x",                   // extra byte
        encode_catalog_digest("me", 7000, {{Sha256::hash("q"), "h", 0, 0}}),           // digest version 0
    };
    std::string truncated = encode_catalog_update("me", 7000, {rec(ok, "h", 1)});
    truncated.pop_back();
    // A count that says 4097 entries (more than allowed), with nothing behind it.
    ByteWriter too_many;
    too_many.u8(static_cast<std::uint8_t>(MessageType::CatalogUpdate));
    too_many.str("me");
    too_many.u16(7000);
    too_many.u32(kMaxCatalogEntries + 1);
    // A count that lies: says 1000 entries, has 1.
    ByteWriter liar;
    liar.u8(static_cast<std::uint8_t>(MessageType::CatalogDigest));
    liar.str("me");
    liar.u16(7000);
    liar.u32(1000);
    liar.digest(Sha256::hash("q"));
    liar.str("h");
    liar.u64(1);
    liar.u32(0);
    // Oversized: a valid header followed by 2 MiB of padding.
    const std::string huge = encode_catalog_update("me", 7000, {}) + std::string(kMaxCatalogMessage, '\0');

    std::vector<std::string> all = bad;
    all.push_back(truncated);
    all.push_back(too_many.data());
    all.push_back(liar.data());
    all.push_back(huge);
    for (std::size_t i = 1; i < all.size(); ++i) {  // [0] is empty: not even a type byte
        CHECK_THROWS(std::runtime_error, decode_catalog_request(all[i]));
    }

    // The server side answers every one of them with an error status and
    // changes nothing. A non-catalog message is left for someone else.
    CatalogService svc({}, "me", 7000, nullptr, nullptr, nullptr);
    for (std::size_t i = 1; i < all.size(); ++i) CHECK(rejected(svc.handle_tcp(all[i], "10.0.0.2", "10.0.0.1")));
    CHECK(!svc.handle_tcp("", "10.0.0.2", "10.0.0.1").has_value());
    CHECK(!svc.handle_tcp(std::string(1, '\x03'), "10.0.0.2", "10.0.0.1").has_value());  // LIST_FILES
    CHECK(svc.size() == 0);
    // Someone claiming to be us is refused.
    CHECK(rejected(svc.handle_tcp(encode_catalog_update("me", 7000, {rec(ok, "x", 1)}), "10.0.0.2", "10.0.0.1")));
    CHECK(svc.size() == 0);
    // A good one is accepted.
    CHECK(!rejected(svc.handle_tcp(encode_catalog_update("other", 7002, {rec(ok, "x", 1)}), "10.0.0.2", "10.0.0.1")));
    CHECK(svc.size() == 1);
}

// ---------------- merge rules (fake clock) ----------------

static void test_merge_rules() {
    Catalog c("me", 10s);
    const auto t0 = CatalogClock::now();
    const FileInfo f = file("f.txt");

    // New entry: Learned event, via the peer that sent it.
    auto ev = c.merge({rec(f, "A", 5, 1000)}, "B", t0);
    CHECK(ev.size() == 1 && ev[0].kind == Kind::Learned && ev[0].via == "B" && ev[0].holder.peer_id == "A");
    CHECK(c.files(t0).size() == 1 && c.files(t0)[0].holders[0].age_ms == 1000);

    // Same entry again: no event. Older version: ignored (address unchanged).
    CHECK(c.merge({rec(f, "A", 5, 1000)}, "C", t0).empty());
    c.merge({rec(f, "A", 4, 0, "10.9.9.9")}, "C", t0);
    CHECK(c.files(t0)[0].holders[0].addr.ip == "10.0.0.9" && c.files(t0)[0].holders[0].version == 5);
    // Equal version but fresher news: only the age changes.
    c.merge({rec(f, "A", 5, 200)}, "C", t0);
    CHECK(c.files(t0)[0].holders[0].age_ms == 200);
    // Newer version wins (here: A moved to a new address).
    c.merge({rec(f, "A", 6, 0, "10.0.0.50", 7050)}, "C", t0);
    CHECK(c.files(t0)[0].holders[0].addr.ip == "10.0.0.50" && c.files(t0)[0].holders[0].version == 6);

    // Entries about ourselves, or already too old, are ignored.
    CHECK(c.merge({rec(file("mine"), "me", 1)}, "B", t0).empty());
    CHECK(c.merge({rec(file("old"), "Z", 1, 10000)}, "B", t0).empty());
    CHECK(c.size() == 1);

    // Holder left: its entries go at once (tombstone at t0+1s).
    ev = c.remove_holder("A", t0 + 1s);
    CHECK(ev.size() == 1 && ev[0].kind == Kind::Removed);
    CHECK(c.files(t0 + 1s).empty());
    // Gossip from BEFORE it left is refused: at t0+2s, age 1.5 s = news from t0+0.5s.
    CHECK(c.merge({rec(f, "A", 6, 1500)}, "C", t0 + 2s).empty());
    CHECK(c.size() == 0 && c.rejected() == 2);  // (the first one was the too-old "old" entry)
    // News from AFTER it left (it came back) is accepted: age 0.5 s = news from t0+1.5s.
    CHECK(c.merge({rec(f, "A", 6, 500)}, "C", t0 + 2s).size() == 1);
    c.remove_holder("A", t0 + 3s);
    CHECK(c.size() == 0);

    // Expiry: nothing fresh about an entry for > timeout.
    c.merge({rec(file("g"), "G", 1, 0)}, "B", t0 + 20s);
    CHECK(c.expire(t0 + 29s).empty());
    ev = c.expire(t0 + 31s);
    CHECK(ev.size() == 1 && ev[0].kind == Kind::Expired && c.size() == 0);

    // Our own files: listed with us as a holder, new files get higher versions.
    c.set_local({file("own1")});
    c.set_local({file("own1"), file("own2")});
    const auto files = c.files(t0);
    CHECK(files.size() == 2 && files[0].holders[0].self && files[1].holders[0].self);
    CHECK(files[1].holders[0].version > files[0].holders[0].version);
}

static void test_compare() {
    const auto now = CatalogClock::now();
    Catalog a("A", 10s), b("B", 10s);
    a.set_local({file("a1")});
    a.merge({rec(file("x"), "X", 3, 100)}, "Q", now);
    b.merge({rec(file("x"), "X", 2, 100), rec(file("y"), "Y", 1, 100)}, "Q", now);

    // B looks at A's digest: B should send y (A lacks it) and want a1 (B
    // lacks it) and x (A has a newer version).
    std::vector<CatalogRecord> send;
    std::vector<CatalogKey> want;
    b.compare(a.digest(now), "A", now, send, want);
    CHECK(send.size() == 1 && send[0].info.name == "y");
    CHECK(want.size() == 2);
    // A answers with full records; its own has no address yet (the sender fills it in).
    const auto give = a.records(want, now);
    CHECK(give.size() == 2);
    for (const auto& r : give)
        if (r.holder_id == "A") CHECK(r.ip.empty() && r.age_ms == 0);
}

// ---------------- 5 catalogs in a line ----------------

// One push-pull exchange between catalogs `a` (initiator) and `b`, done
// exactly like CatalogService::sync_with but without sockets.
static void exchange(Catalog& a, const std::string& a_id, Catalog& b, const std::string& b_id,
                     CatalogClock::time_point now, const std::unordered_map<std::string, std::string>& ips) {
    auto fill = [&](std::vector<CatalogRecord>& recs) {
        for (auto& r : recs)
            if (r.ip.empty()) { r.ip = ips.at(r.holder_id); r.port = 7000; }
    };
    std::vector<CatalogRecord> send;
    std::vector<CatalogKey> want;
    auto dig = a.digest(now);
    b.compare(dig, a_id, now, send, want);
    fill(send);
    a.merge(send, b_id, now);
    auto give = a.records(want, now);
    fill(give);
    b.merge(give, a_id, now);
}

static void test_line_of_five() {
    const std::vector<std::string> ids = {"A", "B", "C", "D", "E"};
    std::unordered_map<std::string, std::string> ips;
    std::vector<std::unique_ptr<Catalog>> cat;
    for (std::size_t i = 0; i < ids.size(); ++i) {
        ips[ids[i]] = "10.0.0." + std::to_string(i + 1);
        cat.push_back(std::make_unique<Catalog>(ids[i], 10s));
    }
    cat[0]->set_local({file("movie.mkv", 5 * kPieceSize)});
    auto t = CatalogClock::now();

    // Each round, every peer talks ONLY to its right-hand neighbour.
    // E never exchanges anything with A, yet learns A's file in 4 rounds.
    int rounds = 0;
    auto e_knows = [&] {
        for (const auto& f : cat[4]->files(t))
            for (const auto& h : f.holders)
                if (h.addr.peer_id == "A") return f.info.name == "movie.mkv" && h.addr.ip == "10.0.0.1";
        return false;
    };
    while (!e_knows() && rounds < 10) {
        t += 500ms;
        for (std::size_t i = 0; i + 1 < cat.size(); ++i) exchange(*cat[i], ids[i], *cat[i + 1], ids[i + 1], t, ips);
        ++rounds;
    }
    CHECK(e_knows());
    CHECK(rounds <= 4);

    // A's entry stays fresh at E while A keeps gossiping (its age is about
    // the number of hops times the round length, never growing past it).
    for (int i = 0; i < 30; ++i) {
        t += 500ms;
        for (std::size_t j = 0; j + 1 < cat.size(); ++j) exchange(*cat[j], ids[j], *cat[j + 1], ids[j + 1], t, ips);
    }
    CHECK(e_knows());
    CHECK(cat[4]->files(t)[0].holders[0].age_ms <= 4 * 500);

    // A dies: it stops gossiping. B..E keep gossiping among themselves, but
    // nobody can make A's entry younger, so it expires everywhere.
    for (int i = 0; i < 30; ++i) {
        t += 500ms;
        for (std::size_t j = 1; j + 1 < cat.size(); ++j) exchange(*cat[j], ids[j], *cat[j + 1], ids[j + 1], t, ips);
        for (auto& c : cat) c->expire(t);
    }
    for (std::size_t j = 1; j < cat.size(); ++j) CHECK(cat[j]->files(t).empty());
}

// ---------------- 5 real peers on localhost ----------------

struct LogCapture {
    std::mutex mu;
    std::string text;
    bool has(const std::string& needle) {
        std::lock_guard<std::mutex> lock(mu);
        return text.find(needle) != std::string::npos;
    }
};

static void write_random(const fs::path& p, std::size_t size, unsigned seed) {
    std::string s(size, '\0');
    std::uint32_t x = seed * 2654435761u + 7;
    for (char& ch : s) { x = x * 1664525u + 1013904223u; ch = static_cast<char>(x >> 24); }
    fs::create_directories(p.parent_path());
    std::ofstream(p, std::ios::binary).write(s.data(), static_cast<std::streamsize>(s.size()));
}

static bool wait_until(const std::function<bool()>& cond, std::chrono::milliseconds limit) {
    const auto end = std::chrono::steady_clock::now() + limit;
    while (std::chrono::steady_clock::now() < end) {
        if (cond()) return true;
        std::this_thread::sleep_for(20ms);
    }
    return cond();
}

// [OS] Open file descriptors of this process (/dev/fd works on Linux and macOS).
static std::size_t open_fds() {
    std::size_t n = 0;
    for (auto it = fs::directory_iterator("/dev/fd"); it != fs::directory_iterator(); ++it) ++n;
    return n;
}

static std::unique_ptr<Peer> make_peer(const std::string& name, LogCapture& log, const std::vector<std::string>& connect) {
    PeerConfig cfg;
    cfg.port = 0;
    cfg.folder = g_root / name;
    // No multicast, no broadcast: peers only know who they connect to and
    // what PEERS_REQ gossip tells them. Fast timings so the test takes seconds.
    cfg.discovery.multicast = false;
    cfg.discovery.broadcast = false;
    cfg.discovery.hello_interval = 200ms;
    cfg.discovery.peer_timeout = 1500ms;
    cfg.discovery.sync_interval = 500ms;
    cfg.catalog.interval = 200ms;
    cfg.catalog.fanout = 2;
    cfg.catalog.timeout = 3000ms;
    cfg.connect = connect;
    cfg.log = [&log](const std::string& m) {
        std::lock_guard<std::mutex> lock(log.mu);
        log.text += m + "\n";
    };
    auto p = std::make_unique<Peer>(cfg);
    p->start();
    return p;
}

// Holders of `name` in `p`'s catalog (peer ids; "you" for p itself).
static std::vector<std::string> holders(const Peer& p, const std::string& name) {
    std::vector<std::string> out;
    for (const auto& f : p.catalog())
        if (f.info.name == name)
            for (const auto& h : f.holders) out.push_back(h.self ? "you" : h.addr.peer_id);
    return out;
}

static bool holds(const Peer& p, const std::string& name, const std::string& id) {
    for (const auto& h : holders(p, name))
        if (h == id) return true;
    return false;
}

static void test_five_peers() {
    const std::size_t fds_before = open_fds();
    {
        // A chain: each peer is told about the previous one only.
        LogCapture la, lb, lc, ld, le;
        auto A = make_peer("A", la, {});
        auto at = [](const Peer& p) { return "127.0.0.1:" + std::to_string(p.port()); };
        auto B = make_peer("B", lb, {at(*A)});
        auto C = make_peer("C", lc, {at(*B)});
        auto D = make_peer("D", ld, {at(*C)});
        auto E = make_peer("E", le, {at(*D)});
        std::vector<Peer*> all = {A.get(), B.get(), C.get(), D.get(), E.get()};

        const fs::path src = g_root / "outside" / "report.pdf";
        write_random(src, 2 * kPieceSize + 77, 42);
        const FileInfo info = A->share(src);

        // 1) The file on A shows up in E's catalog (and everyone else's).
        CHECK(wait_until([&] {
            for (Peer* p : all)
                if (p != A.get() && !holds(*p, "report.pdf", A->peer_id())) return false;
            return true;
        }, 5s));
        CHECK(le.has("[E3] catalog: learned report.pdf"));
        const auto ecat = E->catalog();
        CHECK(ecat.size() == 1 && ecat[0].info.file_id == info.file_id && ecat[0].info.size == info.size &&
              ecat[0].info.piece_count == 3);
        CHECK(ecat[0].holders[0].addr.ip == "127.0.0.1" && ecat[0].holders[0].addr.port == A->port());

        // 2) E downloads it BY NAME using only the catalog.
        const GetResult r = E->fetch("report.pdf");
        CHECK(sha256_file(g_root / "E" / "report.pdf") == info.file_id);
        CHECK(r.stats.pieces_per_peer.count(at(*A)) == 1);
        CHECK_THROWS(std::runtime_error, E->fetch("report.pdf"));      // already have it
        CHECK_THROWS(std::runtime_error, E->fetch("no-such-file.txt"));
        // E is now a holder too, and the others learn that.
        CHECK(wait_until([&] { return holds(*B, "report.pdf", E->peer_id()); }, 5s));

        // 3) C (in the middle of the chain) crashes. The file must survive:
        //    wait longer than the catalog timeout (3 s), it is still there,
        //    still fresh, because A keeps vouching for it through the others.
        C->stop(/*send_goodbye=*/false);
        std::this_thread::sleep_for(4s);
        for (Peer* p : {B.get(), D.get(), E.get()}) {
            CHECK(holds(*p, "report.pdf", A->peer_id()));
            CHECK(!holds(*p, "report.pdf", C->peer_id()));
        }
        for (const auto& f : B->catalog())
            for (const auto& h : f.holders)
                if (h.addr.peer_id == A->peer_id()) CHECK(h.age_ms < 3000);

        // 4) A (a holder) crashes. Its entries disappear everywhere, and
        //    gossip between the others must not bring them back.
        A->stop(/*send_goodbye=*/false);
        CHECK(wait_until([&] {
            return !holds(*B, "report.pdf", A->peer_id()) && !holds(*D, "report.pdf", A->peer_id()) &&
                   !holds(*E, "report.pdf", A->peer_id());
        }, 6s));
        CHECK(lb.has("[E3] catalog: dropped report.pdf (" + Sha256::to_hex(info.file_id).substr(0, 16) + ") on peer " +
                     A->peer_id() + " at " + at(*A) + " (peer left)"));
        std::this_thread::sleep_for(1500ms);  // several more gossip rounds
        CHECK(!holds(*B, "report.pdf", A->peer_id()) && !holds(*D, "report.pdf", A->peer_id()));
        // ...but the file itself is still on the network, on E.
        CHECK(holds(*B, "report.pdf", E->peer_id()));

        // 5) B gets it from E, the only holder left.
        const GetResult rb = B->fetch(Sha256::to_hex(info.file_id).substr(0, 12));
        CHECK(sha256_file(g_root / "B" / "report.pdf") == info.file_id);
        CHECK(rb.stats.pieces_per_peer.size() == 1 && rb.stats.pieces_per_peer.count(at(*E)) == 1);

        for (Peer* p : all) p->stop();
    }
    // [OS] Every socket opened by servers, gossip rounds and downloads was closed.
    CHECK(open_fds() == fds_before);
}

static void test_tracker_mode_has_no_catalog() {
    PeerConfig cfg;
    cfg.port = 0;
    cfg.folder = g_root / "T";
    cfg.tracker = TrackerAddress{"127.0.0.1", 1};
    Peer p(cfg);
    CHECK_THROWS(std::runtime_error, p.catalog());
    CHECK_THROWS(std::runtime_error, p.fetch("x"));
}

int main() {
    g_root = fs::temp_directory_path() / ("p2p_catalog_test_" + std::to_string(::getpid()));
    fs::remove_all(g_root);
    test_wire_round_trip();
    test_malformed_rejected();
    test_merge_rules();
    test_compare();
    test_line_of_five();
    test_five_peers();
    test_tracker_mode_has_no_catalog();
    fs::remove_all(g_root);
    if (g_failures == 0) std::cout << "All catalog tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
