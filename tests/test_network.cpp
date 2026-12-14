// Integration test: 1 tracker + 3 peers on localhost, each peer with its
// own port and folder, all in one process (each runs its own threads).
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>

#include "check.hpp"
#include "p2p/file_io.hpp"
#include "p2p/framing.hpp"
#include "p2p/peer.hpp"
#include "p2p/tcp_service.hpp"
#include "p2p/tracker.hpp"

namespace fs = std::filesystem;
using namespace p2p;
using namespace std::chrono_literals;

static fs::path g_root;

static void write_random(const fs::path& p, std::size_t size, unsigned seed) {
    std::string s(size, '\0');
    std::uint32_t x = seed * 2654435761u + 7;
    for (char& c : s) { x = x * 1664525u + 1013904223u; c = static_cast<char>(x >> 24); }
    fs::create_directories(p.parent_path());
    std::ofstream(p, std::ios::binary).write(s.data(), static_cast<std::streamsize>(s.size()));
}

// A tracker running in this process on a free port.
struct TestTracker {
    TrackerState state;
    TcpService service;
    explicit TestTracker(std::chrono::seconds timeout = 90s) : state(timeout) {
        service.start(0, [this](const Socket& conn) {
            const std::string ip = remote_ip(conn);
            std::string req;
            while (recv_message(conn, req)) send_message(conn, state.handle_request(req, ip));
        });
    }
    TrackerAddress address() const { return {"127.0.0.1", service.port()}; }
};

static std::unique_ptr<Peer> make_peer(const std::string& name, const TrackerAddress& tracker,
                                       std::chrono::milliseconds interval = 30s) {
    PeerConfig cfg;
    cfg.port = 0;  // any free port
    cfg.folder = g_root / name;
    cfg.tracker = tracker;
    cfg.announce_interval = interval;
    auto p = std::make_unique<Peer>(cfg);
    p->start();
    return p;
}

// Discovery mode: no tracker anywhere. Fast timings so tests take seconds.
// Swept peers listen on a port range private to this test run, and the sweep
// only probes 127.0.0.1 (a test must not scan the real LAN).
static std::uint16_t sweep_base() { return static_cast<std::uint16_t>(40000 + ::getpid() % 20000); }
static constexpr int kSweepPorts = 4;

static DiscoveryConfig fast_discovery() {
    DiscoveryConfig d;
    d.scan_port_first = sweep_base();
    d.scan_port_last = static_cast<std::uint16_t>(sweep_base() + kSweepPorts - 1);
    d.sweep_hosts = {"127.0.0.1"};
    d.hello_interval = 200ms;
    d.peer_timeout = 1500ms;
    return d;
}

static std::unique_ptr<Peer> make_sweep_peer(const std::string& name, int slot) {
    PeerConfig cfg;
    cfg.port = static_cast<std::uint16_t>(sweep_base() + slot);  // inside the swept range
    cfg.folder = g_root / name;
    cfg.discovery = fast_discovery();  // cfg.tracker left empty = discovery mode
    auto p = std::make_unique<Peer>(cfg);
    p->start();
    return p;
}

static bool wait_until(const std::function<bool()>& cond, std::chrono::milliseconds limit) {
    const auto end = std::chrono::steady_clock::now() + limit;
    while (std::chrono::steady_clock::now() < end) {
        if (cond()) return true;
        std::this_thread::sleep_for(20ms);
    }
    return cond();
}

static std::uint32_t seeders_of(Peer& p, const std::string& name) {
    for (const auto& f : p.list())
        if (f.info.name == name) return f.seeders;
    return 0;
}

static void test_three_peers() {
    TestTracker tracker;
    auto A = make_peer("A", tracker.address());
    auto B = make_peer("B", tracker.address());
    auto C = make_peer("C", tracker.address());
    CHECK(B->peers().size() == 3);

    // A shares a file that has a short last piece.
    const fs::path video = g_root / "outside" / "video.bin";
    write_random(video, 3 * kPieceSize + 5, 1);
    const FileInfo info = A->share(video);
    CHECK(fs::exists(g_root / "A" / "video.bin.meta"));
    CHECK(seeders_of(*B, "video.bin") == 1);

    // B downloads by name: the only holder is A.
    const GetResult rb = B->get("video.bin");
    const std::string a_label = "127.0.0.1:" + std::to_string(A->port());
    const std::string b_label = "127.0.0.1:" + std::to_string(B->port());
    CHECK(rb.stats.pieces_downloaded == 4);
    CHECK(rb.stats.pieces_per_peer.size() == 1 && rb.stats.pieces_per_peer.count(a_label) == 1);
    CHECK(sha256_file(g_root / "B" / "video.bin") == info.file_id);
    CHECK(fs::exists(g_root / "B" / "video.bin.meta"));
    // ...and is now seeding it.
    CHECK(seeders_of(*C, "video.bin") == 2);

    // C downloads by ID prefix, from A and/or B in parallel.
    const GetResult rc = C->get(Sha256::to_hex(info.file_id).substr(0, 10));
    std::uint32_t from_ab = 0;
    for (const auto& kv : rc.stats.pieces_per_peer) {
        CHECK(kv.first == a_label || kv.first == b_label);
        from_ab += kv.second;
    }
    CHECK(from_ab == 4);
    CHECK(sha256_file(g_root / "C" / "video.bin") == info.file_id);
    CHECK(seeders_of(*A, "video.bin") == 3);

    // GET_META straight from a peer that only downloaded the file.
    {
        Socket conn = tcp_connect("127.0.0.1", B->port());
        const Metainfo m = fetch_metainfo(conn, info.file_id);
        CHECK(m.file_id == info.file_id && m.name == "video.bin" && m.piece_count() == 4);
        CHECK_THROWS(std::runtime_error, fetch_metainfo(conn, Sha256::hash("unknown")));
    }

    // Errors are reported, not crashes.
    CHECK_THROWS(std::runtime_error, C->get("video.bin"));      // already have it
    CHECK_THROWS(std::runtime_error, C->get("no-such-file"));   // not on the network

    // Fallback: A shares a second file, B gets it, then A CRASHES (no
    // LEAVE). The tracker still lists A, but C must still get the file.
    const fs::path doc = g_root / "outside" / "doc.bin";
    write_random(doc, 3 * kPieceSize, 2);
    A->share(doc);
    B->get("doc.bin");
    A->stop(/*send_leave=*/false);
    CHECK(seeders_of(*C, "doc.bin") == 2);  // tracker hasn't noticed (90 s timeout)
    const GetResult rd = C->get("doc.bin");
    CHECK(rd.stats.pieces_per_peer.size() == 1 && rd.stats.pieces_per_peer.count(b_label) == 1);
    CHECK(sha256_file(g_root / "C" / "doc.bin") == sha256_file(doc));

    // Two different files with the same name: "get" by name must refuse.
    write_random(g_root / "x1" / "same.txt", 500, 3);
    write_random(g_root / "x2" / "same.txt", 500, 4);
    B->share(g_root / "x1" / "same.txt");
    C->share(g_root / "x2" / "same.txt");
    CHECK_THROWS(std::runtime_error, B->get("same.txt"));

    // Never overwrite an unrelated local file with the same name.
    write_random(g_root / "x3" / "clash.txt", 300, 5);
    C->share(g_root / "x3" / "clash.txt");
    write_random(g_root / "B" / "clash.txt", 300, 6);  // B's own, different file
    const auto before = sha256_file(g_root / "B" / "clash.txt");
    CHECK_THROWS(std::invalid_argument, B->get("clash.txt"));
    CHECK(sha256_file(g_root / "B" / "clash.txt") == before);
}

static void test_leave_on_quit() {
    // A clean quit sends LEAVE: the others stop seeing that peer at once.
    TestTracker tracker;
    auto A = make_peer("LA", tracker.address());
    auto B = make_peer("LB", tracker.address());
    write_random(g_root / "outside" / "l.bin", 1000, 8);
    A->share(g_root / "outside" / "l.bin");
    CHECK(B->peers().size() == 2);
    CHECK(seeders_of(*B, "l.bin") == 1);
    A->stop();  // default: send LEAVE
    CHECK(B->peers().size() == 1);
    CHECK(seeders_of(*B, "l.bin") == 0);  // file left the list with its only seeder
}

static void test_restart_reshares_folder() {
    // A peer started on a folder that already has files shares them at once.
    TestTracker tracker;
    write_random(g_root / "R" / "old.bin", 1234, 7);
    auto R = make_peer("R", tracker.address());
    CHECK(R->local_files().size() == 1);
    CHECK(seeders_of(*R, "old.bin") == 1);
}

static void test_reannounce_and_expiry() {
    // Short timings so the test runs in seconds: peers expire after 2 s of
    // silence and re-announce every 300 ms.
    TestTracker tracker(2s);
    auto P = make_peer("P", tracker.address(), 300ms);
    auto Q = make_peer("Q", tracker.address(), 300ms);
    std::this_thread::sleep_for(2500ms);
    CHECK(P->peers().size() == 2);  // still alive thanks to re-announcing
    for (const auto& p : P->peers()) CHECK(p.seconds_since_seen <= 1);

    Q->stop();  // Q goes silent
    std::this_thread::sleep_for(2500ms);
    const auto left = P->peers();
    CHECK(left.size() == 1 && left[0].addr.peer_id == P->peer_id());
}

static void test_tracker_down() {
    // Find a port with nothing listening on it.
    std::uint16_t dead_port;
    { Socket s = tcp_listen(0); dead_port = local_port(s); }
    std::string logged;
    PeerConfig cfg;
    cfg.port = 0;
    cfg.folder = g_root / "lonely";
    cfg.tracker = {"127.0.0.1", dead_port};
    cfg.log = [&logged](const std::string& m) { logged += m + "\n"; };
    Peer p(cfg);
    p.start();  // must still start: it can serve, and keeps retrying the tracker
    CHECK(logged.find("Tracker unreachable") != std::string::npos);
    CHECK_THROWS(std::runtime_error, p.list());
}

static void test_sweep_without_tracker() {
    // No tracker is running at all: peers find each other by the TCP sweep,
    // list/get ask the peers directly (LIST_FILES), downloads are parallel.
    auto A = make_sweep_peer("MA", 0);
    auto B = make_sweep_peer("MB", 1);
    auto C = make_sweep_peer("MC", 2);
    CHECK(!A->uses_tracker());
    CHECK(wait_until([&] { return A->peers().size() == 2 && B->peers().size() == 2 && C->peers().size() == 2; }, 3s));
    for (const auto& p : B->peers()) {
        CHECK(!p.addr.ip.empty());  // taken from the TCP connection
        CHECK(p.seconds_since_seen <= 1);
        CHECK(p.addr.peer_id != B->peer_id());
    }

    const fs::path video = g_root / "outside" / "mvideo.bin";
    write_random(video, 5 * kPieceSize + 5, 9);
    const FileInfo info = A->share(video);
    // LIST_FILES straight to A.
    {
        Socket conn = tcp_connect("127.0.0.1", A->port(), 2000);
        const auto files = fetch_file_list(conn);
        CHECK(files.size() == 1 && files[0].name == "mvideo.bin" && files[0].file_id == info.file_id);
    }

    // B lists the network (asks A and C) and downloads from A.
    CHECK(seeders_of(*B, "mvideo.bin") == 1);
    const GetResult rb = B->get("mvideo.bin");
    CHECK(rb.stats.pieces_downloaded == 6);
    CHECK(rb.stats.pieces_per_peer.size() == 1);
    CHECK(rb.stats.pieces_per_peer.begin()->first.find(":" + std::to_string(A->port())) != std::string::npos);
    CHECK(sha256_file(g_root / "MB" / "mvideo.bin") == info.file_id);

    // C sees two seeders now and downloads from both in parallel.
    CHECK(seeders_of(*C, "mvideo.bin") == 2);
    const GetResult rc = C->get(Sha256::to_hex(info.file_id).substr(0, 8));
    CHECK(sha256_file(g_root / "MC" / "mvideo.bin") == info.file_id);
    std::uint32_t total = 0;
    for (const auto& kv : rc.stats.pieces_per_peer) {
        CHECK(kv.first.find(":" + std::to_string(A->port())) != std::string::npos ||
              kv.first.find(":" + std::to_string(B->port())) != std::string::npos);
        total += kv.second;
    }
    CHECK(total == 6);
    CHECK(seeders_of(*A, "mvideo.bin") == 3);
    CHECK_THROWS(std::runtime_error, C->get("not-there.bin"));

    // BYE (TCP): A quits cleanly, the others drop it right away (timeout is 1.5 s).
    const auto t = std::chrono::steady_clock::now();
    A->stop();
    CHECK(wait_until([&] { return B->peers().size() == 1 && C->peers().size() == 1; }, 3s));
    CHECK(std::chrono::steady_clock::now() - t < 1000ms);

    // Timeout: C crashes (no BYE); B drops it after ~1.5 s of silence.
    C->stop(/*send_goodbye=*/false);
    CHECK(B->peers().size() == 1);  // not yet
    CHECK(wait_until([&] { return B->peers().empty(); }, 4s));
    CHECK(seeders_of(*B, "mvideo.bin") == 1);  // only B itself now
}

// Thread-safe log capture (discovery logs from several threads).
struct LogCapture {
    std::mutex mu;
    std::string text;
    bool has(const std::string& needle) {
        std::lock_guard<std::mutex> lock(mu);
        return text.find(needle) != std::string::npos;
    }
};

static std::unique_ptr<Peer> make_connect_peer(const std::string& name, LogCapture& log,
                                               const std::vector<std::string>& connect) {
    PeerConfig cfg;
    cfg.port = 0;
    cfg.folder = g_root / name;
    cfg.discovery = fast_discovery();
    cfg.discovery.sweep = false;  // simulate peers the sweep cannot reach
    cfg.discovery.sync_interval = 500ms;
    cfg.connect = connect;
    cfg.log = [&log](const std::string& m) {
        std::lock_guard<std::mutex> lock(log.mu);
        log.text += m + "\n";
    };
    auto p = std::make_unique<Peer>(cfg);
    p->start();
    return p;
}

static void test_connect_without_sweep() {
    // Sweep off. B connects to A; C connects ONLY to B,
    // and still learns A from B's peer list; A learns C from C's HELLO.
    LogCapture la, lb, lc;
    auto A = make_connect_peer("KA", la, {});
    auto B = make_connect_peer("KB", lb, {"127.0.0.1:" + std::to_string(A->port())});
    auto C = make_connect_peer("KC", lc, {"127.0.0.1:" + std::to_string(B->port())});
    CHECK(A->sweep_targets().empty());
    CHECK(wait_until([&] { return A->peers().size() == 2 && B->peers().size() == 2 && C->peers().size() == 2; }, 3s));
    for (const auto& p : C->peers()) CHECK(p.found_via == "connect");
    CHECK(lc.has("[E2] discovered peer " + A->peer_id() + " at 127.0.0.1:" + std::to_string(A->port()) +
                 " via connect (listed by " + B->peer_id() + ")"));
    CHECK(lc.has("[E2] connected to 127.0.0.1:" + std::to_string(B->port())));
    CHECK(la.has("[E2] discovered peer " + C->peer_id()));
    CHECK(la.has("[E2] discovered peer " + B->peer_id()));

    // Nobody expires while everyone is alive (timeout 1.5 s; TCP keep-alive
    // HELLOs and the 500 ms re-sync keep the tables fresh).
    std::this_thread::sleep_for(4s);
    CHECK(A->peers().size() == 2 && B->peers().size() == 2 && C->peers().size() == 2);
    CHECK(!la.has("silent too long") && !lb.has("silent too long") && !lc.has("silent too long"));

    // The tables are enough for list/get: C downloads from A, whom it never
    // connected to itself.
    const fs::path f = g_root / "outside" / "kfile.bin";
    write_random(f, 2 * kPieceSize + 9, 11);
    const FileInfo info = A->share(f);
    const GetResult rc = C->get("kfile.bin");
    CHECK(sha256_file(g_root / "KC" / "kfile.bin") == info.file_id);
    CHECK(rc.stats.pieces_per_peer.count("127.0.0.1:" + std::to_string(A->port())) == 1);

    // The connect command at runtime: D asks A, learns B and C.
    LogCapture ld;
    auto D = make_connect_peer("KD", ld, {});
    CHECK(D->peers().empty());
    const ConnectResult r = D->connect("127.0.0.1:" + std::to_string(A->port()));
    CHECK(r.peer_id == A->peer_id() && r.learned == 3);
    CHECK(wait_until([&] { return D->peers().size() == 3 && B->peers().size() == 3 && C->peers().size() == 3; }, 3s));
    CHECK_THROWS(std::invalid_argument, D->connect("nonsense"));
    CHECK_THROWS(std::invalid_argument, D->connect("127.0.0.1:99999"));
    {
        std::uint16_t dead;
        { Socket s = tcp_listen(0); dead = local_port(s); }
        CHECK_THROWS(std::runtime_error, D->connect("127.0.0.1:" + std::to_string(dead)));
    }
    D->stop();

    // A crashes. No BYE is sent; B and C drop it after
    // the timeout, and gossip between B and C must not bring it back.
    A->stop(/*send_goodbye=*/false);
    CHECK(wait_until([&] { return B->peers().size() == 1 && C->peers().size() == 1; }, 5s));
    CHECK(lb.has(A->peer_id() + " at 127.0.0.1:" + std::to_string(A->port()) + " left (silent too long)"));
    std::this_thread::sleep_for(1500ms);  // three more re-sync rounds
    CHECK(B->peers().size() == 1 && C->peers().size() == 1);
    CHECK(B->peers()[0].addr.peer_id == C->peer_id());
}

static void test_bad_interface() {
    PeerConfig cfg;
    cfg.port = 0;
    cfg.folder = g_root / "badiface";
    cfg.discovery = fast_discovery();
    cfg.discovery.iface = "no-such-iface0";
    Peer p(cfg);
    CHECK_THROWS(std::runtime_error, p.start());
}

static void test_resolve_query() {
    std::vector<FileListing> l = {
        {{Sha256::hash("1"), "a.txt", 1, 1}, 1},
        {{Sha256::hash("2"), "b.txt", 1, 1}, 1},
    };
    CHECK(resolve_query(l, "a.txt").file_id == Sha256::hash("1"));
    const std::string id2 = Sha256::to_hex(Sha256::hash("2"));
    CHECK(resolve_query(l, id2).name == "b.txt");
    CHECK(resolve_query(l, id2.substr(0, 8)).name == "b.txt");
    std::string upper = id2.substr(0, 8);
    for (char& c : upper) c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
    CHECK(resolve_query(l, upper).name == "b.txt");
    CHECK_THROWS(std::runtime_error, resolve_query(l, "c.txt"));
    CHECK_THROWS(std::runtime_error, resolve_query(l, ""));
}

int main() {
    g_root = fs::temp_directory_path() / ("p2p_net_test_" + std::to_string(::getpid()));
    fs::remove_all(g_root);
    test_resolve_query();
    test_sweep_without_tracker();
    test_connect_without_sweep();
    test_bad_interface();
    test_three_peers();
    test_leave_on_quit();
    test_restart_reshares_folder();
    test_reannounce_and_expiry();
    test_tracker_down();
    fs::remove_all(g_root);
    if (g_failures == 0) std::cout << "All network tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
