// Integration test: 1 tracker + 3 peers on localhost, each peer with its
// own port and folder, all in one process (each runs its own threads).
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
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

static std::uint32_t seeders_of(const Peer& p, const std::string& name) {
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
    test_three_peers();
    test_leave_on_quit();
    test_restart_reshares_folder();
    test_reannounce_and_expiry();
    test_tracker_down();
    fs::remove_all(g_root);
    if (g_failures == 0) std::cout << "All network tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
