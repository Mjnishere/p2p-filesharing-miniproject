#include <algorithm>
#include <atomic>
#include <chrono>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "check.hpp"
#include "p2p/framing.hpp"
#include "p2p/tcp_service.hpp"
#include "p2p/tracker.hpp"
#include "p2p/wire.hpp"

using namespace p2p;
using namespace std::chrono_literals;
using Clock = TrackerState::Clock;

static FileInfo file(const std::string& name) {
    return FileInfo{Sha256::hash(name), name, 1000 + name.size(), 1};
}
static PeerAddress peer(const std::string& id, std::uint16_t port) { return PeerAddress{id, "127.0.0.1", port}; }

static std::vector<std::uint16_t> ports_of(const std::vector<PeerAddress>& v) {
    std::vector<std::uint16_t> p;
    for (const auto& a : v) p.push_back(a.port);
    std::sort(p.begin(), p.end());
    return p;
}

static void test_tables_and_expiry() {
    TrackerState t(90s);
    const auto t0 = Clock::now();
    const FileInfo f1 = file("one.bin"), f2 = file("two.bin");

    t.announce(peer("A", 7001), {f1, f2}, t0);
    t.announce(peer("B", 7002), {f1}, t0);
    CHECK((ports_of(t.lookup(f1.file_id, t0)) == std::vector<std::uint16_t>{7001, 7002}));
    CHECK((ports_of(t.lookup(f2.file_id, t0)) == std::vector<std::uint16_t>{7001}));
    CHECK(t.lookup(Sha256::hash("nope"), t0).empty());

    auto files = t.list_files(t0);
    CHECK(files.size() == 2);
    CHECK(files[0].info.name == "one.bin" && files[0].seeders == 2);
    CHECK(files[1].info.name == "two.bin" && files[1].seeders == 1);

    // Re-announce replaces A's file list: A no longer has f1.
    t.announce(peer("A", 7001), {f2}, t0);
    CHECK((ports_of(t.lookup(f1.file_id, t0)) == std::vector<std::uint16_t>{7002}));

    // B re-announces at +60 s; A stays silent.
    t.announce(peer("B", 7002), {f1}, t0 + 60s);
    CHECK(t.list_peers(t0 + 89s).size() == 2);           // 89 s: A still alive
    auto peers = t.list_peers(t0 + 91s);                  // 91 s: A forgotten
    CHECK(peers.size() == 1 && peers[0].addr.peer_id == "B");
    CHECK(peers[0].seconds_since_seen == 31);
    CHECK(t.lookup(f2.file_id, t0 + 91s).empty());        // only A had f2
    CHECK(t.list_files(t0 + 91s).size() == 1);            // so f2 left the list
    CHECK(t.list_peers(t0 + 151s).empty());               // B: last seen +60, gone at +151
    CHECK(t.list_files(t0 + 151s).empty());

    // A peer sharing nothing is still a known peer.
    t.announce(peer("C", 7003), {}, t0 + 200s);
    CHECK(t.list_peers(t0 + 200s).size() == 1 && t.list_files(t0 + 200s).empty());
}

static void test_leave() {
    TrackerState t;
    const FileInfo f = file("x.bin");
    t.announce(PeerAddress{"A", "10.0.0.1", 7001}, {f});
    t.announce(PeerAddress{"B", "10.0.0.2", 7002}, {f});
    CHECK(!t.leave("A", "10.0.0.99"));  // someone else can't remove A
    CHECK(t.list_peers().size() == 2);
    CHECK(t.leave("A", "10.0.0.1"));
    CHECK(t.list_peers().size() == 1);
    CHECK(t.lookup(f.file_id).size() == 1);
    CHECK(!t.leave("A", "10.0.0.1"));  // already gone
    CHECK(t.leave("B", "10.0.0.2"));
    CHECK(t.list_files().empty());      // last holder left: file forgotten
}

static std::string announce_frame(const std::string& id, std::uint16_t port, const std::vector<FileInfo>& fs) {
    ByteWriter w;
    w.u8(static_cast<std::uint8_t>(TrackerMessage::Announce));
    w.str(id);
    w.u16(port);
    w.u32(static_cast<std::uint32_t>(fs.size()));
    for (const auto& f : fs) {
        w.digest(f.file_id);
        w.str(f.name);
        w.u64(f.size);
        w.u32(f.piece_count);
    }
    return w.data();
}

static void test_handle_request_validation() {
    TrackerState t;
    auto is_error = [](const std::string& reply) { return !reply.empty() && reply[0] != 0; };

    const std::string good = announce_frame("P1", 7001, {file("ok.bin")});
    CHECK(t.handle_request(good, "10.0.0.5") == std::string(1, '\0'));
    const auto peers = t.list_peers();
    CHECK(peers.size() == 1 && peers[0].addr.ip == "10.0.0.5");  // IP comes from the connection

    CHECK(is_error(t.handle_request("", "1.1.1.1")));
    CHECK(is_error(t.handle_request(std::string(1, '\x63'), "1.1.1.1")));                  // unknown type
    CHECK(is_error(t.handle_request(good.substr(0, good.size() - 3), "1.1.1.1")));         // truncated
    CHECK(is_error(t.handle_request(good + "x", "1.1.1.1")));                              // extra bytes
    CHECK(is_error(t.handle_request(announce_frame("P2", 0, {}), "1.1.1.1")));             // port 0
    CHECK(is_error(t.handle_request(announce_frame("", 7002, {}), "1.1.1.1")));            // empty id
    FileInfo evil = file("x");
    evil.name = "../../etc/passwd";
    CHECK(is_error(t.handle_request(announce_frame("P3", 7003, {evil}), "1.1.1.1")));
    CHECK(t.list_peers().size() == 1);  // none of the bad requests changed anything
}

static void test_concurrent_access() {
    // Many threads announcing and querying at once. The mutex must keep the
    // two tables consistent: every listed file has a live holder.
    TrackerState t;
    std::vector<std::thread> threads;
    for (int th = 0; th < 8; ++th) {
        threads.emplace_back([&t, th] {
            for (int i = 0; i < 300; ++i) {
                const std::string id = "peer" + std::to_string(th);
                t.announce(peer(id, static_cast<std::uint16_t>(7000 + th)),
                           {file("f" + std::to_string(i % 5)), file("g" + std::to_string(th))});
                t.lookup(file("f" + std::to_string(i % 5)).file_id);
                t.list_files();
                t.list_peers();
            }
        });
    }
    for (auto& th : threads) th.join();
    CHECK(t.list_peers().size() == 8);
    for (const auto& f : t.list_files()) {
        CHECK(f.seeders >= 1);
        CHECK(t.lookup(f.info.file_id).size() == f.seeders);
    }
}

static void test_over_tcp() {
    TrackerState state;
    TcpService service;
    service.start(0, [&state](const Socket& conn) {
        const std::string ip = remote_ip(conn);
        std::string req;
        while (recv_message(conn, req)) send_message(conn, state.handle_request(req, ip));
    });
    const TrackerAddress addr{"127.0.0.1", service.port()};

    tracker_announce(addr, "A", 7001, {file("a.bin"), file("shared.bin")});
    tracker_announce(addr, "B", 7002, {file("shared.bin")});
    const auto files = tracker_list(addr);
    CHECK(files.size() == 2);
    const auto holders = tracker_lookup(addr, file("shared.bin").file_id);
    CHECK(holders.size() == 2);
    for (const auto& h : holders) CHECK(h.ip == "127.0.0.1");
    const auto peers = tracker_peers(addr);
    CHECK(peers.size() == 2 && peers[0].addr.port == 7001 && peers[0].file_count == 2);
    CHECK_THROWS(std::runtime_error, tracker_announce(addr, "C", 0, {}));  // tracker's error comes back
    tracker_leave(addr, "B");
    CHECK(tracker_peers(addr).size() == 1);
    CHECK_THROWS(std::runtime_error, tracker_leave(addr, "B"));  // not known any more

    // stop() must not hang on a connected client that never sends anything.
    Socket idle = tcp_connect("127.0.0.1", service.port());
    std::this_thread::sleep_for(100ms);
    const auto before = std::chrono::steady_clock::now();
    service.stop();
    CHECK(std::chrono::steady_clock::now() - before < 2s);
    CHECK_THROWS(std::runtime_error, tracker_list(addr));  // nobody listening now
}

static void test_parse_address() {
    TrackerAddress a = parse_tracker_address("10.1.2.3:7000");
    CHECK(a.host == "10.1.2.3" && a.port == 7000);
    a = parse_tracker_address("localhost");
    CHECK(a.host == "localhost" && a.port == kDefaultTrackerPort);
    CHECK_THROWS(std::invalid_argument, parse_tracker_address("host:0"));
    CHECK_THROWS(std::invalid_argument, parse_tracker_address("host:99999"));
    CHECK_THROWS(std::invalid_argument, parse_tracker_address(":7000"));
}

int main() {
    test_tables_and_expiry();
    test_leave();
    test_handle_request_validation();
    test_concurrent_access();
    test_over_tcp();
    test_parse_address();
    if (g_failures == 0) std::cout << "All tracker tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
