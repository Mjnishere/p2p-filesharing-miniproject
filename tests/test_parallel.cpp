// Parallel download tests: several seeders on localhost, some of them
// misbehaving (killed mid-way, sending corrupted pieces, disconnecting).
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "check.hpp"
#include "p2p/file_io.hpp"
#include "p2p/framing.hpp"
#include "p2p/metainfo.hpp"
#include "p2p/parallel_download.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/tcp_service.hpp"

namespace fs = std::filesystem;
using namespace p2p;
using namespace std::chrono_literals;

static fs::path g_root;

static void write_random(const fs::path& p, std::uint64_t size, std::uint64_t seed) {
    fs::create_directories(p.parent_path());
    std::ofstream out(p, std::ios::binary);
    std::vector<char> buf(1 << 16);
    std::uint64_t x = seed * 0x9E3779B97F4A7C15ull + 1;
    for (std::uint64_t left = size; left > 0;) {
        const auto n = static_cast<std::size_t>(std::min<std::uint64_t>(left, buf.size()));
        for (std::size_t i = 0; i < n; ++i) { x ^= x << 13; x ^= x >> 7; x ^= x << 17; buf[i] = static_cast<char>(x); }
        out.write(buf.data(), static_cast<std::streamsize>(n));
        left -= n;
    }
}

// How a test seeder behaves.
struct Behavior {
    std::chrono::milliseconds delay{0};  // per piece: makes work spread across seeders
    bool corrupt = false;                // flip a byte in every piece it sends
    int die_after = -1;                  // hang up for good after this many pieces
};

// Concurrent-connection counter shared by all seeders of one test.
struct Gauge {
    std::atomic<int> now{0}, max{0};
    void enter() {
        const int n = ++now;
        int m = max.load();
        while (n > m && !max.compare_exchange_weak(m, n)) {}
    }
    void leave() { --now; }
};

// A seeder running in this process: a PieceServer behind a TcpService.
class Seeder {
public:
    Seeder(const fs::path& file, Behavior b, Gauge* gauge = nullptr) : behavior_(b), gauge_(gauge) {
        files_.add_file(file);
        service_.start(0, [this](const Socket& c) { serve(c); });
    }
    PeerEndpoint endpoint() const { return {"127.0.0.1", service_.port()}; }
    int served() const { return served_; }

private:
    void serve(const Socket& c) {
        if (gauge_) gauge_->enter();
        std::string req;
        while (!dead_ && recv_message(c, req)) {
            if (behavior_.delay.count()) std::this_thread::sleep_for(behavior_.delay);
            std::string resp = files_.handle_request(req);
            if (behavior_.corrupt && resp.size() > 1) resp[1 + resp.size() / 2] ^= 0x5A;
            send_message(c, resp);
            if (++served_ == behavior_.die_after) dead_ = true;
        }
        if (gauge_) gauge_->leave();
    }

    Behavior behavior_;
    Gauge* gauge_;
    PieceServer files_;
    std::atomic<int> served_{0};
    std::atomic<bool> dead_{false};
    TcpService service_;  // last: stopped (destroyed) first, while the rest still exists
};

static std::uint32_t sum(const ParallelResult& r) {
    std::uint32_t s = 0;
    for (const auto& kv : r.pieces_per_peer) s += kv.second;
    return s;
}

static std::uint32_t pieces_from(const ParallelResult& r, const std::string& label) {
    const auto it = r.pieces_per_peer.find(label);
    return it == r.pieces_per_peer.end() ? 0 : it->second;
}

static bool contains(const std::vector<std::string>& v, const std::string& x) {
    return std::find(v.begin(), v.end(), x) != v.end();
}

// ---------- tests ----------

static void test_seeder_killed_halfway() {
    // One seeder is a separate PROCESS that gets SIGKILLed when the
    // download is half done. Its in-flight piece must go back to the queue
    // and the other two seeders must finish the job.
    const fs::path src = g_root / "kill" / "movie.bin";
    write_random(src, 40ull * kPieceSize, 1);
    const Metainfo meta = create_metainfo(src);

    int pipe_fds[2];
    CHECK(::pipe(pipe_fds) == 0);
    const pid_t pid = ::fork();  // before this process has any threads
    if (pid == 0) {
        ::close(pipe_fds[0]);
        Seeder s(src, Behavior{3ms});
        const std::uint16_t port = s.endpoint().port;
        if (::write(pipe_fds[1], &port, sizeof(port)) != sizeof(port)) ::_exit(1);
        for (;;) ::pause();  // serve until killed
    }
    ::close(pipe_fds[1]);
    std::uint16_t child_port = 0;
    CHECK(::read(pipe_fds[0], &child_port, sizeof(child_port)) == sizeof(child_port));
    ::close(pipe_fds[0]);

    Seeder s1(src, Behavior{3ms}), s2(src, Behavior{3ms});
    const PeerEndpoint child{"127.0.0.1", child_port};

    bool killed = false;
    ParallelOptions opt;
    opt.on_event = [&](const ParallelEvent& e) {
        if (e.kind == ParallelEvent::Kind::PieceDone && e.done == e.total / 2 && !killed) {
            ::kill(pid, SIGKILL);  // like `kill -9`: no goodbye, sockets just die
            killed = true;
        }
    };
    const ParallelResult r = download_parallel(meta, {child, s1.endpoint(), s2.endpoint()},
                                               g_root / "kill" / "dl", opt);
    int status = 0;
    ::waitpid(pid, &status, 0);

    CHECK(killed);
    CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
    CHECK(sha256_file(r.saved_path) == meta.file_id);
    CHECK(r.pieces_downloaded == 40 && sum(r) == 40);
    CHECK(pieces_from(r, child.label()) >= 1);   // it did real work before dying
    CHECK(pieces_from(r, child.label()) < 40);
    CHECK(contains(r.failed_peers, child.label()));
}

static void test_three_seeders_share_work() {
    const fs::path src = g_root / "share" / "data.bin";
    write_random(src, 30ull * kPieceSize + 999, 2);  // 31 pieces, short last one
    const Metainfo meta = create_metainfo(src);
    Seeder a(src, Behavior{2ms}), b(src, Behavior{2ms}), c(src, Behavior{2ms});

    std::vector<ParallelEvent> events;
    ParallelOptions opt;
    opt.on_event = [&](const ParallelEvent& e) { events.push_back(e); };
    const ParallelResult r = download_parallel(meta, {a.endpoint(), b.endpoint(), c.endpoint()},
                                               g_root / "share" / "dl", opt);

    CHECK(sha256_file(r.saved_path) == meta.file_id);
    CHECK(r.pieces_per_peer.size() == 3);
    for (const auto& kv : r.pieces_per_peer) CHECK(kv.second >= 3);  // everyone helped
    CHECK(sum(r) == 31 && r.bad_pieces == 0 && r.failed_peers.empty());
    CHECK(r.bytes_downloaded == meta.size);
    // Each PieceDone event names its sender, counts up, and reports a speed.
    std::uint32_t last = 0, piece_events = 0;
    for (const auto& e : events) {
        if (e.kind != ParallelEvent::Kind::PieceDone) continue;
        ++piece_events;
        CHECK(e.done == last + 1);
        CHECK(!e.peer.empty() && e.total == 31);
        last = e.done;
    }
    CHECK(piece_events == 31);
    CHECK(events.back().bytes_per_second > 0);
}

static void test_corrupt_seeder() {
    const fs::path src = g_root / "corrupt" / "data.bin";
    write_random(src, 20ull * kPieceSize, 3);
    const Metainfo meta = create_metainfo(src);
    Seeder good1(src, Behavior{2ms}), evil(src, Behavior{2ms, true}), good2(src, Behavior{2ms});

    const ParallelResult r = download_parallel(
        meta, {good1.endpoint(), evil.endpoint(), good2.endpoint()}, g_root / "corrupt" / "dl");

    CHECK(sha256_file(r.saved_path) == meta.file_id);
    CHECK(r.bad_pieces == 1);                                // one strike and it's out
    CHECK(r.failed_peers == std::vector<std::string>{evil.endpoint().label()});
    CHECK(r.pieces_per_peer.count(evil.endpoint().label()) == 0);  // nothing of its was kept
    CHECK(sum(r) == 20);
}

static void test_at_most_four_peers() {
    const fs::path src = g_root / "four" / "data.bin";
    write_random(src, 24ull * kPieceSize, 4);
    const Metainfo meta = create_metainfo(src);
    Gauge gauge;
    std::vector<std::unique_ptr<Seeder>> seeders;
    std::vector<PeerEndpoint> sources;
    for (int i = 0; i < 6; ++i) {
        seeders.push_back(std::make_unique<Seeder>(src, Behavior{3ms}, &gauge));
        sources.push_back(seeders.back()->endpoint());
    }
    const ParallelResult r = download_parallel(meta, sources, g_root / "four" / "dl");
    CHECK(sha256_file(r.saved_path) == meta.file_id);
    CHECK(gauge.max <= 4);
    CHECK(r.pieces_per_peer.size() == 4);  // the first 4; the other 2 were spares
}

static void test_spare_replaces_bad_peer() {
    // Only one worker (max_peers = 1). Its first peer is corrupt, so the
    // worker must switch to the spare and finish from there.
    const fs::path src = g_root / "spare" / "data.bin";
    write_random(src, 5ull * kPieceSize, 5);
    const Metainfo meta = create_metainfo(src);
    Seeder evil(src, Behavior{0ms, true}), good(src, Behavior{});
    ParallelOptions opt;
    opt.max_peers = 1;
    const ParallelResult r =
        download_parallel(meta, {evil.endpoint(), good.endpoint()}, g_root / "spare" / "dl", opt);
    CHECK(sha256_file(r.saved_path) == meta.file_id);
    CHECK(r.pieces_per_peer.size() == 1 && pieces_from(r, good.endpoint().label()) == 5);
    CHECK(r.failed_peers == std::vector<std::string>{evil.endpoint().label()});
}

static void test_all_fail_then_resume() {
    // One seeder dies after 5 pieces, the other is corrupt: the download
    // fails, but keeps the 5 good pieces. A later run resumes from them.
    const fs::path src = g_root / "resume" / "data.bin";
    write_random(src, 12ull * kPieceSize, 6);
    const Metainfo meta = create_metainfo(src);
    const fs::path dl = g_root / "resume" / "dl";
    {
        Behavior dies;
        dies.die_after = 5;
        Seeder dying(src, dies), evil(src, Behavior{0ms, true});
        CHECK_THROWS(std::runtime_error,
                     download_parallel(meta, {dying.endpoint(), evil.endpoint()}, dl));
    }
    CHECK(fs::exists(part_path_for(dl, meta)));
    CHECK(!fs::exists(dl / meta.name));

    Seeder good(src, Behavior{});
    const ParallelResult r = download_parallel(meta, {good.endpoint()}, dl);
    CHECK(r.pieces_resumed == 5);
    CHECK(r.pieces_downloaded == 7);
    CHECK(sha256_file(r.saved_path) == meta.file_id);
}

static void test_edge_cases() {
    // Empty file: nothing to fetch, no peers needed.
    const fs::path empty = g_root / "edge" / "empty.bin";
    write_random(empty, 0, 7);
    const ParallelResult r = download_parallel(create_metainfo(empty), {}, g_root / "edge" / "dl");
    CHECK(r.pieces_total == 0 && fs::file_size(r.saved_path) == 0);

    // Pieces missing but no peers: clear error.
    const fs::path small = g_root / "edge" / "small.bin";
    write_random(small, 1000, 8);
    CHECK_THROWS(std::runtime_error, download_parallel(create_metainfo(small), {}, g_root / "edge" / "dl"));

    // Nobody listening at the only address.
    std::uint16_t dead_port;
    { Socket s = tcp_listen(0); dead_port = local_port(s); }
    CHECK_THROWS(std::runtime_error, download_parallel(create_metainfo(small), {{"127.0.0.1", dead_port}},
                                                       g_root / "edge" / "dl"));
    ParallelOptions zero;
    zero.max_peers = 0;
    CHECK_THROWS(std::invalid_argument, download_parallel(create_metainfo(small), {}, g_root / "edge" / "dl", zero));
}

int main() {
    g_root = fs::temp_directory_path() / ("p2p_parallel_test_" + std::to_string(::getpid()));
    fs::remove_all(g_root);
    test_seeder_killed_halfway();  // first: fork() must happen before any thread exists
    test_three_seeders_share_work();
    test_corrupt_seeder();
    test_at_most_four_peers();
    test_spare_replaces_bad_peer();
    test_all_fail_then_resume();
    test_edge_cases();
    fs::remove_all(g_root);
    if (g_failures == 0) std::cout << "All parallel download tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
