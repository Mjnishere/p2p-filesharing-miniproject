// Piece transfer tests over real TCP on 127.0.0.1: short last piece,
// corrupted pieces, retry limits, and resuming after a crash or kill -9.
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <utility>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "check.hpp"
#include "p2p/file_io.hpp"
#include "p2p/framing.hpp"
#include "p2p/metainfo.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/socket.hpp"

namespace fs = std::filesystem;
using namespace p2p;
using Kind = PieceEvent::Kind;

constexpr std::uint32_t P = kPieceSize;

// ---------- helpers ----------

struct TestDirs {
    fs::path root, shared, downloads;
    explicit TestDirs(const std::string& name) {
        root = fs::temp_directory_path() /
               ("p2p_pieces_test_" + std::to_string(::getpid()) + "_" + name);
        fs::remove_all(root);
        shared = root / "shared";
        downloads = root / "downloads";
        fs::create_directories(shared);
    }
    ~TestDirs() { fs::remove_all(root); }
};

static void write_random_file(const fs::path& p, std::uint64_t size, std::uint64_t seed) {
    std::ofstream out(p, std::ios::binary);
    std::vector<char> buf(1 << 16);
    std::uint64_t x = seed * 0x9E3779B97F4A7C15ull + 1;
    for (std::uint64_t left = size; left > 0;) {
        const auto n = static_cast<std::size_t>(std::min<std::uint64_t>(left, buf.size()));
        for (std::size_t i = 0; i < n; ++i) {
            x ^= x << 13; x ^= x >> 7; x ^= x << 17;
            buf[i] = static_cast<char>(x);
        }
        out.write(buf.data(), static_cast<std::streamsize>(n));
        left -= n;
    }
}

// Runs `handler` on the first accepted connection in a background thread.
struct TestServer {
    Socket listener = tcp_listen(0);
    std::uint16_t port = local_port(listener);
    std::thread thread;
    explicit TestServer(std::function<void(const Socket&)> handler)
        : thread([this, handler] {
              try {
                  Socket c = tcp_accept(listener);
                  handler(c);
              } catch (...) {
              }
          }) {}
    ~TestServer() { thread.join(); }
};

// Lets a test change a response before it is sent. Return false to hang up
// instead of sending (simulates the server dying).
using Tamper = std::function<bool(const PieceRequest&, std::string& response)>;

// Serve with a real PieceServer, logging requested indices and optionally
// tampering with responses.
static std::function<void(const Socket&)> serving(const PieceServer& server,
                                                  std::vector<std::uint32_t>* log,
                                                  Tamper tamper) {
    return [&server, log, tamper](const Socket& c) {
        std::string req;
        while (recv_message(c, req)) {
            PieceRequest pr;
            decode_piece_request(req, pr);
            if (log) log->push_back(pr.index);
            std::string resp = server.handle_request(req);
            if (tamper && !tamper(pr, resp)) return;
            send_message(c, resp);
        }
    };
}

// Run one complete client download against `server`.
static PieceDownloadResult fetch(const PieceServer& server, const Metainfo& meta,
                                 const fs::path& dir, std::vector<std::uint32_t>* log = nullptr,
                                 Tamper tamper = nullptr, std::vector<PieceEvent>* events = nullptr) {
    DownloadOptions opt;
    if (events) opt.on_event = [events](const PieceEvent& e) { events->push_back(e); };
    TestServer srv(serving(server, log, std::move(tamper)));
    Socket conn = tcp_connect("127.0.0.1", srv.port);
    return download_pieces(conn, meta, dir, opt);
}

static std::vector<std::uint32_t> range(std::uint32_t from, std::uint32_t to) {
    std::vector<std::uint32_t> v;
    for (std::uint32_t i = from; i < to; ++i) v.push_back(i);
    return v;
}

static bool has_event(const std::vector<PieceEvent>& ev, Kind k, std::uint32_t idx, int attempt) {
    for (const auto& e : ev)
        if (e.kind == k && e.index == idx && e.attempt == attempt) return true;
    return false;
}

// Download finished cleanly: right bytes, no leftovers.
static void check_complete(const fs::path& dir, const Metainfo& meta) {
    const fs::path out = dir / meta.name;
    CHECK(fs::exists(out));
    CHECK(fs::file_size(out) == meta.size);
    CHECK(sha256_file(out) == meta.file_id);
    CHECK(!fs::exists(part_path_for(dir, meta)));
    CHECK(!fs::exists(bitfield_path_for(dir, meta)));
}

// ---------- tests ----------

static void test_server_requests() {
    TestDirs d("server");
    write_random_file(d.shared / "a.bin", 3ull * P + 1234, 1);
    std::ofstream(d.shared / "a.bin.meta") << "ignored";  // .meta files are not shared
    const PieceServer server(d.shared);
    CHECK(server.files().size() == 1);
    const Metainfo& m = server.files()[0]->meta;

    // Last (short) piece: exactly 1 status byte + 1234 data bytes.
    std::string resp = server.handle_request(encode_piece_request({m.file_id, 3}));
    CHECK(resp.size() == 1 + 1234 && resp[0] == static_cast<char>(PieceStatus::Ok));
    CHECK(Sha256::hash(resp.substr(1)) == m.piece_hashes[3]);

    resp = server.handle_request(encode_piece_request({m.file_id, 4}));
    CHECK(!resp.empty() && resp[0] == static_cast<char>(PieceStatus::BadIndex));
    resp = server.handle_request(encode_piece_request({Sha256Digest{}, 0}));
    CHECK(!resp.empty() && resp[0] == static_cast<char>(PieceStatus::UnknownFile));
    resp = server.handle_request("../../etc/passwd");  // old-style filename request
    CHECK(!resp.empty() && resp[0] == static_cast<char>(PieceStatus::BadRequest));
    resp = server.handle_request("");
    CHECK(!resp.empty() && resp[0] == static_cast<char>(PieceStatus::BadRequest));
    std::string wrong_type = encode_piece_request({m.file_id, 0});
    wrong_type[0] = 9;
    resp = server.handle_request(wrong_type);
    CHECK(!resp.empty() && resp[0] == static_cast<char>(PieceStatus::BadRequest));

    // Encoding round trip, including a big index (byte order).
    PieceRequest back;
    CHECK(decode_piece_request(encode_piece_request({m.file_id, 0x01020304}), back));
    CHECK(back.file_id == m.file_id && back.index == 0x01020304);
}

static void test_last_short_piece_download() {
    TestDirs d("short");
    write_random_file(d.shared / "short.bin", 3ull * P + 1234, 2);
    const PieceServer server(d.shared);
    const Metainfo meta = create_metainfo(d.shared / "short.bin");
    CHECK(meta.piece_count() == 4 && meta.piece_length(3) == 1234);

    std::vector<std::uint32_t> log;
    const PieceDownloadResult r = fetch(server, meta, d.downloads, &log);
    CHECK(r.pieces_total == 4 && r.pieces_downloaded == 4 && r.pieces_resumed == 0);
    CHECK(log == range(0, 4));
    check_complete(d.downloads, meta);  // includes: size is 3P+1234, not padded to 4P
}

static void test_small_and_edge_sizes() {
    TestDirs d("edges");
    write_random_file(d.shared / "exact.bin", 2ull * P, 3);
    write_random_file(d.shared / "tiny.bin", 1, 4);
    write_random_file(d.shared / "empty.bin", 0, 5);
    const PieceServer server(d.shared);
    CHECK(server.files().size() == 3);
    for (const char* name : {"exact.bin", "tiny.bin", "empty.bin"}) {
        const Metainfo meta = create_metainfo(d.shared / name);
        const PieceDownloadResult r = fetch(server, meta, d.downloads);
        CHECK(r.pieces_downloaded == meta.piece_count());
        check_complete(d.downloads, meta);
    }
}

static void test_50mb_file() {
    TestDirs d("big");
    write_random_file(d.shared / "big.bin", 50ull * 1024 * 1024, 6);
    const PieceServer server(d.shared);
    const Metainfo meta = create_metainfo(d.shared / "big.bin");
    CHECK(meta.piece_count() == 200);
    const PieceDownloadResult r = fetch(server, meta, d.downloads);
    CHECK(r.pieces_downloaded == 200 && r.hash_failures == 0);
    check_complete(d.downloads, meta);
}

static void test_corrupted_piece_is_retried() {
    TestDirs d("corrupt");
    write_random_file(d.shared / "c.bin", 5ull * P + 77, 7);
    const PieceServer server(d.shared);
    const Metainfo meta = create_metainfo(d.shared / "c.bin");

    // First response for piece 2: one flipped bit. First response for
    // piece 4: one byte short. Later responses are honest.
    int seen2 = 0, seen4 = 0;
    Tamper tamper = [&](const PieceRequest& pr, std::string& resp) {
        if (pr.index == 2 && seen2++ == 0) resp[1000] ^= 0x01;
        if (pr.index == 4 && seen4++ == 0) resp.pop_back();
        return true;
    };
    std::vector<std::uint32_t> log;
    std::vector<PieceEvent> events;
    const PieceDownloadResult r = fetch(server, meta, d.downloads, &log, tamper, &events);

    CHECK(r.hash_failures == 2);
    CHECK(r.pieces_downloaded == 6);
    CHECK((log == std::vector<std::uint32_t>{0, 1, 2, 2, 3, 4, 4, 5}));
    CHECK(has_event(events, Kind::HashMismatch, 2, 1));
    CHECK(has_event(events, Kind::Downloaded, 2, 2));
    CHECK(has_event(events, Kind::HashMismatch, 4, 1));
    CHECK(has_event(events, Kind::Downloaded, 4, 2));
    check_complete(d.downloads, meta);
}

static void test_always_corrupt_gives_up_then_resumes() {
    TestDirs d("giveup");
    write_random_file(d.shared / "g.bin", 4ull * P + 10, 8);
    const PieceServer server(d.shared);
    const Metainfo meta = create_metainfo(d.shared / "g.bin");

    // Piece 1 is ALWAYS corrupted: after 3 attempts the client gives up.
    std::vector<std::uint32_t> log;
    Tamper evil = [](const PieceRequest& pr, std::string& resp) {
        if (pr.index == 1) resp[1] ^= 0x7F;
        return true;
    };
    CHECK_THROWS(std::runtime_error, fetch(server, meta, d.downloads, &log, evil));
    CHECK((log == std::vector<std::uint32_t>{0, 1, 1, 1}));
    CHECK(fs::exists(part_path_for(d.downloads, meta)));      // progress kept
    CHECK(fs::exists(bitfield_path_for(d.downloads, meta)));
    CHECK(!fs::exists(d.downloads / meta.name));               // not "finished"

    // An honest server later: piece 0 is reused, the rest downloaded.
    log.clear();
    const PieceDownloadResult r = fetch(server, meta, d.downloads, &log);
    CHECK(r.pieces_resumed == 1 && r.pieces_downloaded == 4);
    CHECK(log == range(1, 5));
    check_complete(d.downloads, meta);
}

static void test_resume_after_kill() {
    // A real client process is killed with SIGKILL (like kill -9 or a crash)
    // part-way through; a new run must resume and skip finished pieces.
    TestDirs d("kill");
    write_random_file(d.shared / "k.bin", 10ull * P - 100, 9);
    const PieceServer server(d.shared);
    const Metainfo meta = create_metainfo(d.shared / "k.bin");
    const std::uint32_t K = 4;  // pieces the child gets before it is killed

    Socket listener = tcp_listen(0);
    const std::uint16_t port = local_port(listener);

    // Fork before any thread exists: the child is a plain single-threaded
    // copy of this test that just runs a download.
    const pid_t pid = ::fork();
    if (pid == 0) {
        try {
            Socket c = tcp_connect("127.0.0.1", port);
            download_pieces(c, meta, d.downloads);
        } catch (...) {
        }
        ::_exit(0);  // never run the parent's cleanup code in the child
    }
    CHECK(pid > 0);
    {
        Socket c = tcp_accept(listener);
        std::string req;
        for (std::uint32_t i = 0; i < K; ++i) {
            CHECK(recv_message(c, req));
            send_message(c, server.handle_request(req));
        }
        // The child only asks for piece K after it has written piece K-1 and
        // saved its bitfield, so this is a well-defined moment to kill it.
        CHECK(recv_message(c, req));
        ::kill(pid, SIGKILL);
        int status = 0;
        ::waitpid(pid, &status, 0);
        CHECK(WIFSIGNALED(status) && WTERMSIG(status) == SIGKILL);
    }
    CHECK(fs::exists(part_path_for(d.downloads, meta)));
    CHECK(!fs::exists(d.downloads / meta.name));

    std::vector<std::uint32_t> log;
    std::vector<PieceEvent> events;
    const PieceDownloadResult r = fetch(server, meta, d.downloads, &log, nullptr, &events);
    CHECK(r.pieces_resumed == K);
    CHECK(r.pieces_downloaded == 10 - K);
    CHECK(log == range(K, 10));  // pieces 0..K-1 were NOT requested again
    for (std::uint32_t i = 0; i < K; ++i) CHECK(has_event(events, Kind::ResumeVerified, i, 0));
    check_complete(d.downloads, meta);
}

static void test_resume_detects_corrupt_part_file() {
    TestDirs d("diskcorrupt");
    write_random_file(d.shared / "r.bin", 6ull * P, 10);
    const PieceServer server(d.shared);
    const Metainfo meta = create_metainfo(d.shared / "r.bin");

    // Server dies when asked for piece 3, so pieces 0..2 are on disk.
    Tamper die_at_3 = [](const PieceRequest& pr, std::string&) { return pr.index != 3; };
    CHECK_THROWS(std::runtime_error, fetch(server, meta, d.downloads, nullptr, die_at_3));

    // Damage piece 1 on disk behind the client's back.
    {
        File part = File::open_read_write(part_path_for(d.downloads, meta));
        const char junk = 'X';
        part.write_at(&junk, 1, meta.piece_offset(1) + 10);
    }

    std::vector<std::uint32_t> log;
    std::vector<PieceEvent> events;
    const PieceDownloadResult r = fetch(server, meta, d.downloads, &log, nullptr, &events);
    CHECK(has_event(events, Kind::ResumeVerified, 0, 0));
    CHECK(has_event(events, Kind::ResumeCorrupt, 1, 0));
    CHECK(has_event(events, Kind::ResumeVerified, 2, 0));
    CHECK(r.pieces_resumed == 2);
    CHECK((log == std::vector<std::uint32_t>{1, 3, 4, 5}));
    check_complete(d.downloads, meta);
}

static void test_stale_state_from_other_file() {
    // Leftovers from a different file with the same name must not be reused.
    TestDirs d("stale");
    const fs::path shared_b = d.root / "shared_b";
    fs::create_directories(shared_b);
    write_random_file(d.shared / "same.bin", 3ull * P, 11);
    write_random_file(shared_b / "same.bin", 3ull * P, 12);  // same name, other bytes
    const PieceServer server_a(d.shared), server_b(shared_b);
    const Metainfo meta_a = create_metainfo(d.shared / "same.bin");
    const Metainfo meta_b = create_metainfo(shared_b / "same.bin");
    CHECK(meta_a.file_id != meta_b.file_id);

    Tamper die_at_2 = [](const PieceRequest& pr, std::string&) { return pr.index != 2; };
    CHECK_THROWS(std::runtime_error, fetch(server_a, meta_a, d.downloads, nullptr, die_at_2));

    std::vector<std::uint32_t> log;
    const PieceDownloadResult r = fetch(server_b, meta_b, d.downloads, &log);
    CHECK(r.pieces_resumed == 0);
    CHECK(log == range(0, 3));
    check_complete(d.downloads, meta_b);
}

static void test_client_rejects_bad_input() {
    TestDirs d("badinput");
    write_random_file(d.shared / "x.bin", 100, 13);
    const PieceServer server(d.shared);

    // A malicious .meta must not make the client write outside downloads/.
    Metainfo evil = create_metainfo(d.shared / "x.bin");
    evil.name = "../evil.bin";
    Socket unused;
    CHECK_THROWS(std::invalid_argument, download_pieces(unused, evil, d.downloads));
    CHECK(!fs::exists(d.root / "evil.bin"));

    // A file the server doesn't have: clear error, no crash.
    write_random_file(d.root / "other.bin", 100, 14);
    const Metainfo unknown = create_metainfo(d.root / "other.bin");
    CHECK_THROWS(std::runtime_error, fetch(server, unknown, d.downloads));
}

int main() {
    test_server_requests();
    test_resume_after_kill();  // first: fork() must happen before any test thread exists
    test_last_short_piece_download();
    test_small_and_edge_sizes();
    test_50mb_file();
    test_corrupted_piece_is_retried();
    test_always_corrupt_gives_up_then_resumes();
    test_resume_detects_corrupt_part_file();
    test_stale_state_from_other_file();
    test_client_rejects_bad_input();
    if (g_failures == 0) std::cout << "All piece transfer tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
