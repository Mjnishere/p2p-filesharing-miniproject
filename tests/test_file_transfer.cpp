// End-to-end file transfer tests over real TCP on 127.0.0.1.
#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <string>
#include <thread>
#include <vector>

#include "check.hpp"
#include "p2p/file_transfer.hpp"
#include "p2p/framing.hpp"
#include "p2p/sha256.hpp"
#include "p2p/socket.hpp"

namespace fs = std::filesystem;
using namespace p2p;

// ---------- helpers ----------

// Fresh temp folder layout:  root/shared/  root/downloads/  root/secret.txt
struct TestDirs {
    fs::path root, shared, downloads;
    TestDirs() {
        root = fs::temp_directory_path() / ("p2p_ft_test_" + std::to_string(::getpid()));
        fs::remove_all(root);
        shared = root / "shared";
        downloads = root / "downloads";
        fs::create_directories(shared);
        write(root / "secret.txt", "TOP SECRET - must never be served");
    }
    ~TestDirs() { fs::remove_all(root); }
    static void write(const fs::path& p, const std::string& data) {
        std::ofstream(p, std::ios::binary).write(data.data(), (std::streamsize)data.size());
    }
};

static std::string read_file(const fs::path& p) {
    std::ifstream in(p, std::ios::binary);
    return std::string(std::istreambuf_iterator<char>(in), {});
}

// Runs `handler` on the first accepted connection in a background thread.
struct TestServer {
    Socket listener = tcp_listen(0);
    std::uint16_t port = local_port(listener);
    std::thread thread;
    explicit TestServer(std::function<void(const Socket&)> handler)
        : thread([this, handler] {
              Socket c = tcp_accept(listener);
              try { handler(c); } catch (...) {}
          }) {}
    ~TestServer() { thread.join(); }
};

// A real file server answering every request on one connection.
static std::function<void(const Socket&)> real_server(const fs::path& shared) {
    return [shared](const Socket& c) {
        ServeResult r;
        while (serve_one_request(c, shared, r)) {}
    };
}

// ---------- tests ----------

static void test_is_safe_filename() {
    CHECK(is_safe_filename("hello.txt"));
    CHECK(is_safe_filename("my file (1).pdf"));
    CHECK(is_safe_filename(".bashrc"));
    CHECK(is_safe_filename("a.b.c"));
    CHECK(!is_safe_filename(""));
    CHECK(!is_safe_filename("."));
    CHECK(!is_safe_filename(".."));
    CHECK(!is_safe_filename("../secret.txt"));
    CHECK(!is_safe_filename("sub/../../secret.txt"));
    CHECK(!is_safe_filename("/etc/passwd"));
    CHECK(!is_safe_filename("a/b"));
    CHECK(!is_safe_filename("x..y"));  // spec: any ".." is rejected
    CHECK(!is_safe_filename(std::string("ok.txt\0../x", 11)));
}

static void test_small_file(const TestDirs& d) {
    TestDirs::write(d.shared / "hello.txt", "Hello from peer A!\n");
    TestServer srv(real_server(d.shared));
    Socket conn = tcp_connect("127.0.0.1", srv.port);
    DownloadResult r = download_file(conn, "hello.txt", d.downloads);
    CHECK(r.hashes_match);
    CHECK(r.size == 19);
    CHECK(r.local_sha256_hex == r.remote_sha256_hex);
    CHECK(read_file(d.downloads / "hello.txt") == "Hello from peer A!\n");
    CHECK(!fs::exists(d.downloads / "hello.txt.part"));
}

static void test_empty_file(const TestDirs& d) {
    TestDirs::write(d.shared / "empty.bin", "");
    TestServer srv(real_server(d.shared));
    Socket conn = tcp_connect("127.0.0.1", srv.port);
    DownloadResult r = download_file(conn, "empty.bin", d.downloads);
    CHECK(r.hashes_match);
    CHECK(r.size == 0);
    CHECK(r.local_sha256_hex == "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    CHECK(fs::file_size(d.downloads / "empty.bin") == 0);
}

static void test_50mb_file(const TestDirs& d) {
    // Pseudo-random bytes (xorshift) so compression or patterns can't hide bugs.
    const std::size_t total = 50u * 1024 * 1024;
    {
        std::ofstream out(d.shared / "big.bin", std::ios::binary);
        std::vector<char> buf(1 << 20);
        std::uint64_t x = 0x9E3779B97F4A7C15ull;
        for (std::size_t written = 0; written < total; written += buf.size()) {
            for (char& c : buf) {
                x ^= x << 13; x ^= x >> 7; x ^= x << 17;
                c = static_cast<char>(x);
            }
            out.write(buf.data(), (std::streamsize)buf.size());
        }
    }
    const std::string source_hash = Sha256::to_hex(sha256_file(d.shared / "big.bin"));

    TestServer srv(real_server(d.shared));
    Socket conn = tcp_connect("127.0.0.1", srv.port);
    DownloadResult r = download_file(conn, "big.bin", d.downloads);
    CHECK(r.size == total);
    CHECK(r.hashes_match);
    CHECK(r.remote_sha256_hex == source_hash);
    CHECK(fs::file_size(d.downloads / "big.bin") == total);
    CHECK(Sha256::to_hex(sha256_file(d.downloads / "big.bin")) == source_hash);
}

static void test_blocks_are_64k(const TestDirs& d) {
    // Speak the protocol by hand to check the server really streams in
    // 64 KiB blocks: 200000 = 3 * 65536 + 3392.
    TestDirs::write(d.shared / "blocks.bin", std::string(200000, 'z'));
    TestServer srv(real_server(d.shared));
    Socket conn = tcp_connect("127.0.0.1", srv.port);
    send_message(conn, "blocks.bin");
    std::string frame;
    CHECK(recv_message(conn, frame) && frame.size() == 9 && frame[0] == 0);
    std::vector<std::size_t> sizes;
    std::size_t got = 0;
    while (got < 200000 && recv_message(conn, frame)) {
        sizes.push_back(frame.size());
        got += frame.size();
    }
    CHECK((sizes == std::vector<std::size_t>{65536, 65536, 65536, 3392}));
    CHECK(recv_message(conn, frame) && frame.size() == 32);  // SHA-256 trailer
}

static void test_path_traversal(const TestDirs& d) {
    TestDirs::write(d.shared / "ok.txt", "fine");
    TestServer srv(real_server(d.shared));
    Socket conn = tcp_connect("127.0.0.1", srv.port);

    // 1) A malicious client bypasses download_file() and sends raw requests.
    const std::vector<std::string> attacks = {
        "../secret.txt", "..", "sub/../../secret.txt", "/etc/passwd",
        d.root.string() + "/secret.txt", "a/b", "", ".",
        std::string("ok.txt\0/../secret.txt", 22),
    };
    for (const std::string& name : attacks) {
        send_message(conn, name);
        std::string reply;
        CHECK(recv_message(conn, reply));
        CHECK(!reply.empty() && reply[0] == static_cast<char>(TransferStatus::BadName));
        CHECK(reply.find("TOP SECRET") == std::string::npos);
    }

    // 2) The connection still works afterwards for a legitimate request.
    DownloadResult r = download_file(conn, "ok.txt", d.downloads);
    CHECK(r.hashes_match && read_file(d.downloads / "ok.txt") == "fine");

    // 3) The client library refuses unsafe names before sending anything,
    //    so it can't be tricked into writing outside downloads/ either.
    CHECK_THROWS(std::invalid_argument, download_file(conn, "../evil.txt", d.downloads));
    CHECK(!fs::exists(d.root / "evil.txt"));
}

static void test_not_found(const TestDirs& d) {
    fs::create_directories(d.shared / "subdir");
    TestServer srv(real_server(d.shared));
    Socket conn = tcp_connect("127.0.0.1", srv.port);
    CHECK_THROWS(std::runtime_error, download_file(conn, "missing.txt", d.downloads));
    CHECK_THROWS(std::runtime_error, download_file(conn, "subdir", d.downloads));  // a directory
    CHECK(!fs::exists(d.downloads / "missing.txt"));
    CHECK(!fs::exists(d.downloads / "missing.txt.part"));
}

static void test_hash_mismatch(const TestDirs& d) {
    // Fake server: correct data, wrong hash -> client must detect and discard.
    TestServer srv([](const Socket& c) {
        std::string name;
        recv_message(c, name);
        const std::uint8_t header[9] = {0, 0, 0, 0, 0, 0, 0, 0, 5};
        send_message(c, header, sizeof(header));
        send_message(c, "hello");
        send_message(c, std::string(32, '\x42'));
    });
    Socket conn = tcp_connect("127.0.0.1", srv.port);
    DownloadResult r = download_file(conn, "tampered.txt", d.downloads);
    CHECK(!r.hashes_match);
    CHECK(r.local_sha256_hex == Sha256::to_hex(Sha256::hash("hello")));
    CHECK(!fs::exists(d.downloads / "tampered.txt"));
    CHECK(!fs::exists(d.downloads / "tampered.txt.part"));
}

static void test_server_dies_midway(const TestDirs& d) {
    // Fake server promises 100 bytes, sends 10, then disconnects.
    TestServer srv([](const Socket& c) {
        std::string name;
        recv_message(c, name);
        const std::uint8_t header[9] = {0, 0, 0, 0, 0, 0, 0, 0, 100};
        send_message(c, header, sizeof(header));
        send_message(c, std::string(10, 'x'));
    });
    Socket conn = tcp_connect("127.0.0.1", srv.port);
    CHECK_THROWS(std::runtime_error, download_file(conn, "partial.bin", d.downloads));
    CHECK(!fs::exists(d.downloads / "partial.bin"));
    CHECK(!fs::exists(d.downloads / "partial.bin.part"));
}

static void test_oversized_block_rejected(const TestDirs& d) {
    // Fake server sends a data block bigger than 64 KiB -> protocol error.
    TestServer srv([](const Socket& c) {
        std::string name;
        recv_message(c, name);
        const std::uint8_t header[9] = {0, 0, 0, 0, 0, 0x01, 0x00, 0x00, 0x00};  // 16 MiB
        send_message(c, header, sizeof(header));
        send_message(c, std::string(kTransferBlockSize + 1, 'x'));
    });
    Socket conn = tcp_connect("127.0.0.1", srv.port);
    CHECK_THROWS(std::runtime_error, download_file(conn, "big.bin", d.downloads));
}

int main() {
    test_is_safe_filename();
    {
        TestDirs d;
        test_small_file(d);
        test_empty_file(d);
        test_50mb_file(d);
        test_blocks_are_64k(d);
        test_path_traversal(d);
        test_not_found(d);
        test_hash_mismatch(d);
        test_server_dies_midway(d);
        test_oversized_block_rejected(d);
    }
    if (g_failures == 0) std::cout << "All file transfer tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
