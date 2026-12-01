#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <string>

#include "check.hpp"
#include "p2p/file_io.hpp"
#include "p2p/metainfo.hpp"

namespace fs = std::filesystem;
using namespace p2p;

constexpr std::uint32_t P = kPieceSize;

static fs::path g_dir;

static std::string make_data(std::size_t size, unsigned seed) {
    std::string s(size, '\0');
    std::uint32_t x = seed * 2654435761u + 1;
    for (char& c : s) {
        x = x * 1664525u + 1013904223u;
        c = static_cast<char>(x >> 24);
    }
    return s;
}

static fs::path write_file(const std::string& name, const std::string& data) {
    const fs::path p = g_dir / name;
    std::ofstream(p, std::ios::binary).write(data.data(), static_cast<std::streamsize>(data.size()));
    return p;
}

static bool same(const Metainfo& a, const Metainfo& b) {
    return a.name == b.name && a.size == b.size && a.piece_size == b.piece_size &&
           a.piece_hashes == b.piece_hashes && a.file_id == b.file_id;
}

static void test_is_safe_filename() {
    CHECK(is_safe_filename("hello.txt"));
    CHECK(is_safe_filename("my file (1).pdf"));
    CHECK(is_safe_filename(".bashrc"));
    CHECK(!is_safe_filename(""));
    CHECK(!is_safe_filename("."));
    CHECK(!is_safe_filename(".."));
    CHECK(!is_safe_filename("../secret.txt"));
    CHECK(!is_safe_filename("/etc/passwd"));
    CHECK(!is_safe_filename("a/b"));
    CHECK(!is_safe_filename("x..y"));
    CHECK(!is_safe_filename(std::string("ok\0x", 4)));
    CHECK(!is_safe_filename("two\nlines"));  // would break the .meta format
}

static void test_piece_count_for() {
    CHECK(piece_count_for(0, P) == 0);
    CHECK(piece_count_for(1, P) == 1);
    CHECK(piece_count_for(P, P) == 1);
    CHECK(piece_count_for(P + 1, P) == 2);
    CHECK(piece_count_for(3ull * P + 1234, P) == 4);
    const auto max = std::numeric_limits<std::uint64_t>::max();
    CHECK(piece_count_for(max, P) == max / P + 1);  // no overflow
    CHECK_THROWS(std::invalid_argument, piece_count_for(10, 0));
}

static void test_last_short_piece() {
    const std::string data = make_data(3 * P + 1234, 1);
    const Metainfo m = create_metainfo(write_file("short.bin", data));
    CHECK(m.name == "short.bin");
    CHECK(m.size == data.size());
    CHECK(m.piece_count() == 4);
    CHECK(m.piece_length(0) == P && m.piece_length(2) == P);
    CHECK(m.piece_length(3) == 1234);  // the short last piece
    CHECK(m.piece_offset(3) == 3ull * P);
    CHECK_THROWS(std::out_of_range, m.piece_length(4));
    for (std::uint32_t i = 0; i < 4; ++i)
        CHECK(m.piece_hashes[i] == Sha256::hash(data.substr(m.piece_offset(i), m.piece_length(i))));
    CHECK(m.file_id == Sha256::hash(data));
}

static void test_exact_multiple_and_tiny() {
    const Metainfo two = create_metainfo(write_file("two.bin", make_data(2 * P, 2)));
    CHECK(two.piece_count() == 2 && two.piece_length(1) == P);  // no short piece

    const Metainfo one = create_metainfo(write_file("one.bin", "x"));
    CHECK(one.piece_count() == 1 && one.piece_length(0) == 1);

    const Metainfo empty = create_metainfo(write_file("empty.bin", ""));
    CHECK(empty.piece_count() == 0 && empty.size == 0);
    CHECK(Sha256::to_hex(empty.file_id) ==
          "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");

    const Metainfo custom = create_metainfo(write_file("custom.bin", make_data(2500, 3)), 1000);
    CHECK(custom.piece_count() == 3 && custom.piece_length(2) == 500);

    CHECK_THROWS(std::invalid_argument, create_metainfo(write_file("a..b", "x")));
}

static void test_save_load_round_trip() {
    const Metainfo m = create_metainfo(write_file("round.bin", make_data(P + 5, 4)));
    const fs::path meta_path = g_dir / "round.bin.meta";
    save_metainfo(m, meta_path);
    CHECK(same(load_metainfo(meta_path), m));

    const std::string text = metainfo_to_text(m);
    CHECK(text.rfind("p2p-meta 1\nname round.bin\nsize 262149\npiece_size 262144\npiece_count 2\n", 0) == 0);

    // Windows line endings are accepted.
    std::string crlf;
    for (char c : text) crlf += (c == '\n') ? std::string("\r\n") : std::string(1, c);
    CHECK(same(parse_metainfo(crlf), m));
}

static std::string replace(std::string s, const std::string& from, const std::string& to) {
    const auto pos = s.find(from);
    if (pos != std::string::npos) s.replace(pos, from.size(), to);
    return s;
}

static void test_rejects_malformed() {
    const Metainfo m = create_metainfo(write_file("bad.bin", make_data(2 * P + 7, 5)));
    const std::string good = metainfo_to_text(m);
    const std::string id = Sha256::to_hex(m.file_id);
    const std::string p1 = Sha256::to_hex(m.piece_hashes[1]);

    CHECK_THROWS(std::runtime_error, parse_metainfo(""));
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, "p2p-meta 1", "p2p-meta 2")));
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, "name bad.bin", "name ../bad.bin")));
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, "name bad.bin", "name /etc/passwd")));
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, "size 524295", "size 52429x")));
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, "size 524295", "size -1")));
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, "piece_size 262144", "piece_size 0")));
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, "piece_count 3", "piece_count 4")));
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, id, id.substr(1))));        // short hex
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, id, "zz" + id.substr(2)))); // not hex
    CHECK_THROWS(std::runtime_error, parse_metainfo(replace(good, "piece 1 " + p1, "piece 2 " + p1)));
    CHECK_THROWS(std::runtime_error, parse_metainfo(good.substr(0, good.size() - 70)));  // missing last piece
    CHECK_THROWS(std::runtime_error, parse_metainfo(good + "surprise\n"));
    CHECK(same(parse_metainfo(good + "\n\n"), m));  // trailing blank lines are fine
}

int main() {
    g_dir = fs::temp_directory_path() / ("p2p_meta_test_" + std::to_string(::getpid()));
    fs::remove_all(g_dir);
    fs::create_directories(g_dir);

    test_is_safe_filename();
    test_piece_count_for();
    test_last_short_piece();
    test_exact_multiple_and_tiny();
    test_save_load_round_trip();
    test_rejects_malformed();

    fs::remove_all(g_dir);
    if (g_failures == 0) std::cout << "All metainfo tests passed\n";
    return g_failures == 0 ? 0 : 1;
}
