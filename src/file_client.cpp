// file_client: downloads one file from a file_server into a folder
// (default: downloads/) and checks its SHA-256.
//
// Usage: file_client <host> <port> <filename> [downloads_dir]
//   e.g. file_client 127.0.0.1 6881 hello.txt

#include <cstdlib>
#include <exception>
#include <filesystem>
#include <iostream>

#include "p2p/file_transfer.hpp"
#include "p2p/socket.hpp"

int main(int argc, char** argv) {
    if (argc < 4) {
        std::cerr << "Usage: " << argv[0] << " <host> <port> <filename> [downloads_dir]\n";
        return 1;
    }
    try {
        const std::string host = argv[1];
        const auto port = static_cast<std::uint16_t>(std::atoi(argv[2]));
        const std::string filename = argv[3];
        const std::filesystem::path downloads = argc > 4 ? argv[4] : "downloads";

        p2p::Socket conn = p2p::tcp_connect(host, port);
        p2p::DownloadResult r = p2p::download_file(conn, filename, downloads);

        std::cout << "Received " << r.size << " bytes\n"
                  << "Server SHA-256: " << r.remote_sha256_hex << "\n"
                  << "Local  SHA-256: " << r.local_sha256_hex << "\n";
        if (r.hashes_match) {
            std::cout << "MATCH - saved to " << r.saved_path.string() << std::endl;
            return 0;
        }
        std::cout << "MISMATCH - file discarded" << std::endl;
        return 2;
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
}
