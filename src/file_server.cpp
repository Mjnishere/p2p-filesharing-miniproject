// file_server: shares every file in a folder (default: shared/) piece by
// piece. Clients ask for (file ID, piece index); see piece_transfer.hpp.
//
// Usage: file_server [port] [shared_dir]     (defaults: 6881, shared)

#include <cstdlib>
#include <exception>
#include <filesystem>
#include <iostream>

#include "p2p/common.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/socket.hpp"

int main(int argc, char** argv) {
    try {
        std::uint16_t port = p2p::kDefaultPort;
        if (argc > 1) port = static_cast<std::uint16_t>(std::atoi(argv[1]));
        const std::filesystem::path shared_dir = argc > 2 ? argv[2] : "shared";

        std::cout << "Hashing files in " << shared_dir.string() << " ..." << std::endl;
        const p2p::PieceServer server(shared_dir);
        for (const p2p::SharedFile* f : server.files()) {
            std::cout << "  " << p2p::Sha256::to_hex(f->meta.file_id).substr(0, 16) << "...  "
                      << f->meta.name << "  (" << f->meta.size << " bytes, "
                      << f->meta.piece_count() << " pieces)" << std::endl;
        }

        p2p::Socket listener = p2p::tcp_listen(port);
        std::cout << "Serving " << server.files().size() << " file(s) on port "
                  << p2p::local_port(listener) << std::endl;

        for (;;) {
            p2p::Socket client = p2p::tcp_accept(listener);
            std::cout << "Client connected" << std::endl;
            try {
                const std::size_t n = server.serve_connection(client);
                std::cout << "Client disconnected after " << n << " request(s)" << std::endl;
            } catch (const std::exception& e) {
                std::cerr << "Client error: " << e.what() << std::endl;
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "Fatal: " << e.what() << std::endl;
        return 1;
    }
}
