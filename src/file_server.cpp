// file_server: serves files from a folder (default: shared/) to file_client.
// Clients are handled one at a time; each may request several files.
//
// Usage: file_server [port] [shared_dir]     (defaults: 6881, shared)

#include <cstdlib>
#include <exception>
#include <filesystem>
#include <iostream>

#include "p2p/common.hpp"
#include "p2p/file_transfer.hpp"
#include "p2p/socket.hpp"

namespace fs = std::filesystem;

static const char* status_name(p2p::TransferStatus s) {
    switch (s) {
        case p2p::TransferStatus::Ok: return "OK";
        case p2p::TransferStatus::NotFound: return "NOT FOUND";
        case p2p::TransferStatus::BadName: return "REJECTED (unsafe name)";
        case p2p::TransferStatus::Error: return "ERROR";
    }
    return "?";
}

int main(int argc, char** argv) {
    try {
        std::uint16_t port = p2p::kDefaultPort;
        if (argc > 1) port = static_cast<std::uint16_t>(std::atoi(argv[1]));
        const fs::path shared_dir = argc > 2 ? argv[2] : "shared";
        if (!fs::is_directory(shared_dir)) {
            std::cerr << "Shared folder does not exist: " << shared_dir << "\n";
            return 1;
        }

        p2p::Socket listener = p2p::tcp_listen(port);
        std::cout << "Serving " << fs::absolute(shared_dir) << " on port "
                  << p2p::local_port(listener) << std::endl;

        for (;;) {
            p2p::Socket client = p2p::tcp_accept(listener);
            std::cout << "Client connected" << std::endl;
            try {
                p2p::ServeResult r;
                while (p2p::serve_one_request(client, shared_dir, r)) {
                    std::cout << "Request \"" << r.filename << "\": " << status_name(r.status);
                    if (r.status == p2p::TransferStatus::Ok)
                        std::cout << ", sent " << r.size << " bytes, SHA-256 " << r.sha256_hex;
                    std::cout << std::endl;
                }
                std::cout << "Client disconnected" << std::endl;
            } catch (const std::exception& e) {
                std::cerr << "Client error: " << e.what() << std::endl;
            }
        }
    } catch (const std::exception& e) {
        std::cerr << "Fatal: " << e.what() << std::endl;
        return 1;
    }
}
