// file_client: downloads a file described by a .meta, piece by piece,
// verifying every piece. If interrupted, run it again to resume.
//
// Usage: file_client <host> <port> <file.meta> [downloads_dir]
//   e.g. file_client 127.0.0.1 6881 hello.txt.meta

#include <cstdlib>
#include <exception>
#include <filesystem>
#include <iostream>

#include "p2p/metainfo.hpp"
#include "p2p/piece_transfer.hpp"
#include "p2p/socket.hpp"

int main(int argc, char** argv) {
    if (argc < 4) {
        std::cerr << "Usage: " << argv[0] << " <host> <port> <file.meta> [downloads_dir]\n";
        return 1;
    }
    try {
        const std::string host = argv[1];
        const auto port = static_cast<std::uint16_t>(std::atoi(argv[2]));
        const p2p::Metainfo meta = p2p::load_metainfo(argv[3]);
        const std::filesystem::path downloads = argc > 4 ? argv[4] : "downloads";
        const std::uint32_t total = meta.piece_count();

        std::cout << "File: " << meta.name << " (" << meta.size << " bytes, " << total
                  << " pieces)" << std::endl;

        p2p::DownloadOptions options;
        options.on_event = [total](const p2p::PieceEvent& e) {
            using K = p2p::PieceEvent::Kind;
            switch (e.kind) {
                case K::ResumeVerified:
                    std::cout << "  piece " << e.index << ": already on disk, verified\n";
                    break;
                case K::ResumeCorrupt:
                    std::cout << "  piece " << e.index << ": on disk but corrupt, will re-download\n";
                    break;
                case K::Downloaded:
                    std::cout << "  piece " << e.index << "/" << total - 1 << ": OK"
                              << (e.attempt > 1 ? " (attempt " + std::to_string(e.attempt) + ")" : "")
                              << "\n";
                    break;
                case K::HashMismatch:
                    std::cout << "  piece " << e.index << ": HASH MISMATCH on attempt " << e.attempt
                              << ", retrying\n";
                    break;
            }
        };

        p2p::Socket conn = p2p::tcp_connect(host, port);
        const p2p::PieceDownloadResult r = p2p::download_pieces(conn, meta, downloads, options);

        std::cout << "Done: " << r.pieces_downloaded << " downloaded, " << r.pieces_resumed
                  << " resumed, " << r.hash_failures << " hash failure(s)\n"
                  << "Whole-file SHA-256 matches file ID " << p2p::Sha256::to_hex(meta.file_id)
                  << "\nSaved to " << r.saved_path.string() << std::endl;
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << "\n"
                  << "(Progress is kept; run the same command again to resume.)" << std::endl;
        return 1;
    }
    return 0;
}
