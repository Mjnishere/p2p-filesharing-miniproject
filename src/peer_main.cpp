// peer: shares files and downloads them from other peers, with a small
// command prompt. Seeding keeps running in the background while you type.
//
// Usage: peer [--port N] [--dir FOLDER] [--tracker HOST:PORT]
//   defaults: --port 6881 --dir peer-data --tracker 127.0.0.1:6969
//
// Commands: share <file> | list | get <file_id or name> | peers | help | quit

#include <unistd.h>

#include <cstdio>
#include <cstdlib>
#include <exception>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <string>

#include "p2p/peer.hpp"
#include "p2p/sha256.hpp"

namespace {

std::mutex g_out_mu;  // the announce thread prints too

void out(const std::string& line) {
    std::lock_guard<std::mutex> lock(g_out_mu);
    std::cout << line << std::endl;  // endl flushes: logs stay readable when piped
}

std::string human_size(std::uint64_t bytes) {
    const char* units[] = {"B", "KiB", "MiB", "GiB", "TiB"};
    double v = static_cast<double>(bytes);
    int u = 0;
    while (v >= 1024 && u < 4) { v /= 1024; ++u; }
    std::ostringstream s;
    s << std::fixed << std::setprecision(u == 0 ? 0 : 1) << v << " " << units[u];
    return s.str();
}

void print_help() {
    out("Commands:\n"
        "  share <file>             make a .meta for <file> and start seeding it\n"
        "  list                     files available on the network\n"
        "  get <file_id or name>    download a file (then seed it)\n"
        "  peers                    peers the tracker knows about\n"
        "  help                     this message\n"
        "  quit                     stop seeding and exit");
}

void cmd_list(p2p::Peer& peer) {
    const auto files = peer.list();
    if (files.empty()) { out("No files on the network yet."); return; }
    const auto mine = peer.local_files();
    std::ostringstream s;
    s << std::left << std::setw(18) << "FILE ID" << std::setw(24) << "NAME" << std::setw(12) << "SIZE"
      << std::setw(8) << "PIECES" << "SEEDERS";
    for (const auto& f : files) {
        bool have = false;
        for (const auto& m : mine) have = have || m.file_id == f.info.file_id;
        s << "\n" << std::setw(18) << p2p::Sha256::to_hex(f.info.file_id).substr(0, 16)
          << std::setw(24) << f.info.name << std::setw(12) << human_size(f.info.size)
          << std::setw(8) << f.info.piece_count << f.seeders << (have ? "  (you have it)" : "");
    }
    out(s.str());
}

void cmd_peers(p2p::Peer& peer) {
    const auto peers = peer.peers();
    std::ostringstream s;
    s << std::left << std::setw(18) << "PEER ID" << std::setw(22) << "ADDRESS" << std::setw(7) << "FILES"
      << "LAST SEEN";
    for (const auto& p : peers) {
        s << "\n" << std::setw(18) << p.addr.peer_id << std::setw(22)
          << (p.addr.ip + ":" + std::to_string(p.addr.port)) << std::setw(7) << p.file_count
          << p.seconds_since_seen << "s ago" << (p.addr.peer_id == peer.peer_id() ? "  (you)" : "");
    }
    out(s.str());
}

}  // namespace

int main(int argc, char** argv) {
    p2p::PeerConfig cfg;
    for (int i = 1; i < argc; ++i) {
        const std::string a = argv[i];
        if (a == "--port" && i + 1 < argc) cfg.port = static_cast<std::uint16_t>(std::atoi(argv[++i]));
        else if (a == "--dir" && i + 1 < argc) cfg.folder = argv[++i];
        else if (a == "--tracker" && i + 1 < argc) cfg.tracker = p2p::parse_tracker_address(argv[++i]);
        else {
            std::cerr << "Usage: " << argv[0] << " [--port N] [--dir FOLDER] [--tracker HOST:PORT]\n";
            return 1;
        }
    }
    cfg.log = out;

    try {
        p2p::Peer peer(cfg);
        out("Starting peer: hashing files in " + cfg.folder.string() + " ...");
        peer.start();
        out("Peer " + peer.peer_id() + " on port " + std::to_string(peer.port()) + ", sharing " +
            std::to_string(peer.local_files().size()) + " file(s) from " + cfg.folder.string() +
            ", tracker " + cfg.tracker.host + ":" + std::to_string(cfg.tracker.port));
        out("Type 'help' for commands.");

        const bool interactive = ::isatty(STDIN_FILENO) != 0;
        std::string line;
        for (;;) {
            if (interactive) { std::cout << "p2p> " << std::flush; }
            if (!std::getline(std::cin, line)) break;  // EOF (Ctrl+D) = quit
            std::istringstream in(line);
            std::string cmd;
            in >> cmd;
            std::string arg;
            std::getline(in >> std::ws, arg);  // rest of line: names may contain spaces
            if (cmd.empty()) continue;
            if (!interactive) out("> " + line);  // echo commands into logs

            try {
                if (cmd == "quit" || cmd == "exit") break;
                else if (cmd == "help") print_help();
                else if (cmd == "share" && !arg.empty()) {
                    const p2p::FileInfo f = peer.share(arg);
                    out("Sharing " + f.name + " (" + human_size(f.size) + ", " +
                        std::to_string(f.piece_count) + " pieces), ID " + p2p::Sha256::to_hex(f.file_id));
                } else if (cmd == "list") cmd_list(peer);
                else if (cmd == "get" && !arg.empty()) {
                    const p2p::GetResult r = peer.get(arg);
                    out("Saved to " + r.path.string() + " (" + std::to_string(r.stats.pieces_downloaded) +
                        " pieces downloaded, " + std::to_string(r.stats.pieces_resumed) +
                        " resumed) from " + r.source.ip + ":" + std::to_string(r.source.port) +
                        ". Now seeding it.");
                } else if (cmd == "peers") cmd_peers(peer);
                else out("Unknown command or missing argument. Type 'help'.");
            } catch (const std::exception& e) {
                out(std::string("Error: ") + e.what());
            }
        }
        out("Stopping peer ...");
        peer.stop();
    } catch (const std::exception& e) {
        std::cerr << "Fatal: " << e.what() << std::endl;
        return 1;
    }
    return 0;
}
