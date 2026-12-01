// peer: shares files and downloads them from other peers, with a small
// command prompt. Seeding keeps running in the background while you type.
//
// Usage: peer [--port N] [--dir FOLDER] [--iface NAME|IP] [--discovery-port N]
//             [--tracker HOST:PORT]
//   Default: find peers automatically with UDP multicast (239.255.42.99:9099).
//   --tracker switches to the old tracker mode instead (before/after demo).
//   --iface picks the network interface for multicast (e.g. eth0, en0, or
//   an IP address) on machines with several.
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

std::mutex g_out_mu;  // the announce thread and download workers print too
bool g_stdout_tty = false;
bool g_progress_open = false;  // a "\r" progress line is on screen (tty only)

void out(const std::string& line) {
    std::lock_guard<std::mutex> lock(g_out_mu);
    if (g_progress_open) { std::cout << "\n"; g_progress_open = false; }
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

void out_line_locked(const std::string& line) {
    if (g_progress_open) { std::cout << "\n"; g_progress_open = false; }
    std::cout << line << std::endl;
}

// One line per received piece: which peer sent it, and the average speed.
// On a terminal the line is redrawn in place; in a log, every piece gets a line.
void on_progress(const p2p::ParallelEvent& e) {
    using K = p2p::ParallelEvent::Kind;
    std::lock_guard<std::mutex> lock(g_out_mu);
    switch (e.kind) {
        case K::PieceDone: {
            std::ostringstream s;
            const int pct = e.total ? static_cast<int>(100.0 * e.done / e.total) : 100;
            s << "[" << std::setw(5) << e.done << "/" << e.total << "] " << std::setw(3) << pct
              << "%  piece " << std::setw(5) << e.index << " from " << std::left << std::setw(21)
              << e.peer << std::right << human_size(static_cast<std::uint64_t>(e.bytes_per_second)) << "/s";
            if (g_stdout_tty) {
                std::cout << "\r\033[K" << s.str() << std::flush;
                g_progress_open = true;
            } else {
                std::cout << s.str() << std::endl;
            }
            break;
        }
        case K::BadPiece:
            out_line_locked("  piece " + std::to_string(e.index) + " from " + e.peer +
                            " FAILED its SHA-256 check -> back in the queue");
            break;
        case K::PeerFailed:
            out_line_locked("  peer " + e.peer + " dropped: " + e.detail);
            break;
        case K::PeerStarted:
            out_line_locked("  downloading from " + e.peer);
            break;
        case K::ResumeCorrupt:
            out_line_locked("  piece " + std::to_string(e.index) + " on disk is damaged, will re-download");
            break;
        case K::ResumeVerified:
            break;  // summarised at the end
    }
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
    const bool tracker = peer.uses_tracker();
    std::ostringstream s;
    if (!tracker) s << "You: " << peer.peer_id() << " on TCP port " << peer.port() << "\n";
    if (peers.empty()) {
        s << (tracker ? "The tracker knows no peers." : "No other peers discovered yet.");
        out(s.str());
        return;
    }
    s << std::left << std::setw(18) << "PEER ID" << std::setw(22) << "ADDRESS";
    if (tracker) s << std::setw(7) << "FILES";
    s << "LAST SEEN";
    for (const auto& p : peers) {
        s << "\n" << std::setw(18) << p.addr.peer_id << std::setw(22) << (p.addr.ip + ":" + std::to_string(p.addr.port));
        if (tracker) s << std::setw(7) << p.file_count;
        s << p.seconds_since_seen << "s ago" << (p.addr.peer_id == peer.peer_id() ? "  (you)" : "");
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
        else if (a == "--iface" && i + 1 < argc) cfg.discovery.iface = argv[++i];
        else if (a == "--discovery-port" && i + 1 < argc)
            cfg.discovery.port = static_cast<std::uint16_t>(std::atoi(argv[++i]));
        else {
            std::cerr << "Usage: " << argv[0]
                      << " [--port N] [--dir FOLDER] [--iface NAME|IP] [--discovery-port N] [--tracker HOST:PORT]\n";
            return 1;
        }
    }
    cfg.log = out;
    cfg.on_progress = on_progress;
    g_stdout_tty = ::isatty(STDOUT_FILENO) != 0;

    try {
        p2p::Peer peer(cfg);
        out("Starting peer: hashing files in " + cfg.folder.string() + " ...");
        peer.start();
        const std::string mode =
            cfg.tracker ? "tracker " + cfg.tracker->host + ":" + std::to_string(cfg.tracker->port)
                        : "multicast discovery " + cfg.discovery.group + ":" + std::to_string(cfg.discovery.port) +
                              (cfg.discovery.iface.empty() ? "" : " on " + cfg.discovery.iface);
        out("Peer " + peer.peer_id() + " on port " + std::to_string(peer.port()) + ", sharing " +
            std::to_string(peer.local_files().size()) + " file(s) from " + cfg.folder.string() + ", " + mode);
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
                    const auto& st = r.stats;
                    std::ostringstream s;
                    s << "Saved to " << r.path.string() << ": " << st.pieces_downloaded << " pieces in "
                      << std::fixed << std::setprecision(2) << st.seconds << " s ("
                      << human_size(st.seconds > 0 ? static_cast<std::uint64_t>(st.bytes_downloaded / st.seconds) : 0)
                      << "/s)";
                    if (st.pieces_resumed) s << ", " << st.pieces_resumed << " resumed from disk";
                    if (st.bad_pieces) s << ", " << st.bad_pieces << " bad piece(s) rejected";
                    s << "\n  pieces per peer:";
                    for (const auto& kv : st.pieces_per_peer) s << "  " << kv.first << " = " << kv.second;
                    s << "\nNow seeding it.";
                    out(s.str());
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
