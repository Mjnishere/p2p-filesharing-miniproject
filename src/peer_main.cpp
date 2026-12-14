// peer: shares files and downloads them from other peers, with a small
// command prompt. Seeding keeps running in the background while you type.
//
// Usage: peer [--port N] [--dir FOLDER] [--iface NAME|IP] [--scan-ports FIRST-LAST]
//             [--connect IP:PORT]... [--no-sweep] [--tracker HOST:PORT]
//   Default: find peers automatically with a TCP sweep: every host of the
//   local subnet(s) and 127.0.0.1 is probed on the peer ports 6881-6890
//   (--scan-ports changes the range; give every peer a port inside it).
//   --connect asks a known peer for its peer list (for peers on other
//   subnets or outside the scanned ports); may be given several times.
//   --no-sweep switches the sweep off (only --connect / gossip then).
//   --tracker switches to the old tracker mode instead (before/after demo).
//   --iface picks the network interface (e.g. eth0, en0, or an IP address)
//   on machines with several.
//
// Commands: share <file> | list | get <file_id or name> | catalog | fetch <name or id> | peers |
//           connect <ip:port> | help | quit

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
        "  catalog                  every file on the network, from the gossiped catalog\n"
        "                           (includes peers you never talked to; no network round)\n"
        "  fetch <name or file_id>  download a file found in the catalog (then seed it)\n"
        "  peers                    known peers, and how each was found\n"
        "  connect <ip:port>        ask that peer for its peer list (other subnet / not found by the sweep)\n"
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

void print_get_result(const p2p::GetResult& r) {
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
}

// [E3] The gossiped catalog: answered from memory, no network round trip.
void cmd_catalog(p2p::Peer& peer) {
    const auto files = peer.catalog();
    if (files.empty()) { out("The catalog is empty (no files on the network yet, or gossip has not reached us)."); return; }
    std::ostringstream s;
    s << "Catalog: " << files.size() << " file(s) on the network\n";
    s << std::left << std::setw(18) << "FILE ID" << std::setw(24) << "NAME" << std::setw(12) << "SIZE"
      << std::setw(8) << "PIECES" << "HOLDERS (peer id @ address, age)";
    for (const auto& f : files) {
        s << "\n" << std::setw(18) << p2p::Sha256::to_hex(f.info.file_id).substr(0, 16) << std::setw(24) << f.info.name
          << std::setw(12) << human_size(f.info.size) << std::setw(8) << f.info.piece_count;
        bool first = true;
        for (const auto& h : f.holders) {
            s << (first ? "" : ", ");
            first = false;
            if (h.self) s << "you";
            else s << h.addr.peer_id << " @ " << h.addr.ip << ":" << h.addr.port << " (" << h.age_ms / 1000 << "s)";
        }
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
    else s << std::setw(11) << "FOUND VIA";
    s << "LAST SEEN";
    for (const auto& p : peers) {
        s << "\n" << std::setw(18) << p.addr.peer_id << std::setw(22) << (p.addr.ip + ":" + std::to_string(p.addr.port));
        if (tracker) s << std::setw(7) << p.file_count;
        else s << std::setw(11) << p.found_via;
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
        else if (a == "--scan-ports" && i + 1 < argc) {
            const std::string r = argv[++i];
            const auto dash = r.find('-');
            const int first = std::atoi(r.substr(0, dash).c_str());
            const int last = dash == std::string::npos ? first : std::atoi(r.substr(dash + 1).c_str());
            if (first <= 0 || last < first || last > 65535) {
                std::cerr << "bad --scan-ports \"" << r << "\" (expected FIRST-LAST, e.g. 6881-6890)\n";
                return 1;
            }
            cfg.discovery.scan_port_first = static_cast<std::uint16_t>(first);
            cfg.discovery.scan_port_last = static_cast<std::uint16_t>(last);
        }
        else if (a == "--connect" && i + 1 < argc) cfg.connect.push_back(argv[++i]);
        else if (a == "--no-sweep") cfg.discovery.sweep = false;
        else {
            std::cerr << "Usage: " << argv[0]
                      << " [--port N] [--dir FOLDER] [--iface NAME|IP] [--scan-ports FIRST-LAST]\n"
                         "            [--connect IP:PORT]... [--no-sweep] [--tracker HOST:PORT]\n";
            return 1;
        }
    }
    cfg.log = out;
    cfg.on_progress = on_progress;
    g_stdout_tty = ::isatty(STDOUT_FILENO) != 0;

    try {
        for (const auto& c : cfg.connect) p2p::parse_host_port(c);  // reject typos before starting
        p2p::Peer peer(cfg);
        out("Starting peer: hashing files in " + cfg.folder.string() + " ...");
        peer.start();
        std::string mode;
        if (cfg.tracker) {
            mode = "tracker " + cfg.tracker->host + ":" + std::to_string(cfg.tracker->port);
        } else {
            const auto hosts = peer.sweep_targets();
            const std::string ports = std::to_string(cfg.discovery.scan_port_first) + "-" +
                                      std::to_string(cfg.discovery.scan_port_last);
            mode = !cfg.discovery.sweep
                       ? std::string("discovery: TCP sweep OFF (connect/gossip only)")
                       : "discovery: TCP sweep of " + std::to_string(hosts.size()) + " host(s) (" +
                             (hosts.size() > 1 ? hosts[1] + " .. " + hosts.back() + " and " : "") + "127.0.0.1)" +
                             " on ports " + ports;
            if (!cfg.discovery.iface.empty()) mode += ", on " + cfg.discovery.iface;
        }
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
                    print_get_result(peer.get(arg));
                } else if (cmd == "catalog") cmd_catalog(peer);
                else if (cmd == "fetch" && !arg.empty()) print_get_result(peer.fetch(arg));
                else if (cmd == "peers") cmd_peers(peer);
                else if (cmd == "connect" && !arg.empty()) {
                    const p2p::ConnectResult r = peer.connect(arg);
                    out("Connected to peer " + r.peer_id + ": learned " + std::to_string(r.learned) +
                        " new peer(s). Type 'peers' to see them.");
                }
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
