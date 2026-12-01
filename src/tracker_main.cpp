// tracker: the (temporary) central directory of who shares what.
// A later step replaces it with multicast discovery.
//
// Usage: tracker [port] [peer_timeout_seconds]     (defaults: 6969, 90)

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <ctime>
#include <exception>
#include <iostream>
#include <mutex>
#include <thread>

#include "p2p/framing.hpp"
#include "p2p/tcp_service.hpp"
#include "p2p/tracker.hpp"

namespace {
std::atomic<bool> g_quit{false};
extern "C" void on_signal(int) { g_quit = true; }  // only sets a flag: async-signal-safe

const char* message_name(const std::string& req) {
    if (req.empty()) return "EMPTY";
    switch (static_cast<p2p::TrackerMessage>(req[0])) {
        case p2p::TrackerMessage::Announce: return "ANNOUNCE";
        case p2p::TrackerMessage::List: return "LIST";
        case p2p::TrackerMessage::Lookup: return "LOOKUP";
        case p2p::TrackerMessage::Peers: return "PEERS";
        case p2p::TrackerMessage::Leave: return "LEAVE";
    }
    return "UNKNOWN";
}
}  // namespace

int main(int argc, char** argv) {
    try {
        const auto port = static_cast<std::uint16_t>(argc > 1 ? std::atoi(argv[1]) : p2p::kDefaultTrackerPort);
        const std::chrono::seconds timeout(argc > 2 ? std::atoi(argv[2]) : p2p::kPeerTimeout.count());

        p2p::TrackerState state(timeout);
        std::mutex log_mu;
        p2p::TcpService service;
        service.start(port, [&](const p2p::Socket& conn) {
            const std::string ip = p2p::remote_ip(conn);
            std::string req;
            while (p2p::recv_message(conn, req)) {
                p2p::send_message(conn, state.handle_request(req, ip));
                std::lock_guard<std::mutex> lock(log_mu);
                std::cout << message_name(req) << " from " << ip << std::endl;
            }
        }, 10);

        std::signal(SIGINT, on_signal);
        std::signal(SIGTERM, on_signal);
        std::cout << "Tracker listening on port " << service.port() << " (peers expire after "
                  << timeout.count() << " s of silence). Ctrl+C to stop." << std::endl;
        while (!g_quit) std::this_thread::sleep_for(std::chrono::milliseconds(200));
        std::cout << "Stopping tracker" << std::endl;
        service.stop();
    } catch (const std::exception& e) {
        std::cerr << "Fatal: " << e.what() << std::endl;
        return 1;
    }
    return 0;
}
