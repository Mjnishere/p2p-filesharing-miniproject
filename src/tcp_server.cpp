// tcp_server: accepts clients one at a time. For each message received it
// replies with "ACK: <message>". Stop with Ctrl+C.
//
// Usage: tcp_server [port]        (default port 6881)

#include <cstdlib>
#include <exception>
#include <iostream>
#include <string>

#include "p2p/common.hpp"
#include "p2p/framing.hpp"
#include "p2p/socket.hpp"

int main(int argc, char** argv) {
    try {
        std::uint16_t port = p2p::kDefaultPort;
        if (argc > 1) port = static_cast<std::uint16_t>(std::atoi(argv[1]));

        p2p::Socket listener = p2p::tcp_listen(port);
        std::cout << "Listening on port " << p2p::local_port(listener) << std::endl;

        // [OS] Iterative server: one client at a time. Later steps will use
        // threads so many peers can be served concurrently.
        for (;;) {
            p2p::Socket client = p2p::tcp_accept(listener);
            std::cout << "Client connected" << std::endl;
            try {
                std::string msg;
                while (p2p::recv_message(client, msg)) {
                    std::cout << "Received (" << msg.size() << " bytes): " << msg << std::endl;
                    p2p::send_message(client, "ACK: " + msg);
                }
                std::cout << "Client disconnected" << std::endl;
            } catch (const std::exception& e) {
                // A broken client must not take the whole server down.
                std::cerr << "Client error: " << e.what() << std::endl;
            }
        }  // `client` destructor closes the connection here
    } catch (const std::exception& e) {
        std::cerr << "Fatal: " << e.what() << std::endl;
        return 1;
    }
}
