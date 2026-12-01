// tcp_client: connects to a server, sends one message, prints the reply.
//
// Usage: tcp_client <host> <port> <message>
//   e.g. tcp_client 127.0.0.1 6881 "hello peer"

#include <cstdlib>
#include <exception>
#include <iostream>
#include <string>

#include "p2p/framing.hpp"
#include "p2p/socket.hpp"

int main(int argc, char** argv) {
    if (argc < 4) {
        std::cerr << "Usage: " << argv[0] << " <host> <port> <message>\n";
        return 1;
    }
    try {
        const std::string host = argv[1];
        const auto port = static_cast<std::uint16_t>(std::atoi(argv[2]));
        const std::string message = argv[3];

        p2p::Socket conn = p2p::tcp_connect(host, port);
        p2p::send_message(conn, message);

        std::string reply;
        if (!p2p::recv_message(conn, reply)) {
            std::cerr << "Server closed the connection without replying\n";
            return 1;
        }
        std::cout << "Reply: " << reply << std::endl;
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
    return 0;
}
