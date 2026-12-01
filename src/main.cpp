#include <iostream>
#include <string>

#include "p2p/common.hpp"

static void print_usage() {
    std::cout << "p2p " << p2p::version() << "\n"
              << "Usage: p2p <command>\n"
              << "  version   Print version\n"
              << "  help      Show this message\n";
}

int main(int argc, char** argv) {
    if (argc < 2) {
        print_usage();
        return 0;
    }
    const std::string cmd = argv[1];
    if (cmd == "version") {
        std::cout << p2p::version() << "\n";
    } else if (cmd == "help") {
        print_usage();
    } else {
        std::cerr << "Unknown command: " << cmd << "\n";
        print_usage();
        return 1;
    }
    return 0;
}
