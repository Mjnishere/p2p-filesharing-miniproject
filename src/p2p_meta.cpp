// p2p_meta: create a .meta file describing how a file is split into pieces.
//
// Usage: p2p_meta <file> [output.meta]
//   Default output: <file name>.meta in the current folder,
//   e.g. p2p_meta shared/hello.txt  ->  hello.txt.meta

#include <exception>
#include <filesystem>
#include <iostream>

#include "p2p/metainfo.hpp"

int main(int argc, char** argv) {
    if (argc < 2) {
        std::cerr << "Usage: " << argv[0] << " <file> [output.meta]\n";
        return 1;
    }
    try {
        const std::filesystem::path input = argv[1];
        const p2p::Metainfo m = p2p::create_metainfo(input);
        const std::filesystem::path output = argc > 2 ? argv[2] : m.name + ".meta";
        p2p::save_metainfo(m, output);

        std::cout << "Name:        " << m.name << "\n"
                  << "Size:        " << m.size << " bytes\n"
                  << "Piece size:  " << m.piece_size << " bytes\n"
                  << "Pieces:      " << m.piece_count();
        if (m.piece_count() > 0)
            std::cout << " (last piece " << m.piece_length(m.piece_count() - 1) << " bytes)";
        std::cout << "\n"
                  << "File ID:     " << p2p::Sha256::to_hex(m.file_id) << "\n"
                  << "Written to:  " << output.string() << std::endl;
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
    return 0;
}
