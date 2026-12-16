// Parses a package with tiiny_runtime's own WeightPackage and prints "hash offset size fnv1a" per weight.
#include "direct/weight_package.hpp"

#include <cstdio>
#include <fstream>
#include <map>
#include <vector>

int main(int argc, char **argv) {
    try {
        tiiny::xh2::WeightPackage package(argv[1]);
        std::ifstream bin(package.binary_path(), std::ios::binary);
        std::map<uint64_t, tiiny::xh2::WeightEntry> sorted(package.all_weights().begin(), package.all_weights().end());
        for (const auto &[hash, entry] : sorted) {
            std::vector<char> buf(entry.size);
            bin.seekg(static_cast<std::streamoff>(entry.file_offset));
            bin.read(buf.data(), static_cast<std::streamsize>(buf.size()));
            uint64_t h = 1469598103934665603ULL;
            for (char c : buf) {
                h = (h ^ static_cast<unsigned char>(c)) * 1099511628211ULL;
            }
            std::printf("%016llx %llu %zu %016llx\n", (unsigned long long)hash, (unsigned long long)entry.file_offset, entry.size, (unsigned long long)h);
        }
        for (const char *graph : {"a.hmm", "b.hmm"}) {
            std::printf("graph %s:", graph);
            for (const auto &e : package.graph_weights(package.manifest_path().parent_path() / graph)) {
                std::printf(" %016llx", (unsigned long long)e.hash);
            }
            std::printf("\n");
        }
    } catch (const std::exception &e) {
        std::printf("REJECTED: %s\n", e.what());
        return 2;
    }
    return 0;
}
