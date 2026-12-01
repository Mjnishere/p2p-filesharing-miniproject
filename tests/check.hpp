#pragma once
// Tiny test helper shared by test files: CHECK(cond) records a failure
// (with file:line) instead of aborting, so one run reports every problem.
#include <iostream>

inline int g_failures = 0;

#define CHECK(cond)                                                              \
    do {                                                                         \
        if (!(cond)) {                                                           \
            std::cerr << __FILE__ << ":" << __LINE__ << " FAILED: " #cond "\n"; \
            ++g_failures;                                                        \
        }                                                                        \
    } while (0)

// Expect `expr` to throw an exception of type `Ex`.
#define CHECK_THROWS(Ex, expr)                                                   \
    do {                                                                         \
        bool threw_ = false;                                                     \
        try { expr; } catch (const Ex&) { threw_ = true; }                       \
        if (!threw_) {                                                           \
            std::cerr << __FILE__ << ":" << __LINE__                             \
                      << " FAILED: expected " #Ex " from " #expr "\n";           \
            ++g_failures;                                                        \
        }                                                                        \
    } while (0)
