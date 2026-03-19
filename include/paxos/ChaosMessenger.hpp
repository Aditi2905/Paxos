#pragma once

#include <random>
#include <atomic>
#include "paxos/Messenger.hpp"

template <typename V>
class ChaosMessenger : public Messenger<V> {
public:
    struct Config {
        double   drop_rate    = 0.0;  // probability [0.0, 1.0] of dropping a message
        uint32_t min_delay_ms = 0;    // min artificial delay
        uint32_t max_delay_ms = 0;    // max artificial delay (0 = no delay)
        uint64_t rng_seed     = 42;   // global seed for reproducibility
    };

    explicit ChaosMessenger(Config cfg = {}) : cfg_(cfg) {}

protected:
    bool should_drop(NodeId from, NodeId to,
                     const Message<V>& msg) override {
        if (cfg_.drop_rate <= 0.0) return false;
        return drop_dist(thread_rng()) < cfg_.drop_rate;
    }

    std::chrono::milliseconds delay(NodeId from, NodeId to,
                                    const Message<V>& msg) override {
        if (cfg_.max_delay_ms == 0) return {};

        std::uniform_int_distribution<uint32_t> dist(
            cfg_.min_delay_ms, cfg_.max_delay_ms);
        return std::chrono::milliseconds{ dist(thread_rng()) };
    }

private:
    Config cfg_;

    // One RNG per calling thread — no contention, still seeded
    // deterministically from the global seed + thread id.
    std::mt19937_64& thread_rng() {
        thread_local std::mt19937_64 rng{
            cfg_.rng_seed ^
            std::hash<std::thread::id>{}(std::this_thread::get_id())
        };
        return rng;
    }

    // Separate dist object — also thread_local to avoid sharing state
    static double drop_dist(std::mt19937_64& rng) {
        thread_local std::uniform_real_distribution<double> dist{ 0.0, 1.0 };
        return dist(rng);
    }
};