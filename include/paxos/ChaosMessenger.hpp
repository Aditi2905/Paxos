/*
    struct Config {
        double   drop_rate    = 0.0;  // probability [0.0, 1.0] of dropping a message
        uint32_t min_delay_ms = 0;    // min artificial delay
        uint32_t max_delay_ms = 0;    // max artificial delay (0 = no delay)
        uint64_t rng_seed     = 42;   // global seed for reproducibility
    };
*/

#pragma once

#include <random>
#include "paxos/Messenger.hpp"

template <typename V>
class ChaosMessenger : public Messenger<V> {
public:
    struct Config {
        double   drop_rate = 0.0;
        uint32_t min_delay_ms = 0;    // Unused - Kept for backward compatibility
        uint32_t max_delay_ms = 0;    // Unused - Kept for backward compatibility
        uint64_t rng_seed  = 42;
    };

    explicit ChaosMessenger(Config cfg = {})
        : cfg_(cfg)
        , rng_(cfg.rng_seed)      // fresh RNG on every construction
        , drop_dist_(0.0, 1.0)
    {}

protected:
    bool should_drop(NodeId, NodeId, const Message<V>&) override {
        if (cfg_.drop_rate <= 0.0) return false;
        return drop_dist_(rng_) < cfg_.drop_rate;
    }

private:
    Config                                 cfg_;
    std::mt19937_64                        rng_;       // instance member — resets with each new object
    std::uniform_real_distribution<double> drop_dist_;
};