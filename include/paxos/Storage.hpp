#pragma once
#include <mutex>
#include "paxos/Interfaces.hpp"
#include "paxos/State.hpp"

template <typename V>
class InMemoryStorage : public IStorage<V> {
public:
    void save(const AcceptorState<V>& state) override {
        // TODO: Figure out if we really need a lock? 
        std::lock_guard lock(mu_);
        state_ = state;
    }

    AcceptorState<V> load() override {
        std::lock_guard lock(mu_);
        return state_;
    }

private:
    AcceptorState<V> state_;
    std::mutex       mu_;
};