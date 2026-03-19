#pragma once
#include <mutex>
#include "paxos/Interfaces.hpp"
#include "paxos/State.hpp"

template <typename V>
class InMemoryStorage : public IStorage<V> {
public:
    void save(const AcceptorState<V>& state) override {
        // Mutex here because the LLD specifies save() must be safe
        // even if the caller contract says single-threaded per instance.
        // Cheap insurance.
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