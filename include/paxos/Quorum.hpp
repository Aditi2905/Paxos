#pragma once
#include "paxos/Interfaces.hpp"

class MajorityQuorum : public IQuorum {
public:
    bool has_quorum(size_t votes, size_t total) const override {
        return votes > total / 2;
    }
};