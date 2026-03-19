#pragma once

#include <optional>
#include <unordered_set>

#include "paxos/Types.hpp"

template <typename V>
struct AcceptedValue {
    BallotNumber ballot;
    V value;
};

template<typename V>
struct AcceptorState {
    BallotNumber                    promised;  // highest ballot promised
    std::optional<AcceptedValue<V>> accepted;  // most recent accepted (ballot, value)
};

enum class ProposerState : uint8_t {
    Idle,          // initial state, no proposal in flight
    Phase1Pending, // Prepare sent, collecting Promises
    Phase2Pending, // Accept sent, waiting for Accepted
    Decided,       // consensus reached (terminal, successful)
    Conflicted,    // received Nack, backing off before retry
};


template<typename V>
struct Tally {
    V                          value;
    std::unordered_set<NodeId> voters;  // deduplicates by Acceptor NodeId
};
