#pragma once

#include <optional>

#include "paxos/State.hpp"
#include "paxos/Types.hpp"

template<typename V>
struct Prepare {
    BallotNumber ballot;
};
 
template<typename V>
struct Promise {
    BallotNumber             ballot;
    NodeId                   from;
    std::optional<AcceptedValue<V>> prior;
};
 
template<typename V>
struct Accept {
    BallotNumber ballot;
    V            value;
};
 
template<typename V>
struct Accepted {
    BallotNumber ballot;
    V            value;
    NodeId       from;
};
 
template<typename V>
struct Nack {
    BallotNumber ballot;
    BallotNumber highest_seen;
    NodeId       from;
};
 
template<typename V>
using Message = std::variant<
    Prepare<V>,
    Promise<V>,
    Accept<V>,
    Accepted<V>,
    Nack<V>
>;
