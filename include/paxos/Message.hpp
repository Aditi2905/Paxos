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
    BallotNumber             ballot;   // the ballot being promised
    NodeId                   from;     // acceptor's node id
    std::optional<AcceptedValue<V>> prior;  // highest previously accepted, if any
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
    NodeId       from;   // which acceptor sent this
};
 
template<typename V>
struct Nack {
    BallotNumber ballot;       // the ballot that was rejected
    BallotNumber highest_seen; // highest ballot the acceptor has promised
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
