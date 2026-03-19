#pragma once

#include "paxos/Message.hpp"
#include "paxos/State.hpp"
#include "paxos/Types.hpp"

template <typename V>
class IMessageHandler {
public:
    virtual NodeId node_id() const = 0;
    virtual void receive(Message<V> msg) = 0;
    virtual ~IMessageHandler() = default;
};

class IQuorum {
public:
    virtual bool has_quorum(size_t votes, size_t total_nodes) const = 0;
    virtual ~IQuorum() = default;
}; 

template<typename V>
class IStorage {
public:
    // Must complete durably before caller sends a message.
    // Implementations must not return until the state is persistent.
    virtual void save(const AcceptorState<V>& state) = 0;
 
    // Called once on Acceptor construction to recover state after restart.
    virtual AcceptorState<V> load() = 0;
 
    virtual ~IStorage() = default;
};
