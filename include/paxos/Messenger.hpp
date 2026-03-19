#pragma once

#include <unordered_map>
#include <memory>
#include <shared_mutex>
#include <thread>
#include <chrono>

#include "paxos/Interfaces.hpp"
#include "paxos/Message.hpp"
#include "paxos/Types.hpp"

template <typename V>
class Messenger {
public:
    virtual ~Messenger() = default;

    // ── Registry ──────────────────────────────────────────────────────
    virtual void register_handler(std::shared_ptr<IMessageHandler<V>> handler) {
        handlers_[handler->node_id()] = std::move(handler);
    }

    virtual void unregister_handler(NodeId id) {
        handlers_.erase(id);
    }

    // ── Routing ───────────────────────────────────────────────────────

    virtual void send(NodeId from, NodeId to, Message<V> msg) {
        if (should_drop(from, to, msg)) return;
        auto it = handlers_.find(to);
        if (it != handlers_.end())
            it->second->receive(std::move(msg));
    }

    virtual void broadcast(NodeId from, Message<V> msg) {
        // Snapshot first — receive() may modify handlers_ (e.g. via
        // unregister in destructor) so we must not iterate and deliver
        // at the same time.
        std::vector<std::shared_ptr<IMessageHandler<V>>> targets;
        targets.reserve(handlers_.size());
        for (auto& [id, h] : handlers_)
            if (id != from) targets.push_back(h);

        for (auto& h : targets) {
            if (should_drop(from, h->node_id(), msg)) continue;
            h->receive(msg);  // copy — multiple recipients
        }
    }

protected:
    // ── Hooks for subclasses ──────────────────────────────────────────
    virtual bool should_drop(NodeId /*from*/, NodeId /*to*/,
                              const Message<V>& /*msg*/) {
        return false;
    }

    virtual std::chrono::milliseconds delay(NodeId /*from*/, NodeId /*to*/,
                                            const Message<V>& /*msg*/) {
        return std::chrono::milliseconds{ 0 };
    }

private:
    std::unordered_map<NodeId, std::shared_ptr<IMessageHandler<V>>> handlers_;
};