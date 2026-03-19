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
        std::unique_lock lock(registry_mu_);
        handlers_[handler->node_id()] = std::move(handler);
    }

    virtual void unregister_handler(NodeId id) {
        std::unique_lock lock(registry_mu_);
        handlers_.erase(id);
    }

    // ── Routing ───────────────────────────────────────────────────────

    // Unicast — send to a single handler
    virtual void send(NodeId from, NodeId to, Message<V> msg) {
        if (should_drop(from, to, msg)) return;

        auto d = delay(from, to, msg);
        if (d.count() == 0) {
            do_deliver(to, std::move(msg));
            return;
        }

        // Delayed delivery — detach a short-lived thread.
        // Replace with a timer wheel in production.
        std::thread([this, to, msg = std::move(msg), d]() mutable {
            std::this_thread::sleep_for(d);
            do_deliver(to, std::move(msg));
        }).detach();
    }

    // Broadcast — deliver to all registered handlers except sender
    virtual void broadcast(NodeId from, Message<V> msg) {
        // Snapshot the handler list under a shared lock so we don't
        // hold the lock during delivery (which could re-enter register).
        std::vector<std::shared_ptr<IMessageHandler<V>>> targets;
        {
            std::shared_lock lock(registry_mu_);
            targets.reserve(handlers_.size());
            for (auto& [id, h] : handlers_)
                if (id != from) targets.push_back(h);
        }

        for (auto& h : targets) {
            if (should_drop(from, h->node_id(), msg)) continue;

            auto d = delay(from, h->node_id(), msg);
            if (d.count() == 0) {
                h->receive(msg);          // copy — multiple recipients
            } else {
                std::thread([h, msg, d]() mutable {
                    std::this_thread::sleep_for(d);
                    h->receive(std::move(msg));
                }).detach();
            }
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
    mutable std::shared_mutex                                        registry_mu_;
    std::unordered_map<NodeId, std::shared_ptr<IMessageHandler<V>>> handlers_;

    void do_deliver(NodeId to, Message<V> msg) {
        std::shared_lock lock(registry_mu_);
        auto it = handlers_.find(to);
        if (it != handlers_.end())
            it->second->receive(std::move(msg));
        // Unknown NodeId — silently discard (handler may have unregistered)
    }
};