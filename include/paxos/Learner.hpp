#pragma once

#include <functional>
#include <memory>
#include <unordered_map>
#include <unordered_set>

#include "paxos/Interfaces.hpp"
#include "paxos/Message.hpp"
#include "paxos/Messenger.hpp"
#include "paxos/State.hpp"
#include "paxos/Types.hpp"

template <typename V>
class Learner : public IMessageHandler<V>,
                public std::enable_shared_from_this<Learner<V>> {
public:
    using ConsensusFn = std::function<void(const V&)>;

    static std::shared_ptr<Learner<V>> create(
            NodeId                        id,
            size_t                        cluster_size,
            std::shared_ptr<Messenger<V>> messenger,
            std::shared_ptr<IQuorum>      quorum,
            ConsensusFn                   on_consensus) {
        auto l = std::shared_ptr<Learner<V>>(
            new Learner(id, cluster_size,
                        messenger, std::move(quorum),
                        std::move(on_consensus)));
        messenger->register_handler(l);
        return l;
    }

    ~Learner() {
        messenger_->unregister_handler(id_);
    }

    // IMessageHandler
    NodeId node_id() const override { return id_; }

    void receive(Message<V> msg) override {
        std::visit([this](auto&& m) {
            using T = std::decay_t<decltype(m)>;
            if constexpr (std::is_same_v<T, Accepted<V>>)
                on_accepted(m);
            // Prepare, Promise, Accept, Nack — irrelevant to a Learner
        }, std::move(msg));
    }

    bool decided() const { return decided_; }

private:
    Learner(NodeId                        id,
            size_t                        cluster_size,
            std::shared_ptr<Messenger<V>> messenger,
            std::shared_ptr<IQuorum>      quorum,
            ConsensusFn                   on_consensus)
        : id_(id)
        , cluster_size_(cluster_size)
        , messenger_(std::move(messenger))
        , quorum_(std::move(quorum))
        , on_consensus_(std::move(on_consensus))
    {}

    void on_accepted(const Accepted<V>& msg) {
        if (decided_) return;  // callback fires exactly once

        auto& tally = votes_[msg.ballot];

        // Deduplicate — one vote per Acceptor per ballot.
        // This is why Tally uses unordered_set<NodeId> rather
        // than a plain counter: a retransmitted Accepted from
        // the same Acceptor must not push us past quorum spuriously.
        if (tally.voters.count(msg.from)) return;

        tally.voters.insert(msg.from);
        tally.value = msg.value;

        if (quorum_->has_quorum(tally.voters.size(), cluster_size_)) {
            decided_ = true;
            on_consensus_(tally.value);
        }
    }

    NodeId   id_;
    size_t   cluster_size_;
    bool     decided_ = false;

    // Keyed by ballot — votes for different ballots are counted
    // separately. A Learner reaches consensus only when a single
    // ballot accumulates a quorum of distinct Acceptor votes.
    std::unordered_map<BallotNumber, Tally<V>, BallotHash> votes_;

    std::shared_ptr<Messenger<V>> messenger_;
    std::shared_ptr<IQuorum>      quorum_;
    ConsensusFn                   on_consensus_;
};