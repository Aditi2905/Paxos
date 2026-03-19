#pragma once

#include <memory>
#include <stdexcept>
#include <unordered_set>

#include "paxos/Interfaces.hpp"
#include "paxos/Message.hpp"
#include "paxos/Messenger.hpp"
#include "paxos/State.hpp"
#include "paxos/Types.hpp"

template <typename V>
class Proposer : public IMessageHandler<V>, public std::enable_shared_from_this<Proposer<V>>
{
public:
    static std::shared_ptr<Proposer<V>> create(
            NodeId id, size_t cluster_size,
            std::shared_ptr<Messenger<V>> messenger,
            std::shared_ptr<IQuorum> quorum) {
        auto p = std::shared_ptr<Proposer<V>>(
            new Proposer(id, cluster_size, messenger, quorum));
        messenger->register_handler(p);
        return p;
    }

    ~Proposer();

    // IMessageHandler
    NodeId node_id() const override { return id_; }
    void receive(Message<V> msg) override;

    // Application API
    void propose(V value);

    // Called by the host on a timer tick.
    // Drives backoff retry after Conflicted state.
    void tick();

    // Current state — useful for testing and diagnostics.
    ProposerState state() const { return state_; }

private:
    Proposer(NodeId id,
             size_t cluster_size,
             std::shared_ptr<Messenger<V>> messenger,
             std::shared_ptr<IQuorum> quorum);
    
    // Phase drivers
    void start_phase1();
    void start_phase2(V value_to_use);

    // Message handlers (called from receive() via std::visit)
    void on_promise(const Promise<V> &);
    void on_nack(const Nack<V> &);

    // Identity & cluster
    NodeId id_;
    size_t cluster_size_;

    // Protocol state
    BallotNumber ballot_; // current proposal ballot
    ProposerState state_ = ProposerState::Idle;
    V client_value_;                                // value from propose()
    std::optional<AcceptedValue<V>> highest_prior_; // tracks Phase 1 constraint
    std::vector<Promise<V>> promises_;              // promises collected so far
    std::unordered_set<NodeId> seen_promises_;

    // Backoff
    uint32_t ticks_remaining_ = 0;
    uint32_t backoff_ticks_ = 0;

    uint32_t phase_timeout_ticks_    = 0;
    uint32_t phase_timeout_limit_    = 20;  // configurable

    // Dependencies
    std::shared_ptr<Messenger<V>> messenger_;
    std::shared_ptr<IQuorum> quorum_;
};

template <typename V>
Proposer<V>::Proposer(NodeId id,
                      size_t cluster_size,
                      std::shared_ptr<Messenger<V>> messenger,
                      std::shared_ptr<IQuorum> quorum)
{
    this->id_ = id;
    this->cluster_size_ = cluster_size;
    this->messenger_ = messenger;
    this->quorum_ = quorum;
}

template <typename V>
Proposer<V>::~Proposer()
{
    this->messenger_->unregister_handler(this->id_);
}

template <typename V>
void Proposer<V>::start_phase1()
{
    ballot_ = ballot_.next(id_);

    promises_.clear();
    highest_prior_.reset();
    seen_promises_.clear();
    phase_timeout_ticks_ = 0;

    state_ = ProposerState::Phase1Pending;

    messenger_->broadcast(id_, Message<V>{Prepare<V>{ballot_}});
}

template <typename V>
void Proposer<V>::propose(V value)
{
    if (this->state_ != ProposerState::Idle)
    {
        throw std::logic_error("Proposer already busy proposing another proposal!");
    }
    this->client_value_ = value;

    start_phase1();
}

template <typename V>
void Proposer<V>::on_promise(const Promise<V> &promise)
{
    if (this->state_ != ProposerState::Phase1Pending)
    {
        return;
    }

    if (!seen_promises_.insert(promise.from).second) {
        return;
    }

    (this->promises_).push_back(promise);

    if (promise.prior.has_value())
    {
        AcceptedValue<V> prior_value = promise.prior.value();
        if (!highest_prior_.has_value() ||
            prior_value.ballot > highest_prior_.value().ballot)
        {
            highest_prior_ = prior_value; // store AcceptedValue<V>, not just ballot
        }
    }

    bool quorum_reached = this->quorum_->has_quorum(promises_.size(), cluster_size_);
    if (quorum_reached)
    {
        if (highest_prior_.has_value())
        {
            start_phase2(highest_prior_.value().value);
            return;
        }
        start_phase2(client_value_);
    }
}

template <typename V>
void Proposer<V>::start_phase2(V value_to_use) {
    state_ = ProposerState::Phase2Pending;
    messenger_->broadcast(id_, Message<V>{ Accept<V>{ ballot_, value_to_use } });
}

template <typename V>
void Proposer<V>::on_nack(const Nack<V> &nack)
{
    if (state_ != ProposerState::Phase1Pending && state_ != ProposerState::Phase2Pending)
    {
        return;
    }
    ballot_ = nack.highest_seen.next(id_);
    state_ = ProposerState::Conflicted;

    backoff_ticks_ = 10; // TODO: Add jitter

    ticks_remaining_ = backoff_ticks_;
}

template <typename V>
void Proposer<V>::tick() {
    switch (state_) {
        case ProposerState::Conflicted:
            if (ticks_remaining_ == 0) return;
            if (--ticks_remaining_ == 0)
                start_phase1();
            break;

        case ProposerState::Phase1Pending:
        case ProposerState::Phase2Pending:
            // Timeout — messages were likely dropped. Restart Phase 1
            // with an escalated ballot so we don't conflict with ourselves.
            if (++phase_timeout_ticks_ >= phase_timeout_limit_) {
                phase_timeout_ticks_ = 0;
                start_phase1();
            }
            break;

        default:
            break;
    }
}

template <typename V>
void Proposer<V>::receive(Message<V> msg)
{
    std::visit([this](auto &&m)
               {
                   using T = std::decay_t<decltype(m)>;

                   if constexpr (std::is_same_v<T, Promise<V>>)
                   {
                       on_promise(m);
                   }
                   else if constexpr (std::is_same_v<T, Nack<V>>)
                   {
                       on_nack(m);
                   }
                   else if constexpr (std::is_same_v<T, Accepted<V>>)
                   {
                       // Optional: Proposer can track Accepted messages to
                       // detect its own Phase 2 quorum without relying solely
                       // on the Learner's callback. Commonly left as a no-op.
                   }
                   // Prepare and Accept are never routed to a Proposer.
                   // std::visit requires exhaustive arms, so they fall through silently.
               },
               std::move(msg));
}
