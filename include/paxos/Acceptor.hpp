#pragma once

#include <memory>
#include <optional>

#include "paxos/Interfaces.hpp"
#include "paxos/Message.hpp"
#include "paxos/Messenger.hpp"
#include "paxos/State.hpp"
#include "paxos/Types.hpp"

template <typename V>
class Acceptor : public IMessageHandler<V>,
                 public std::enable_shared_from_this<Acceptor<V>> {
public:
    static std::shared_ptr<Acceptor<V>> create(
            NodeId                        id,
            std::shared_ptr<Messenger<V>> messenger,
            std::shared_ptr<IStorage<V>>  storage) {
        auto a = std::shared_ptr<Acceptor<V>>(
            new Acceptor(id, messenger, storage));
        messenger->register_handler(a);
        return a;
    }

    ~Acceptor() {
        messenger_->unregister_handler(id_);
    }

    NodeId node_id() const override { return id_; }

    void receive(Message<V> msg) override {
        std::visit([this](auto&& m) {
            using T = std::decay_t<decltype(m)>;
            if      constexpr (std::is_same_v<T, Prepare<V>>) on_prepare(m);
            else if constexpr (std::is_same_v<T, Accept<V>>)  on_accept(m);
            // All other message types (Promise, Accepted, Nack)
            // are not relevant to an Acceptor — silently ignored.
        }, std::move(msg));
    }

private:
    Acceptor(NodeId                        id,
             std::shared_ptr<Messenger<V>> messenger,
             std::shared_ptr<IStorage<V>>  storage)
        : id_(id)
        , messenger_(std::move(messenger))
        , storage_(std::move(storage))
    {
        // Recover state from storage — handles crash restart correctly.
        // On a fresh Acceptor, load() returns a default-constructed
        // AcceptorState (promised_ = null ballot, accepted_ = empty).
        auto recovered = storage_->load();
        promised_ = recovered.promised;
        accepted_ = recovered.accepted;
    }

    void on_prepare(const Prepare<V>& p) {
        if (p.ballot > promised_) {
            // Update promised ballot
            promised_ = p.ballot;

            // Persist BEFORE sending — if we crash after persisting but
            // before sending, the Proposer simply gets no reply and retries.
            // If we send before persisting and then crash, we may re-promise
            // a lower ballot after restart — a safety violation.
            storage_->save({ promised_, accepted_ });

            // Reply with our current highest accepted value (if any),
            // so the Proposer can honour the prior-value constraint.
            messenger_->send(id_, p.ballot.node_id,
                Message<V>{ Promise<V>{ p.ballot, id_, accepted_ } });
        } else {
            // We have already promised a higher ballot — reject.
            messenger_->send(id_, p.ballot.node_id,
                Message<V>{ Nack<V>{ p.ballot, promised_, id_ } });
        }
    }

    void on_accept(const Accept<V>& a) {
        if (a.ballot >= promised_) {
            // Accept the value and update our promise to this ballot.
            // Updating promised_ here prevents a future Prepare with
            // the same ballot from receiving a Promise that omits this value.
            accepted_ = AcceptedValue<V>{ a.ballot, a.value };
            promised_ = a.ballot;

            // Persist BEFORE broadcasting — same crash-safety reasoning
            // as in on_prepare.
            storage_->save({ promised_, accepted_ });

            // Broadcast to all handlers — Learners need to see this.
            // We use broadcast rather than unicast because the Acceptor
            // does not track which nodes are Learners.
            messenger_->broadcast(id_,
                Message<V>{ Accepted<V>{ a.ballot, a.value, id_ } });
        }
        // If a.ballot < promised_, this is a stale Accept from a Proposer
        // whose ballot we have already superseded — silently ignore.
        // No Nack is sent here; the Proposer will discover the conflict
        // via the Learner never reaching quorum and retrying.
    }

    NodeId                          id_;
    BallotNumber                    promised_;
    std::optional<AcceptedValue<V>> accepted_;

    std::shared_ptr<Messenger<V>>   messenger_;
    std::shared_ptr<IStorage<V>>    storage_;
};