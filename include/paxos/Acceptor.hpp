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
                 public std::enable_shared_from_this<Acceptor<V>>
{
public:
    // Note: We create a separate factory method so that we can `register_handler` during construction!
    static std::shared_ptr<Acceptor<V>> create(
        NodeId id,
        std::shared_ptr<Messenger<V>> messenger,
        std::shared_ptr<IStorage<V>> storage)
    {
        auto a = std::shared_ptr<Acceptor<V>>(
            new Acceptor(id, messenger, storage));
        messenger->register_handler(a);
        return a;
    }

    ~Acceptor()
    {
        messenger_->unregister_handler(id_);
    }

    NodeId node_id() const override { return id_; }

    void receive(Message<V> msg) override
    {
        std::visit([this](auto &&m)
                   {
                       using T = std::decay_t<decltype(m)>;
                       if constexpr (std::is_same_v<T, Prepare<V>>)
                           on_prepare(m);
                       else if constexpr (std::is_same_v<T, Accept<V>>)
                           on_accept(m);
                       // All other message types (Promise, Accepted, Nack)
                       // are not relevant to an Acceptor — silently ignored.
                   },
                   std::move(msg));
    }

private:
    Acceptor(NodeId id,
             std::shared_ptr<Messenger<V>> messenger,
             std::shared_ptr<IStorage<V>> storage)
        : id_(id), messenger_(std::move(messenger)), storage_(std::move(storage))
    {
        auto recovered = storage_->load();
        promised_ = recovered.promised;
        accepted_ = recovered.accepted;
    }

    void on_prepare(const Prepare<V> &p)
    {
        if (p.ballot > promised_)
        {
            promised_ = p.ballot;
            storage_->save({promised_, accepted_});
            messenger_->send(id_, p.ballot.node_id,
                             Message<V>{Promise<V>{p.ballot, id_, accepted_}});
        }
        else
        {
            messenger_->send(id_, p.ballot.node_id,
                             Message<V>{Nack<V>{p.ballot, promised_, id_}});
        }
    }

    void on_accept(const Accept<V> &a)
    {
        if (a.ballot >= promised_)
        {
            accepted_ = AcceptedValue<V>{a.ballot, a.value};
            promised_ = a.ballot;
            storage_->save({promised_, accepted_});
            messenger_->broadcast(id_,
                                  Message<V>{Accepted<V>{a.ballot, a.value, id_}});
        }
        // If a.ballot < promised_, this is a stale Accept from a Proposer
        // whose ballot we have already superseded — silently ignore.
        // No Nack is sent here; the Proposer will discover the conflict
        // via the Learner never reaching quorum and retrying.
    }

    NodeId id_;
    BallotNumber promised_;
    std::optional<AcceptedValue<V>> accepted_;

    std::shared_ptr<Messenger<V>> messenger_;
    std::shared_ptr<IStorage<V>> storage_;
};
