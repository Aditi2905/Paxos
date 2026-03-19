#include <gtest/gtest.h>
#include <memory>

#include "paxos/Acceptor.hpp"
#include "paxos/Storage.hpp"

// ─── Test doubles ─────────────────────────────────────────────────────────────

template <typename V>
class RecordingMessenger : public Messenger<V> {
public:
    struct Sent {
        NodeId     from;
        NodeId     to;    // 0 = broadcast
        Message<V> msg;
    };

    void send(NodeId from, NodeId to, Message<V> msg) override {
        sent.push_back({ from, to, std::move(msg) });
    }
    void broadcast(NodeId from, Message<V> msg) override {
        sent.push_back({ from, 0, std::move(msg) });
    }
    void register_handler(std::shared_ptr<IMessageHandler<V>>) override {}
    void unregister_handler(NodeId) override {}

    template<typename T>
    const T& first_of_type() const {
        for (auto& s : sent)
            if (std::holds_alternative<T>(s.msg))
                return std::get<T>(s.msg);
        throw std::runtime_error("no message of requested type");
    }

    template<typename T>
    size_t count_of_type() const {
        size_t n = 0;
        for (auto& s : sent)
            if (std::holds_alternative<T>(s.msg)) n++;
        return n;
    }

    std::vector<Sent> sent;
};

// ─── Fixture ──────────────────────────────────────────────────────────────────

class AcceptorTest : public ::testing::Test {
protected:
    using V = std::string;

    static constexpr NodeId ACCEPTOR_ID = 1;
    static constexpr NodeId PROPOSER_ID = 99;

    std::shared_ptr<RecordingMessenger<V>> messenger;
    std::shared_ptr<InMemoryStorage<V>>    storage;
    std::shared_ptr<Acceptor<V>>           acceptor;

    void SetUp() override {
        messenger = std::make_shared<RecordingMessenger<V>>();
        storage   = std::make_shared<InMemoryStorage<V>>();
        acceptor  = Acceptor<V>::create(ACCEPTOR_ID, messenger, storage);
    }

    void deliver(Message<V> msg) {
        acceptor->receive(std::move(msg));
    }

    BallotNumber ballot(uint64_t round, NodeId node = PROPOSER_ID) {
        return BallotNumber{ round, node };
    }
};

// ─── Construction ─────────────────────────────────────────────────────────────

TEST_F(AcceptorTest, NodeIdIsCorrect) {
    EXPECT_EQ(acceptor->node_id(), ACCEPTOR_ID);
}

TEST_F(AcceptorTest, FreshAcceptorSendsNoMessagesOnConstruction) {
    EXPECT_TRUE(messenger->sent.empty());
}

// ─── on_prepare — happy path ──────────────────────────────────────────────────

TEST_F(AcceptorTest, PrepareWithHigherBallotSendsPromise) {
    deliver(Message<V>{ Prepare<V>{ ballot(1) } });

    ASSERT_EQ(messenger->sent.size(), 1u);
    EXPECT_TRUE(std::holds_alternative<Promise<V>>(messenger->sent[0].msg));
}

TEST_F(AcceptorTest, PromiseIsUnicastBackToProposer) {
    deliver(Message<V>{ Prepare<V>{ ballot(1) } });

    EXPECT_EQ(messenger->sent[0].from, ACCEPTOR_ID);
    EXPECT_EQ(messenger->sent[0].to,   PROPOSER_ID);
}

TEST_F(AcceptorTest, PromiseCarriesCorrectBallot) {
    auto b = ballot(3);
    deliver(Message<V>{ Prepare<V>{ b } });

    auto& promise = messenger->first_of_type<Promise<V>>();
    EXPECT_EQ(promise.ballot, b);
    EXPECT_EQ(promise.from,   ACCEPTOR_ID);
}

TEST_F(AcceptorTest, PromiseCarriesNoPriorWhenNothingAccepted) {
    deliver(Message<V>{ Prepare<V>{ ballot(1) } });

    auto& promise = messenger->first_of_type<Promise<V>>();
    EXPECT_FALSE(promise.prior.has_value());
}

TEST_F(AcceptorTest, PromiseCarriesPriorAfterAccept) {
    // Phase 1
    deliver(Message<V>{ Prepare<V>{ ballot(1) } });
    // Phase 2
    deliver(Message<V>{ Accept<V>{ ballot(1), "hello" } });

    messenger->sent.clear();

    // Second Prepare — Promise should carry the prior accepted value
    deliver(Message<V>{ Prepare<V>{ ballot(2) } });

    auto& promise = messenger->first_of_type<Promise<V>>();
    ASSERT_TRUE(promise.prior.has_value());
    EXPECT_EQ(promise.prior->value,  "hello");
    EXPECT_EQ(promise.prior->ballot, ballot(1));
}

// ─── on_prepare — rejection ───────────────────────────────────────────────────

TEST_F(AcceptorTest, PrepareWithLowerBallotSendsNack) {
    deliver(Message<V>{ Prepare<V>{ ballot(5) } });
    messenger->sent.clear();

    deliver(Message<V>{ Prepare<V>{ ballot(3) } });  // lower

    ASSERT_EQ(messenger->sent.size(), 1u);
    EXPECT_TRUE(std::holds_alternative<Nack<V>>(messenger->sent[0].msg));
}

TEST_F(AcceptorTest, NackCarriesHighestSeenBallot) {
    deliver(Message<V>{ Prepare<V>{ ballot(5) } });
    messenger->sent.clear();

    deliver(Message<V>{ Prepare<V>{ ballot(3) } });

    auto& nack = messenger->first_of_type<Nack<V>>();
    EXPECT_EQ(nack.highest_seen, ballot(5));
    EXPECT_EQ(nack.from,         ACCEPTOR_ID);
}

TEST_F(AcceptorTest, PrepareWithEqualBallotSendsNack) {
    // Equal ballot — the Acceptor has already promised this ballot
    // to whoever sent the first Prepare; the second is rejected.
    deliver(Message<V>{ Prepare<V>{ ballot(3) } });
    messenger->sent.clear();

    deliver(Message<V>{ Prepare<V>{ ballot(3) } });

    EXPECT_TRUE(std::holds_alternative<Nack<V>>(messenger->sent[0].msg));
}

// ─── on_accept — happy path ───────────────────────────────────────────────────

TEST_F(AcceptorTest, AcceptWithMatchingBallotBroadcastsAccepted) {
    deliver(Message<V>{ Prepare<V>{ ballot(1) } });
    messenger->sent.clear();

    deliver(Message<V>{ Accept<V>{ ballot(1), "hello" } });

    ASSERT_EQ(messenger->sent.size(), 1u);
    EXPECT_EQ(messenger->sent[0].to, 0u);  // broadcast
    EXPECT_TRUE(std::holds_alternative<Accepted<V>>(messenger->sent[0].msg));
}

TEST_F(AcceptorTest, AcceptedMessageCarriesCorrectFields) {
    deliver(Message<V>{ Prepare<V>{ ballot(1) } });
    deliver(Message<V>{ Accept<V>{ ballot(1), "hello" } });

    auto& accepted = messenger->first_of_type<Accepted<V>>();
    EXPECT_EQ(accepted.ballot, ballot(1));
    EXPECT_EQ(accepted.value,  "hello");
    EXPECT_EQ(accepted.from,   ACCEPTOR_ID);
}

// ─── on_accept — rejection ────────────────────────────────────────────────────

TEST_F(AcceptorTest, AcceptWithStaleBallotIsIgnored) {
    deliver(Message<V>{ Prepare<V>{ ballot(5) } });
    messenger->sent.clear();

    // Stale Accept from a Proposer whose ballot we've already superseded
    deliver(Message<V>{ Accept<V>{ ballot(3), "stale" } });

    EXPECT_TRUE(messenger->sent.empty());
}

TEST_F(AcceptorTest, AcceptWithStaleBallotDoesNotChangeAcceptedValue) {
    deliver(Message<V>{ Prepare<V>{ ballot(1) } });
    deliver(Message<V>{ Accept<V>{ ballot(1), "first"  } });
    deliver(Message<V>{ Prepare<V>{ ballot(5) } });
    messenger->sent.clear();

    deliver(Message<V>{ Accept<V>{ ballot(3), "stale" } });

    // A fresh Prepare should still see "first" as the prior value
    deliver(Message<V>{ Prepare<V>{ ballot(6) } });
    auto& promise = messenger->first_of_type<Promise<V>>();
    ASSERT_TRUE(promise.prior.has_value());
    EXPECT_EQ(promise.prior->value, "first");
}

// ─── Storage / durability ─────────────────────────────────────────────────────

TEST_F(AcceptorTest, StorageIsPersistedBeforePromiseIsSent) {
    // We verify the side-effect: after a Prepare, storage reflects
    // the new promised ballot.
    deliver(Message<V>{ Prepare<V>{ ballot(3) } });

    auto state = storage->load();
    EXPECT_EQ(state.promised, ballot(3));
}

TEST_F(AcceptorTest, StorageIsPersistedAfterAccept) {
    deliver(Message<V>{ Prepare<V>{ ballot(1) } });
    deliver(Message<V>{ Accept<V>{ ballot(1), "hello" } });

    auto state = storage->load();
    ASSERT_TRUE(state.accepted.has_value());
    EXPECT_EQ(state.accepted->value,  "hello");
    EXPECT_EQ(state.accepted->ballot, ballot(1));
}

TEST_F(AcceptorTest, CrashRecoveryRestoresState) {
    // Simulate a prior run: persist some state directly into storage
    BallotNumber prior_ballot{ 4, PROPOSER_ID };
    AcceptorState<V> saved{
        .promised = prior_ballot,
        .accepted = AcceptedValue<V>{ prior_ballot, "recovered" }
    };
    storage->save(saved);

    // Construct a new Acceptor from the same storage
    auto recovered = Acceptor<V>::create(ACCEPTOR_ID, messenger, storage);

    // A Prepare with an equal ballot should be rejected
    // (proving promised_ was restored to prior_ballot)
    recovered->receive(Message<V>{ Prepare<V>{ prior_ballot } });
    EXPECT_TRUE(std::holds_alternative<Nack<V>>(messenger->sent[0].msg));

    // A higher Prepare should carry the recovered accepted value
    messenger->sent.clear();
    recovered->receive(Message<V>{ Prepare<V>{ ballot(10) } });
    auto& promise = messenger->first_of_type<Promise<V>>();
    ASSERT_TRUE(promise.prior.has_value());
    EXPECT_EQ(promise.prior->value, "recovered");
}

// ─── receive() routing ────────────────────────────────────────────────────────

TEST_F(AcceptorTest, ReceiveIgnoresPromiseMessage) {
    Promise<V> p{ ballot(1), PROPOSER_ID, std::nullopt };
    deliver(Message<V>{ p });
    EXPECT_TRUE(messenger->sent.empty());
}

TEST_F(AcceptorTest, ReceiveIgnoresNackMessage) {
    Nack<V> n{ ballot(1), ballot(2), PROPOSER_ID };
    deliver(Message<V>{ n });
    EXPECT_TRUE(messenger->sent.empty());
}

TEST_F(AcceptorTest, ReceiveIgnoresAcceptedMessage) {
    Accepted<V> a{ ballot(1), "v", PROPOSER_ID };
    deliver(Message<V>{ a });
    EXPECT_TRUE(messenger->sent.empty());
}