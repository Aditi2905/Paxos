#include <gtest/gtest.h>
#include <memory>
#include <vector>

#include "paxos/Proposer.hpp"
#include "paxos/Quorum.hpp"

// ─── Test doubles ────────────────────────────────────────────────────────────

// Records every message broadcast/sent through it
template <typename V>
class RecordingMessenger : public Messenger<V> {
public:
    struct Sent {
        NodeId      from;
        NodeId      to;   // 0 = broadcast
        Message<V>  msg;
    };

    void send(NodeId from, NodeId to, Message<V> msg) override {
        sent.push_back({ from, to, msg });
    }
    void broadcast(NodeId from, Message<V> msg) override {
        sent.push_back({ from, 0, msg });
    }
    void register_handler(std::shared_ptr<IMessageHandler<V>>) override {}
    void unregister_handler(NodeId) override {}

    std::vector<Sent> sent;

    // Convenience helpers
    template <typename T>
    size_t count_of_type() const {
        size_t n = 0;
        for (auto& s : sent)
            if (std::holds_alternative<T>(s.msg)) n++;
        return n;
    }

    template<typename T>
    const T& first_of_type() const {
        for (auto& s : sent)
            if (std::holds_alternative<T>(s.msg))
                return std::get<T>(s.msg);
        throw std::runtime_error("no message of requested type");
    }
};

// ─── Fixture ─────────────────────────────────────────────────────────────────

class ProposerTest : public ::testing::Test {
protected:
    using V = std::string;

    static constexpr NodeId PROPOSER_ID  = 99;
    static constexpr size_t CLUSTER_SIZE = 3;   // quorum = 2

    std::shared_ptr<RecordingMessenger<V>> messenger;
    std::shared_ptr<MajorityQuorum>        quorum;
    std::shared_ptr<Proposer<V>>           proposer;

    void SetUp() override {
        messenger = std::make_shared<RecordingMessenger<V>>();
        quorum    = std::make_shared<MajorityQuorum>();
        proposer  = Proposer<V>::create(PROPOSER_ID, CLUSTER_SIZE, messenger, quorum);
    }

    // Helper: inject a message into the proposer
    void deliver(Message<V> msg) {
        proposer->receive(std::move(msg));
    }

    // Build a Promise from acceptor `from`, optionally carrying a prior value
    Promise<V> make_promise(NodeId from, BallotNumber ballot,
                            std::optional<AcceptedValue<V>> prior = std::nullopt) {
        return Promise<V>{ ballot, from, prior };
    }

    Nack<V> make_nack(NodeId from, BallotNumber rejected, BallotNumber highest) {
        return Nack<V>{ rejected, highest, from };
    }
};

// ─── Construction ─────────────────────────────────────────────────────────────

TEST_F(ProposerTest, InitialStateIsIdle) {
    EXPECT_EQ(proposer->state(), ProposerState::Idle);
}

TEST_F(ProposerTest, NodeIdIsCorrect) {
    EXPECT_EQ(proposer->node_id(), PROPOSER_ID);
}

// ─── propose() ────────────────────────────────────────────────────────────────

TEST_F(ProposerTest, ProposeBroadcastsPrepare) {
    proposer->propose("hello");

    ASSERT_EQ(messenger->sent.size(), 1u);
    EXPECT_EQ(messenger->sent[0].from, PROPOSER_ID);
    EXPECT_EQ(messenger->sent[0].to,   0u);   // broadcast
    EXPECT_TRUE(std::holds_alternative<Prepare<V>>(messenger->sent[0].msg));
}

TEST_F(ProposerTest, ProposeTransitionsToPhase1Pending) {
    proposer->propose("hello");
    EXPECT_EQ(proposer->state(), ProposerState::Phase1Pending);
}

TEST_F(ProposerTest, ProposeSetsNonZeroBallot) {
    proposer->propose("hello");
    auto& prepare = std::get<Prepare<V>>(messenger->sent[0].msg);
    EXPECT_GT(prepare.ballot.round, 0u);
    EXPECT_EQ(prepare.ballot.node_id, PROPOSER_ID);
}

TEST_F(ProposerTest, ProposeWhileBusyThrows) {
    proposer->propose("hello");
    EXPECT_THROW(proposer->propose("world"), std::logic_error);
}

// ─── Phase 1 — promise collection ────────────────────────────────────────────

TEST_F(ProposerTest, SinglePromiseDoesNotReachQuorum) {
    proposer->propose("hello");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    deliver(Message<V>{ make_promise(1, ballot) });

    // No Accept broadcast yet — quorum not reached
    EXPECT_EQ(messenger->sent.size(), 1u);   // only the Prepare
    EXPECT_EQ(proposer->state(), ProposerState::Phase1Pending);
}

TEST_F(ProposerTest, QuorumOfPromisesTriggersPhase2) {
    proposer->propose("hello");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    deliver(Message<V>{ make_promise(1, ballot) });
    deliver(Message<V>{ make_promise(2, ballot) });   // quorum reached

    EXPECT_EQ(proposer->state(), ProposerState::Phase2Pending);

    // An Accept broadcast should have been sent
    ASSERT_EQ(messenger->sent.size(), 2u);
    EXPECT_TRUE(std::holds_alternative<Accept<V>>(messenger->sent[1].msg));
}

TEST_F(ProposerTest, Phase2UsesClientValueWhenNoPrior) {
    proposer->propose("hello");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    deliver(Message<V>{ make_promise(1, ballot) });
    deliver(Message<V>{ make_promise(2, ballot) });

    auto& accept = std::get<Accept<V>>(messenger->sent[1].msg);
    EXPECT_EQ(accept.value, "hello");
    EXPECT_EQ(accept.ballot, ballot);
}

TEST_F(ProposerTest, Phase2UsesPriorValueWhenPresent) {
    proposer->propose("my-value");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    // One acceptor carries a prior accepted value from an earlier ballot
    BallotNumber prior_ballot{ ballot.round - 1, 1 };
    AcceptedValue<V> prior{ prior_ballot, "prior-value" };

    deliver(Message<V>{ make_promise(1, ballot, prior) });
    deliver(Message<V>{ make_promise(2, ballot) });   // no prior

    auto& accept = std::get<Accept<V>>(messenger->sent[1].msg);
    EXPECT_EQ(accept.value, "prior-value");   // must use prior, not "my-value"
}

TEST_F(ProposerTest, Phase2UsesHighestBallotPriorWhenMultiplePriorsPresent) {
    proposer->propose("my-value");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    BallotNumber low_ballot{ 1, 1 };
    BallotNumber high_ballot{ 2, 2 };

    AcceptedValue<V> low_prior { low_ballot,  "stale-value"  };
    AcceptedValue<V> high_prior{ high_ballot, "correct-value" };

    // Deliver high-ballot prior first, then low — order must not matter
    deliver(Message<V>{ make_promise(1, ballot, high_prior) });
    deliver(Message<V>{ make_promise(2, ballot, low_prior)  });

    auto& accept = std::get<Accept<V>>(messenger->sent[1].msg);
    EXPECT_EQ(accept.value, "correct-value");
}

TEST_F(ProposerTest, DuplicatePromiseFromSameNodeNotCountedTwice) {
    proposer->propose("hello");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    // Two promises from the same node — should not count as quorum
    deliver(Message<V>{ make_promise(1, ballot) });
    deliver(Message<V>{ make_promise(1, ballot) });   // duplicate

    // Quorum of 2 not legitimately reached — still Phase1Pending
    // (This test will fail until dedup logic is added to on_promise)
    EXPECT_EQ(proposer->state(), ProposerState::Phase1Pending);
}

TEST_F(ProposerTest, PromiseIgnoredIfNotInPhase1Pending) {
    // Deliver a Promise without ever calling propose()
    deliver(Message<V>{ make_promise(1, BallotNumber{1, 99}) });

    EXPECT_EQ(proposer->state(), ProposerState::Idle);
    EXPECT_EQ(messenger->sent.size(), 0u);
}

// ─── Nack handling ────────────────────────────────────────────────────────────

TEST_F(ProposerTest, NackTransitionsToConflicted) {
    proposer->propose("hello");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    deliver(Message<V>{ make_nack(1, ballot, BallotNumber{5, 2}) });

    EXPECT_EQ(proposer->state(), ProposerState::Conflicted);
}

TEST_F(ProposerTest, NackEscalatesBallotAboveHighestSeen) {
    proposer->propose("hello");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    BallotNumber highest_seen{ 5, 2 };
    deliver(Message<V>{ make_nack(1, ballot, highest_seen) });

    // After backoff, Phase 1 restarts with an escalated ballot
    for (int i = 0; i < 10; ++i) proposer->tick();

    // A second Prepare should have been broadcast
    ASSERT_GE(messenger->sent.size(), 2u);
    auto& second_prepare = std::get<Prepare<V>>(messenger->sent[1].msg);
    EXPECT_GT(second_prepare.ballot, highest_seen);
    EXPECT_EQ(second_prepare.ballot.node_id, PROPOSER_ID);
}

TEST_F(ProposerTest, NackIgnoredIfNotInActivePhase) {
    // Nack arrives before any proposal
    deliver(Message<V>{ make_nack(1, BallotNumber{1,1}, BallotNumber{2,2}) });
    EXPECT_EQ(proposer->state(), ProposerState::Idle);
}

// ─── Backoff / tick ───────────────────────────────────────────────────────────

TEST_F(ProposerTest, TickIgnoredWhenNotConflicted) {
    proposer->propose("hello");
    ASSERT_EQ(proposer->state(), ProposerState::Phase1Pending);

    // tick() while Phase1Pending — must not crash or underflow
    proposer->tick();
    EXPECT_EQ(proposer->state(), ProposerState::Phase1Pending);
}

TEST_F(ProposerTest, BackoffRetryRestartsPhase1) {
    proposer->propose("hello");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    deliver(Message<V>{ make_nack(1, ballot, BallotNumber{3, 2}) });
    ASSERT_EQ(proposer->state(), ProposerState::Conflicted);

    // Drive ticks until retry fires (backoff_ticks_ = 10 per implementation)
    for (int i = 0; i < 10; ++i) proposer->tick();

    EXPECT_EQ(proposer->state(), ProposerState::Phase1Pending);
    ASSERT_GE(messenger->sent.size(), 2u);
    EXPECT_TRUE(std::holds_alternative<Prepare<V>>(messenger->sent[1].msg));
}

TEST_F(ProposerTest, BackoffDoesNotRetryBeforeCountExpires) {
    proposer->propose("hello");
    auto ballot = std::get<Prepare<V>>(messenger->sent[0].msg).ballot;

    deliver(Message<V>{ make_nack(1, ballot, BallotNumber{3, 2}) });

    for (int i = 0; i < 5; ++i) proposer->tick();   // one short

    EXPECT_EQ(proposer->state(), ProposerState::Conflicted);
    EXPECT_EQ(messenger->sent.size(), 1u);   // still only the first Prepare
}

// ─── receive() routing ────────────────────────────────────────────────────────

TEST_F(ProposerTest, ReceiveIgnoresPrepareMessage) {
    proposer->propose("hello");
    size_t count_before = messenger->sent.size();

    // A Prepare arriving at a Proposer should be silently ignored
    deliver(Message<V>{ Prepare<V>{ BallotNumber{1, 1} } });

    EXPECT_EQ(messenger->sent.size(), count_before);
    EXPECT_EQ(proposer->state(), ProposerState::Phase1Pending);
}

TEST_F(ProposerTest, ReceiveIgnoresAcceptMessage) {
    proposer->propose("hello");
    size_t count_before = messenger->sent.size();

    deliver(Message<V>{ Accept<V>{ BallotNumber{1, 1}, "x" } });

    EXPECT_EQ(messenger->sent.size(), count_before);
}
