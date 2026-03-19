#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "paxos/Interfaces.hpp"
#include "paxos/Learner.hpp"
#include "paxos/Message.hpp"
#include "paxos/Messenger.hpp"
#include "paxos/Quorum.hpp"
#include "paxos/State.hpp"
#include "paxos/Types.hpp"

// ─── Test double ──────────────────────────────────────────────────────────────
// The Learner never sends or broadcasts anything — it only receives.
// We still need a Messenger for registration/unregistration in create().
// A no-op stub is sufficient; we don't need a RecordingMessenger here.

template <typename V>
class StubMessenger : public Messenger<V> {
public:
    void send(NodeId, NodeId, Message<V>) override {}
    void broadcast(NodeId, Message<V>) override {}
    void register_handler(std::shared_ptr<IMessageHandler<V>>) override {}
    void unregister_handler(NodeId) override {}
};

// ─── Helpers ──────────────────────────────────────────────────────────────────

// Convenience: build an Accepted message
template <typename V>
Accepted<V> make_accepted(NodeId from, BallotNumber ballot, const V& value) {
    return Accepted<V>{ ballot, value, from };
}

// ─── 3-node fixture (quorum = 2) ──────────────────────────────────────────────

class LearnerTest : public ::testing::Test {
protected:
    using V = std::string;

    static constexpr NodeId LEARNER_ID   = 10;
    static constexpr size_t CLUSTER_SIZE = 3;

    // Acceptor IDs used throughout
    static constexpr NodeId A1 = 1;
    static constexpr NodeId A2 = 2;
    static constexpr NodeId A3 = 3;

    // A single fixed proposer ballot for convenience
    const BallotNumber B1{ 1, 99 };
    const BallotNumber B2{ 2, 99 };
    const BallotNumber B3{ 3, 99 };

    std::shared_ptr<StubMessenger<V>> messenger;
    std::shared_ptr<MajorityQuorum>   quorum;
    std::shared_ptr<Learner<V>>       learner;

    std::vector<V> consensus_calls;

    void SetUp() override {
        messenger = std::make_shared<StubMessenger<V>>();
        quorum    = std::make_shared<MajorityQuorum>();
        rebuild_learner();
    }

    // Recreate the learner — useful for tests that need a fresh instance
    // mid-test (e.g. crash-recovery or re-election scenarios).
    void rebuild_learner() {
        consensus_calls.clear();
        learner = Learner<V>::create(
            LEARNER_ID, CLUSTER_SIZE, messenger, quorum,
            [this](const V& v) { consensus_calls.push_back(v); });
    }

    void deliver(Message<V> msg) {
        learner->receive(std::move(msg));
    }
};

// ════════════════════════════════════════════════════════════════════════════
//  Construction
// ════════════════════════════════════════════════════════════════════════════

TEST_F(LearnerTest, InitiallyNotDecided) {
    EXPECT_FALSE(learner->decided());
}

TEST_F(LearnerTest, CorrectNodeId) {
    EXPECT_EQ(learner->node_id(), LEARNER_ID);
}

TEST_F(LearnerTest, NoCallbackOnConstruction) {
    EXPECT_TRUE(consensus_calls.empty());
}

// ════════════════════════════════════════════════════════════════════════════
//  Below quorum
// ════════════════════════════════════════════════════════════════════════════

TEST_F(LearnerTest, SingleAcceptedDoesNotReachQuorum) {
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });

    EXPECT_FALSE(learner->decided());
    EXPECT_TRUE(consensus_calls.empty());
}

TEST_F(LearnerTest, StaysUndecidedOneShortOfQuorum) {
    // Cluster=3, quorum=2. Deliver only 1.
    deliver(Message<V>{ make_accepted<V>(A1, B1, "v") });

    EXPECT_FALSE(learner->decided());
    EXPECT_EQ(consensus_calls.size(), 0u);
}

// ════════════════════════════════════════════════════════════════════════════
//  Quorum reached
// ════════════════════════════════════════════════════════════════════════════

TEST_F(LearnerTest, QuorumFiresCallback) {
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });
    deliver(Message<V>{ make_accepted<V>(A2, B1, "hello") });

    ASSERT_EQ(consensus_calls.size(), 1u);
    EXPECT_EQ(consensus_calls[0], "hello");
}

TEST_F(LearnerTest, DecidedIsTrueAfterQuorum) {
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });
    deliver(Message<V>{ make_accepted<V>(A2, B1, "hello") });

    EXPECT_TRUE(learner->decided());
}

TEST_F(LearnerTest, CallbackReceivesCorrectValue) {
    deliver(Message<V>{ make_accepted<V>(A1, B1, "consensus-value") });
    deliver(Message<V>{ make_accepted<V>(A2, B1, "consensus-value") });

    EXPECT_EQ(consensus_calls[0], "consensus-value");
}

// ════════════════════════════════════════════════════════════════════════════
//  Callback fires exactly once
// ════════════════════════════════════════════════════════════════════════════

TEST_F(LearnerTest, CallbackFiresExactlyOnceEvenWithExtraAccepted) {
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });
    deliver(Message<V>{ make_accepted<V>(A2, B1, "hello") });  // quorum — fires
    deliver(Message<V>{ make_accepted<V>(A3, B1, "hello") });  // extra — silent

    EXPECT_EQ(consensus_calls.size(), 1u);
}

TEST_F(LearnerTest, LateAcceptedOnDifferentBallotAfterDecisionIsIgnored) {
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });
    deliver(Message<V>{ make_accepted<V>(A2, B1, "hello") });  // decided

    // A delayed Accepted from a stale round — must not fire callback again
    deliver(Message<V>{ make_accepted<V>(A1, B2, "hello") });
    deliver(Message<V>{ make_accepted<V>(A2, B2, "hello") });

    EXPECT_EQ(consensus_calls.size(), 1u);
}

// ════════════════════════════════════════════════════════════════════════════
//  Deduplication — same Acceptor, same ballot
// ════════════════════════════════════════════════════════════════════════════

TEST_F(LearnerTest, DuplicateAcceptedFromSameAcceptorNotCounted) {
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });  // same node — ignored

    // A1 voted twice but only counts as one — quorum not reached
    EXPECT_FALSE(learner->decided());
    EXPECT_TRUE(consensus_calls.empty());
}

TEST_F(LearnerTest, DuplicateThenLegitimateVoteReachesQuorum) {
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });  // duplicate — ignored
    deliver(Message<V>{ make_accepted<V>(A2, B1, "hello") });  // new node — quorum

    EXPECT_TRUE(learner->decided());
    ASSERT_EQ(consensus_calls.size(), 1u);
    EXPECT_EQ(consensus_calls[0], "hello");
}

TEST_F(LearnerTest, ManyDuplicatesFromSameAcceptorNeverReachQuorum) {
    // Flood from a single Acceptor — must never trigger consensus
    for (int i = 0; i < 10; ++i)
        deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });

    EXPECT_FALSE(learner->decided());
    EXPECT_TRUE(consensus_calls.empty());
}

// ════════════════════════════════════════════════════════════════════════════
//  Multiple ballots — per-ballot tallying
// ════════════════════════════════════════════════════════════════════════════

TEST_F(LearnerTest, VotesOnDifferentBallotsAreTrackedSeparately) {
    // A1 votes on B1, A2 votes on B2 — neither ballot reaches quorum
    deliver(Message<V>{ make_accepted<V>(A1, B1, "value-a") });
    deliver(Message<V>{ make_accepted<V>(A2, B2, "value-b") });

    EXPECT_FALSE(learner->decided());
    EXPECT_TRUE(consensus_calls.empty());
}

TEST_F(LearnerTest, QuorumOnHigherBallotWins) {
    // B1 gets only 1 vote (stale round)
    deliver(Message<V>{ make_accepted<V>(A1, B1, "old") });

    // B2 gets a full quorum
    deliver(Message<V>{ make_accepted<V>(A1, B2, "new") });
    deliver(Message<V>{ make_accepted<V>(A2, B2, "new") });

    EXPECT_TRUE(learner->decided());
    ASSERT_EQ(consensus_calls.size(), 1u);
    EXPECT_EQ(consensus_calls[0], "new");
}

TEST_F(LearnerTest, SplitVotesAcrossThreeBallotsNeverReachQuorum) {
    // Three ballots, one vote each — no single ballot has quorum
    deliver(Message<V>{ make_accepted<V>(A1, B1, "a") });
    deliver(Message<V>{ make_accepted<V>(A2, B2, "b") });
    deliver(Message<V>{ make_accepted<V>(A3, B3, "c") });

    EXPECT_FALSE(learner->decided());
    EXPECT_TRUE(consensus_calls.empty());
}

TEST_F(LearnerTest, CorrectBallotValueChosenWhenMultipleBallotsActive) {
    // B1: A1 votes. B2: A2 + A3 vote — B2 reaches quorum.
    deliver(Message<V>{ make_accepted<V>(A1, B1, "stale") });
    deliver(Message<V>{ make_accepted<V>(A2, B2, "chosen") });
    deliver(Message<V>{ make_accepted<V>(A3, B2, "chosen") });

    ASSERT_EQ(consensus_calls.size(), 1u);
    EXPECT_EQ(consensus_calls[0], "chosen");
}

// ════════════════════════════════════════════════════════════════════════════
//  receive() routing — irrelevant message types silently ignored
// ════════════════════════════════════════════════════════════════════════════

TEST_F(LearnerTest, ReceiveIgnoresPrepare) {
    deliver(Message<V>{ Prepare<V>{ B1 } });

    EXPECT_FALSE(learner->decided());
    EXPECT_TRUE(consensus_calls.empty());
}

TEST_F(LearnerTest, ReceiveIgnoresPromise) {
    deliver(Message<V>{ Promise<V>{ B1, 99, std::nullopt } });

    EXPECT_FALSE(learner->decided());
    EXPECT_TRUE(consensus_calls.empty());
}

TEST_F(LearnerTest, ReceiveIgnoresAccept) {
    deliver(Message<V>{ Accept<V>{ B1, "v" } });

    EXPECT_FALSE(learner->decided());
    EXPECT_TRUE(consensus_calls.empty());
}

TEST_F(LearnerTest, ReceiveIgnoresNack) {
    deliver(Message<V>{ Nack<V>{ B1, B2, 99 } });

    EXPECT_FALSE(learner->decided());
    EXPECT_TRUE(consensus_calls.empty());
}

TEST_F(LearnerTest, IrrelevantMessagesDoNotInterfereWithVoteCounting) {
    // Deliver a mix of irrelevant messages between valid votes
    deliver(Message<V>{ Prepare<V>{ B1 } });
    deliver(Message<V>{ make_accepted<V>(A1, B1, "hello") });
    deliver(Message<V>{ Nack<V>{ B1, B2, 99 } });
    deliver(Message<V>{ make_accepted<V>(A2, B1, "hello") });  // quorum

    EXPECT_TRUE(learner->decided());
    ASSERT_EQ(consensus_calls.size(), 1u);
    EXPECT_EQ(consensus_calls[0], "hello");
}

// ════════════════════════════════════════════════════════════════════════════
//  5-node cluster (quorum = 3)
// ════════════════════════════════════════════════════════════════════════════

class LearnerFiveNodeTest : public ::testing::Test {
protected:
    using V = std::string;

    static constexpr NodeId LEARNER_ID   = 10;
    static constexpr size_t CLUSTER_SIZE = 5;

    const BallotNumber B1{ 1, 99 };

    std::shared_ptr<StubMessenger<V>> messenger;
    std::shared_ptr<MajorityQuorum>   quorum;
    std::shared_ptr<Learner<V>>       learner;
    std::vector<V>                    consensus_calls;

    void SetUp() override {
        messenger = std::make_shared<StubMessenger<V>>();
        quorum    = std::make_shared<MajorityQuorum>();
        learner   = Learner<V>::create(
            LEARNER_ID, CLUSTER_SIZE, messenger, quorum,
            [this](const V& v){ consensus_calls.push_back(v); });
    }

    void deliver(Message<V> msg) { learner->receive(std::move(msg)); }
};

TEST_F(LearnerFiveNodeTest, TwoVotesNotEnoughForQuorum) {
    deliver(Message<V>{ make_accepted<V>(1, B1, "v") });
    deliver(Message<V>{ make_accepted<V>(2, B1, "v") });

    EXPECT_FALSE(learner->decided());
}

TEST_F(LearnerFiveNodeTest, ThreeVotesReachQuorum) {
    deliver(Message<V>{ make_accepted<V>(1, B1, "v") });
    deliver(Message<V>{ make_accepted<V>(2, B1, "v") });
    deliver(Message<V>{ make_accepted<V>(3, B1, "v") });

    EXPECT_TRUE(learner->decided());
    ASSERT_EQ(consensus_calls.size(), 1u);
    EXPECT_EQ(consensus_calls[0], "v");
}

TEST_F(LearnerFiveNodeTest, TwoSilentAcceptorsStillAllowsConsensus) {
    // Acceptors 4 and 5 never respond — 3 of 5 is still quorum
    deliver(Message<V>{ make_accepted<V>(1, B1, "v") });
    deliver(Message<V>{ make_accepted<V>(2, B1, "v") });
    deliver(Message<V>{ make_accepted<V>(3, B1, "v") });

    EXPECT_TRUE(learner->decided());
}

TEST_F(LearnerFiveNodeTest, FourDuplicatesFromOneAcceptorDoNotReachQuorum) {
    // Only node 1 sends — even 4 times — quorum of 3 distinct nodes not met
    for (int i = 0; i < 4; ++i)
        deliver(Message<V>{ make_accepted<V>(1, B1, "v") });

    EXPECT_FALSE(learner->decided());
}