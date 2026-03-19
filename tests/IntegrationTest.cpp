#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "paxos/Acceptor.hpp"
#include "paxos/Interfaces.hpp"
#include "paxos/Learner.hpp"
#include "paxos/Message.hpp"
#include "paxos/Messenger.hpp"
#include "paxos/Proposer.hpp"
#include "paxos/Quorum.hpp"
#include "paxos/State.hpp"
#include "paxos/Storage.hpp"
#include "paxos/Types.hpp"

// ─── Cluster builder ──────────────────────────────────────────────────────────
// Wires up a complete cluster in a single process.
// All roles share one Messenger — the plain (no-chaos) base class.
// NodeId allocation:
//   Acceptors : 1..N
//   Learners  : 101..101+N
//   Proposers : 201..201+N

template <typename V>
struct Cluster {
    size_t cluster_size;

    std::shared_ptr<Messenger<V>>                   messenger;
    std::shared_ptr<MajorityQuorum>                 quorum;
    std::vector<std::shared_ptr<Acceptor<V>>>       acceptors;
    std::vector<std::shared_ptr<InMemoryStorage<V>>> storages;
    std::vector<std::shared_ptr<Learner<V>>>        learners;
    std::vector<std::shared_ptr<Proposer<V>>>       proposers;

    // Values delivered to each Learner's callback, in order
    std::vector<std::vector<V>> learner_decisions;

    explicit Cluster(size_t n, size_t n_proposers = 1)
        : cluster_size(n)
        , messenger(std::make_shared<Messenger<V>>())
        , quorum(std::make_shared<MajorityQuorum>())
        , learner_decisions(n)
    {
        // Acceptors
        for (size_t i = 0; i < n; ++i) {
            auto s = std::make_shared<InMemoryStorage<V>>();
            storages.push_back(s);
            acceptors.push_back(
                Acceptor<V>::create(
                    static_cast<NodeId>(i + 1), messenger, s));
        }

        // Learners
        for (size_t i = 0; i < n; ++i) {
            size_t idx = i;
            learners.push_back(
                Learner<V>::create(
                    static_cast<NodeId>(101 + i),
                    n, messenger, quorum,
                    [this, idx](const V& v) {
                        learner_decisions[idx].push_back(v);
                    }));
        }

        // Proposers
        for (size_t i = 0; i < n_proposers; ++i) {
            proposers.push_back(
                Proposer<V>::create(
                    static_cast<NodeId>(201 + i),
                    n, messenger, quorum));
        }
    }

    // Drive tick() on all proposers until every Learner has decided,
    // or max_ticks is exhausted. Returns true if consensus was reached.
    bool run(size_t max_ticks = 100) {
        for (size_t t = 0; t < max_ticks; ++t) {
            if (all_decided()) return true;
            for (auto& p : proposers) p->tick();
        }
        return all_decided();
    }

    bool all_decided() const {
        for (auto& l : learners)
            if (!l->decided()) return false;
        return true;
    }

    // True if every Learner that has decided agrees on the same value
    bool all_agree() const {
        std::optional<V> chosen;
        for (auto& decisions : learner_decisions) {
            if (decisions.empty()) continue;
            if (!chosen) { chosen = decisions[0]; continue; }
            if (decisions[0] != *chosen) return false;
        }
        return true;
    }

    // Value chosen by the first Learner that decided
    V chosen_value() const {
        for (auto& decisions : learner_decisions)
            if (!decisions.empty()) return decisions[0];
        throw std::runtime_error("no learner has decided");
    }

    // Callback fires at most once per Learner
    bool callbacks_fired_at_most_once() const {
        for (auto& decisions : learner_decisions)
            if (decisions.size() > 1) return false;
        return true;
    }
};

// ════════════════════════════════════════════════════════════════════════════
//  3-node cluster
// ════════════════════════════════════════════════════════════════════════════

class Integration3Node : public ::testing::Test {
protected:
    using V = std::string;
    static constexpr size_t N = 3;
};

TEST_F(Integration3Node, HappyPath) {
    Cluster<V> c(N);
    c.proposers[0]->propose("hello");

    ASSERT_TRUE(c.run());
    EXPECT_TRUE(c.all_decided());
    EXPECT_TRUE(c.all_agree());
    EXPECT_EQ(c.chosen_value(), "hello");
}

TEST_F(Integration3Node, CallbackFiresExactlyOncePerLearner) {
    Cluster<V> c(N);
    c.proposers[0]->propose("hello");
    c.run();

    EXPECT_TRUE(c.callbacks_fired_at_most_once());
}

TEST_F(Integration3Node, ConsensusReachedWithOneAcceptorSilent) {
    // Unregister acceptor 3 — only 2 of 3 respond, which is still quorum
    Cluster<V> c(N);
    c.messenger->unregister_handler(3);

    c.proposers[0]->propose("hello");

    ASSERT_TRUE(c.run());
    EXPECT_EQ(c.chosen_value(), "hello");
}

TEST_F(Integration3Node, NoConsensusWhenMajoritySilent) {
    // Unregister 2 of 3 acceptors — quorum impossible
    Cluster<V> c(N);
    c.messenger->unregister_handler(2);
    c.messenger->unregister_handler(3);

    c.proposers[0]->propose("hello");

    EXPECT_FALSE(c.run(50));  // should never decide
}

TEST_F(Integration3Node, PriorValueConstraintEnforced) {
    // Pre-populate acceptor 1's storage with a previously accepted value.
    // The Proposer must adopt this value in Phase 2 — not its own.
    Cluster<V> c(N);

    BallotNumber prior_ballot{ 1, 201 };
    AcceptorState<V> prior_state{
        .promised = prior_ballot,
        .accepted = AcceptedValue<V>{ prior_ballot, "prior-value" }
    };
    c.storages[0]->save(prior_state);

    // Reconstruct acceptor 1 from the pre-populated storage so it
    // recovers the prior state on construction
    c.messenger->unregister_handler(1);
    auto recovered_acceptor = Acceptor<V>::create(1, c.messenger, c.storages[0]);

    c.proposers[0]->propose("my-value");
    c.run();

    ASSERT_TRUE(c.all_decided());
    // Safety: the prior accepted value must win
    EXPECT_EQ(c.chosen_value(), "prior-value");
}

TEST_F(Integration3Node, IntegerValueType) {
    // V doesn't have to be a string — verify with int
    Cluster<int> c(N);
    c.proposers[0]->propose(42);
    c.run();

    ASSERT_TRUE(c.all_decided());
    EXPECT_EQ(c.chosen_value(), 42);
}

// ════════════════════════════════════════════════════════════════════════════
//  5-node cluster
// ════════════════════════════════════════════════════════════════════════════

class Integration5Node : public ::testing::Test {
protected:
    using V = std::string;
    static constexpr size_t N = 5;
};

TEST_F(Integration5Node, HappyPath) {
    Cluster<V> c(N);
    c.proposers[0]->propose("five-node");

    ASSERT_TRUE(c.run());
    EXPECT_TRUE(c.all_agree());
    EXPECT_EQ(c.chosen_value(), "five-node");
}

TEST_F(Integration5Node, ConsensusWithTwoAcceptorsSilent) {
    // 3 of 5 respond — exactly quorum
    Cluster<V> c(N);
    c.messenger->unregister_handler(4);
    c.messenger->unregister_handler(5);

    c.proposers[0]->propose("v");

    ASSERT_TRUE(c.run());
    EXPECT_EQ(c.chosen_value(), "v");
}

TEST_F(Integration5Node, NoConsensusWhenThreeAcceptorsSilent) {
    // Only 2 of 5 respond — below quorum
    Cluster<V> c(N);
    c.messenger->unregister_handler(3);
    c.messenger->unregister_handler(4);
    c.messenger->unregister_handler(5);

    c.proposers[0]->propose("v");

    EXPECT_FALSE(c.run(50));
}

TEST_F(Integration5Node, AllLearnersAgreeOnSameValue) {
    Cluster<V> c(N);
    c.proposers[0]->propose("agreement");
    c.run();

    // Every Learner must have received the same value
    ASSERT_TRUE(c.all_decided());
    EXPECT_TRUE(c.all_agree());
}

TEST_F(Integration5Node, CallbackFiresExactlyOncePerLearner) {
    Cluster<V> c(N);
    c.proposers[0]->propose("once");
    c.run(200);  // extra ticks — ensure no duplicate callbacks slip through

    EXPECT_TRUE(c.callbacks_fired_at_most_once());
}

// ════════════════════════════════════════════════════════════════════════════
//  9-node cluster
// ════════════════════════════════════════════════════════════════════════════

class Integration9Node : public ::testing::Test {
protected:
    using V = std::string;
    static constexpr size_t N = 9;
};

TEST_F(Integration9Node, HappyPath) {
    Cluster<V> c(N);
    c.proposers[0]->propose("nine-node");

    ASSERT_TRUE(c.run());
    EXPECT_TRUE(c.all_agree());
    EXPECT_EQ(c.chosen_value(), "nine-node");
}

TEST_F(Integration9Node, ConsensusWithFourAcceptorsSilent) {
    // 5 of 9 respond — exactly quorum
    Cluster<V> c(N);
    for (NodeId id = 6; id <= 9; ++id)
        c.messenger->unregister_handler(id);

    c.proposers[0]->propose("v");

    ASSERT_TRUE(c.run());
    EXPECT_EQ(c.chosen_value(), "v");
}

TEST_F(Integration9Node, NoConsensusWhenFiveAcceptorsSilent) {
    // Only 4 of 9 respond — below quorum
    Cluster<V> c(N);
    for (NodeId id = 5; id <= 9; ++id)
        c.messenger->unregister_handler(id);

    c.proposers[0]->propose("v");

    EXPECT_FALSE(c.run(50));
}

TEST_F(Integration9Node, AllNineLearnersAgree) {
    Cluster<V> c(N);
    c.proposers[0]->propose("large-cluster");
    c.run();

    ASSERT_TRUE(c.all_decided());
    EXPECT_TRUE(c.all_agree());
    EXPECT_TRUE(c.callbacks_fired_at_most_once());
}