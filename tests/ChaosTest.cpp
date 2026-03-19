#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <vector>

#include "paxos/Acceptor.hpp"
#include "paxos/ChaosMessenger.hpp"
#include "paxos/Interfaces.hpp"
#include "paxos/Learner.hpp"
#include "paxos/Message.hpp"
#include "paxos/Proposer.hpp"
#include "paxos/Quorum.hpp"
#include "paxos/State.hpp"
#include "paxos/Storage.hpp"
#include "paxos/Types.hpp"

// ─── Chaos cluster builder ────────────────────────────────────────────────────
// Same layout as the integration Cluster, but uses ChaosMessenger
// so every test can independently configure drop rate, delay, and seed.

template <typename V>
struct ChaosCluster {
    using Config = typename ChaosMessenger<V>::Config;

    size_t cluster_size;

    std::shared_ptr<ChaosMessenger<V>>               messenger;
    std::shared_ptr<MajorityQuorum>                  quorum;
    std::vector<std::shared_ptr<Acceptor<V>>>        acceptors;
    std::vector<std::shared_ptr<InMemoryStorage<V>>> storages;
    std::vector<std::shared_ptr<Learner<V>>>         learners;
    std::vector<std::shared_ptr<Proposer<V>>>        proposers;

    std::vector<std::vector<V>> learner_decisions;

    ChaosCluster(size_t n, Config cfg, size_t n_proposers = 1)
        : cluster_size(n)
        , messenger(std::make_shared<ChaosMessenger<V>>(cfg))
        , quorum(std::make_shared<MajorityQuorum>())
        , learner_decisions(n)
    {
        for (size_t i = 0; i < n; ++i) {
            auto s = std::make_shared<InMemoryStorage<V>>();
            storages.push_back(s);
            acceptors.push_back(
                Acceptor<V>::create(
                    static_cast<NodeId>(i + 1), messenger, s));
        }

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

        for (size_t i = 0; i < n_proposers; ++i) {
            proposers.push_back(
                Proposer<V>::create(
                    static_cast<NodeId>(201 + i),
                    n, messenger, quorum));
        }
    }

    bool run(size_t max_ticks = 500) {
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

    bool all_agree() const {
        std::optional<V> chosen;
        for (auto& decisions : learner_decisions) {
            if (decisions.empty()) continue;
            if (!chosen) { chosen = decisions[0]; continue; }
            if (decisions[0] != *chosen) return false;
        }
        return true;
    }

    V chosen_value() const {
        for (auto& decisions : learner_decisions)
            if (!decisions.empty()) return decisions[0];
        throw std::runtime_error("no learner has decided");
    }

    bool callbacks_fired_at_most_once() const {
        for (auto& decisions : learner_decisions)
            if (decisions.size() > 1) return false;
        return true;
    }

    // Replace one Acceptor with a fresh instance sharing the same storage.
    // Simulates a crash-and-restart: the new Acceptor recovers durable
    // state from storage but loses any in-memory only state.
    void restart_acceptor(size_t index) {
        NodeId id = static_cast<NodeId>(index + 1);

        // Step 1: remove old acceptor from the registry
        messenger->unregister_handler(id);

        // Step 2: destruct old acceptor NOW — its ~Acceptor() calls
        // unregister_handler(id) which tries to erase an id that's
        // already gone from the map. No-op. Safe.
        acceptors[index] = nullptr;

        // Step 3: create and register fresh acceptor — no old destructor
        // can fire after this point to clobber the registration
        acceptors[index] = Acceptor<V>::create(id, messenger, storages[index]);
    }
};

// ─── Config factory helpers ───────────────────────────────────────────────────

template <typename V>
typename ChaosMessenger<V>::Config drops_only(double rate, uint64_t seed = 42) {
    typename ChaosMessenger<V>::Config cfg;
    cfg.drop_rate    = rate;
    cfg.min_delay_ms = 0;
    cfg.max_delay_ms = 0;
    cfg.rng_seed     = seed;
    return cfg;
}

template <typename V>
typename ChaosMessenger<V>::Config drops_and_delays(
        double rate, uint32_t min_ms, uint32_t max_ms, uint64_t seed = 42) {
    typename ChaosMessenger<V>::Config cfg;
    cfg.drop_rate    = rate;
    cfg.min_delay_ms = min_ms;
    cfg.max_delay_ms = max_ms;
    cfg.rng_seed     = seed;
    return cfg;
}

// ════════════════════════════════════════════════════════════════════════════
//  Drops + delays combined
// ════════════════════════════════════════════════════════════════════════════

class ChaosDropsAndDelays : public ::testing::Test {
protected:
    using V = std::string;
};

TEST_F(ChaosDropsAndDelays, LowDropRateEventuallyReachesConsensus_3Node) {
    // 20% drop, 0–5ms delay. Retry loop should recover.
    ChaosCluster<V> c(3, drops_and_delays<V>(0.20, 0, 5, 1));
    c.proposers[0]->propose("hello");

    ASSERT_TRUE(c.run(500));
    EXPECT_TRUE(c.all_agree());
    EXPECT_EQ(c.chosen_value(), "hello");
}

TEST_F(ChaosDropsAndDelays, ModerateDropRateEventuallyReachesConsensus_3Node) {
    // 40% drop — below the safety threshold of 50%; consensus must be reached.
    ChaosCluster<V> c(3, drops_and_delays<V>(0.40, 0, 10, 2));
    c.proposers[0]->propose("v");

    ASSERT_TRUE(c.run(1000));
    EXPECT_EQ(c.chosen_value(), "v");
}

TEST_F(ChaosDropsAndDelays, LowDropRateEventuallyReachesConsensus_5Node) {
    ChaosCluster<V> c(5, drops_and_delays<V>(0.20, 0, 5, 3));
    c.proposers[0]->propose("five");

    ASSERT_TRUE(c.run(500));
    EXPECT_TRUE(c.all_agree());
}

TEST_F(ChaosDropsAndDelays, LowDropRateEventuallyReachesConsensus_9Node) {
    ChaosCluster<V> c(9, drops_and_delays<V>(0.15, 0, 5, 4));
    c.proposers[0]->propose("nine");

    ASSERT_TRUE(c.run(500));
    EXPECT_TRUE(c.all_agree());
}

TEST_F(ChaosDropsAndDelays, SafetyNeverViolatedUnderChaos) {
    // Run many ticks past consensus — verify callback never fires twice
    ChaosCluster<V> c(3, drops_and_delays<V>(0.25, 0, 5, 5));
    c.proposers[0]->propose("safety");

    c.run(1000);  // deliberately over-run

    EXPECT_TRUE(c.callbacks_fired_at_most_once());
    if (c.all_decided()) {
        EXPECT_TRUE(c.all_agree());
    }
}

TEST_F(ChaosDropsAndDelays, DifferentSeedsDifferentDropPatternsSameResult) {
    // Two clusters with different seeds must both converge to "v"
    ChaosCluster<V> c1(3, drops_and_delays<V>(0.20, 0, 5, 100));
    ChaosCluster<V> c2(3, drops_and_delays<V>(0.20, 0, 5, 999));

    c1.proposers[0]->propose("v");
    c2.proposers[0]->propose("v");

    ASSERT_TRUE(c1.run(500));
    ASSERT_TRUE(c2.run(500));

    EXPECT_EQ(c1.chosen_value(), "v");
    EXPECT_EQ(c2.chosen_value(), "v");
}

TEST_F(ChaosDropsAndDelays, ReproducibleWithSameSeed) {
    // Same seed must produce identical tick-to-consensus count
    auto cfg = drops_and_delays<V>(0.30, 0, 5, 77);

    size_t ticks_1 = 0, ticks_2 = 0;

    {
        ChaosCluster<V> c(3, cfg);
        c.proposers[0]->propose("v");
        while (!c.all_decided() && ticks_1 < 500)
            { c.proposers[0]->tick(); ++ticks_1; }
    }
    {
        ChaosCluster<V> c(3, cfg);
        c.proposers[0]->propose("v");
        while (!c.all_decided() && ticks_2 < 500)
            { c.proposers[0]->tick(); ++ticks_2; }
    }

    EXPECT_EQ(ticks_1, ticks_2);
}

// ════════════════════════════════════════════════════════════════════════════
//  Two concurrent proposers under chaos
// ════════════════════════════════════════════════════════════════════════════

class ChaosTwoProposers : public ::testing::Test {
protected:
    using V = std::string;
};

TEST_F(ChaosTwoProposers, ExactlyOneValueChosen_3Node) {
    // Two proposers propose different values simultaneously.
    // Safety: all Learners must agree on one value.
    // Liveness: consensus must eventually be reached.
    ChaosCluster<V> c(3, drops_only<V>(0.10, 10), 2);

    c.proposers[0]->propose("value-A");
    c.proposers[1]->propose("value-B");

    ASSERT_TRUE(c.run(500));
    EXPECT_TRUE(c.all_agree());

    // The chosen value must be one of the two proposed
    V chosen = c.chosen_value();
    EXPECT_TRUE(chosen == "value-A" || chosen == "value-B");
}

TEST_F(ChaosTwoProposers, ExactlyOneValueChosen_5Node) {
    ChaosCluster<V> c(5, drops_only<V>(0.15, 20), 2);

    c.proposers[0]->propose("value-A");
    c.proposers[1]->propose("value-B");

    ASSERT_TRUE(c.run(500));
    EXPECT_TRUE(c.all_agree());

    V chosen = c.chosen_value();
    EXPECT_TRUE(chosen == "value-A" || chosen == "value-B");
}

TEST_F(ChaosTwoProposers, ExactlyOneValueChosen_9Node) {
    ChaosCluster<V> c(9, drops_only<V>(0.10, 30), 2);

    c.proposers[0]->propose("value-A");
    c.proposers[1]->propose("value-B");

    ASSERT_TRUE(c.run(500));
    EXPECT_TRUE(c.all_agree());

    V chosen = c.chosen_value();
    EXPECT_TRUE(chosen == "value-A" || chosen == "value-B");
}

TEST_F(ChaosTwoProposers, CallbackFiresExactlyOncePerLearnerUnderContention) {
    ChaosCluster<V> c(3, drops_only<V>(0.15, 40), 2);

    c.proposers[0]->propose("A");
    c.proposers[1]->propose("B");

    c.run(1000);  // extra ticks to flush all in-flight messages

    EXPECT_TRUE(c.callbacks_fired_at_most_once());
}

TEST_F(ChaosTwoProposers, DuelingProposersWithHighDropRate) {
    // High drop rate forces many retries and ballot escalations.
    // Still must converge to a single value.
    ChaosCluster<V> c(5, drops_and_delays<V>(0.35, 0, 5, 50), 2);

    c.proposers[0]->propose("X");
    c.proposers[1]->propose("Y");

    ASSERT_TRUE(c.run(2000));
    EXPECT_TRUE(c.all_agree());

    V chosen = c.chosen_value();
    EXPECT_TRUE(chosen == "X" || chosen == "Y");
}

TEST_F(ChaosTwoProposers, NoPriorValueViolationUnderContention) {
    // Pre-populate acceptor 1 with a prior accepted value.
    // Under concurrent proposals, the prior value must still win.
    ChaosCluster<V> c(3, drops_only<V>(0.10, 60), 2);

    BallotNumber prior_ballot{ 1, 201 };
    AcceptorState<std::string> prior_state{
        .promised = prior_ballot,
        .accepted = AcceptedValue<std::string>{ prior_ballot, "prior" }
    };
    c.storages[0]->save(prior_state);
    c.storages[1]->save(prior_state);
    c.restart_acceptor(0);
    c.restart_acceptor(1);

    c.proposers[0]->propose("new-A");
    c.proposers[1]->propose("new-B");

    ASSERT_TRUE(c.run(500));
    EXPECT_TRUE(c.all_agree());
    // The prior accepted value must propagate and win
    EXPECT_EQ(c.chosen_value(), "prior");
}

// ════════════════════════════════════════════════════════════════════════════
//  Acceptor crash recovery under chaos
// ════════════════════════════════════════════════════════════════════════════

class ChaosCrashRecovery : public ::testing::Test {
protected:
    using V = std::string;
};

TEST_F(ChaosCrashRecovery, AcceptorCrashBeforePhase2StillReachesConsensus) {
    // Crash acceptor 1 (index 0) after Phase 1 has completed but before
    // Phase 2. The restart_acceptor() call simulates the crash: the new
    // Acceptor recovers promised_ from storage but loses any in-memory state.
    ChaosCluster<V> c(3, drops_only<V>(0.05, 70));

    c.proposers[0]->propose("v");

    // Let Phase 1 proceed (a few ticks) then crash acceptor 1
    for (int i = 0; i < 5; ++i) c.proposers[0]->tick();
    c.restart_acceptor(0);

    // Continue — consensus must still be reachable with 2 of 3
    ASSERT_TRUE(c.run(500));
    EXPECT_EQ(c.chosen_value(), "v");
}

TEST_F(ChaosCrashRecovery, AcceptorCrashAfterAcceptingStillReachesConsensus) {
    // Crash acceptor 1 after it has accepted a value (persisted to storage).
    // On restart it recovers accepted_ and its next Promise will carry
    // the prior value, steering any new Proposer to adopt the same value.
    ChaosCluster<V> c(3, drops_only<V>(0.05, 80));

    // Pre-populate storage as if acceptor 1 already accepted a value
    BallotNumber b{ 1, 201 };
    AcceptorState<V> prior{ .promised = b,
                        .accepted = AcceptedValue<V>{ b, "accepted-before-crash" } };
    // Pre-populate MAJORITY — 2 of 3
    c.storages[0]->save(prior);
    c.storages[1]->save(prior);
    c.restart_acceptor(0);
    c.restart_acceptor(1);   // ← add this line

    c.proposers[0]->propose("new-value");

    ASSERT_TRUE(c.run(500));
    EXPECT_TRUE(c.all_agree());
    // Prior accepted value must be propagated — not the new proposal
    EXPECT_EQ(c.chosen_value(), "accepted-before-crash");
}

TEST_F(ChaosCrashRecovery, TwoAcceptorsCrashAndRecoverIn5NodeCluster) {
    // In a 5-node cluster, 2 crashes still leave 3 live — quorum intact.
    ChaosCluster<V> c(5, drops_only<V>(0.10, 90));

    c.proposers[0]->propose("five-node-recovery");

    // Crash acceptors 1 and 2 mid-run
    for (int i = 0; i < 3; ++i) c.proposers[0]->tick();
    c.restart_acceptor(0);
    c.restart_acceptor(1);

    ASSERT_TRUE(c.run(500));
    EXPECT_TRUE(c.all_agree());
    EXPECT_EQ(c.chosen_value(), "five-node-recovery");
}

TEST_F(ChaosCrashRecovery, CrashAndRestartDoesNotChangeChosenValue) {
    // After consensus is reached, crash all acceptors and restart them.
    // Simulates the cluster going down after decision — no new value
    // should be chosen on restart.
    ChaosCluster<V> c(3, drops_only<V>(0.05, 95));
    c.proposers[0]->propose("decided");

    ASSERT_TRUE(c.run(200));
    ASSERT_EQ(c.chosen_value(), "decided");

    // Crash and restart all acceptors — they recover from storage
    for (size_t i = 0; i < 3; ++i) c.restart_acceptor(i);

    // A new proposer proposes a different value.
    // The recovered Acceptors carry prior accepted_ = "decided",
    // so any new Proposer that reaches Phase 2 must adopt "decided".
    auto new_proposer = Proposer<V>::create(202, 3, c.messenger, c.quorum);
    new_proposer->propose("after-restart");

    for (int i = 0; i < 100; ++i) new_proposer->tick();

    // All learners that have decided must still agree on "decided"
    EXPECT_TRUE(c.all_agree());
    EXPECT_EQ(c.chosen_value(), "decided");
}

TEST_F(ChaosCrashRecovery, CrashDuringChaosWithDropsAndDelays_5Node) {
    // Full chaos: drops, delays, and a crash mid-run on a 5-node cluster.
    ChaosCluster<V> c(5, drops_and_delays<V>(0.20, 0, 5, 123));
    c.proposers[0]->propose("chaos-recovery");

    for (int i = 0; i < 10; ++i) c.proposers[0]->tick();
    c.restart_acceptor(2);  // crash acceptor 3 mid-run

    ASSERT_TRUE(c.run(1000));
    EXPECT_TRUE(c.all_agree());
    EXPECT_EQ(c.chosen_value(), "chaos-recovery");
}

TEST_F(ChaosCrashRecovery, SafetyPreservedThroughRepeatedCrashes_9Node) {
    // 9-node cluster, repeated crashes on different acceptors.
    // Safety (single value, at most one callback) must hold throughout.
    ChaosCluster<V> c(9, drops_and_delays<V>(0.10, 0, 3, 456));
    c.proposers[0]->propose("nine-crash");

    // Crash three different acceptors at different points in the run
    for (int i = 0; i < 5;  ++i) c.proposers[0]->tick();
    c.restart_acceptor(0);

    for (int i = 0; i < 10; ++i) c.proposers[0]->tick();
    c.restart_acceptor(3);

    for (int i = 0; i < 10; ++i) c.proposers[0]->tick();
    c.restart_acceptor(6);

    ASSERT_TRUE(c.run(1000));
    EXPECT_TRUE(c.all_agree());
    EXPECT_TRUE(c.callbacks_fired_at_most_once());
    EXPECT_EQ(c.chosen_value(), "nine-crash");
}