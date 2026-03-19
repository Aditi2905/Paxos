#pragma once

#include <compare>
#include <cstdint>
#include <functional>

using NodeId = std::uint32_t;

constexpr NodeId NULL_NODE_ID = 0;

struct BallotNumber
{
    std::uint64_t round = 0;
    NodeId node_id = NULL_NODE_ID;

    bool operator==(const BallotNumber &other) const
    {
        return round == other.round && node_id == other.node_id;
    }

    bool operator<(const BallotNumber &other) const
    {
        if (round != other.round)
        {
            return round < other.round;
        }
        return node_id < other.node_id;
    }

    bool operator!=(const BallotNumber &other) const
    {
        return !(*this == other);
    }

    bool operator>(const BallotNumber &other) const
    {
        return other < *this;
    }

    bool operator<=(const BallotNumber &other) const
    {
        return !(*this > other);
    }

    bool operator>=(const BallotNumber &other) const
    {
        return !(*this < other);
    }

    BallotNumber next(NodeId self) const
    {
        return {round + 1, self};
    }

    bool is_null() const
    {
        return node_id == NULL_NODE_ID;
    }
};

struct BallotHash {
    std::size_t operator()(const BallotNumber& b) const noexcept {
        return std::hash<std::uint64_t>{}(b.round) ^
               (std::hash<std::uint32_t>{}(b.node_id) << 32);
    }
};
