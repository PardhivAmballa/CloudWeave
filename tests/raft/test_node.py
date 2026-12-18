"""Unit tests for Raft election, voting, and failover behavior."""
import asyncio

from raft.node import RaftNode
from raft.protocol import AppendEntriesRequest, RequestVoteRequest


class FakeNetwork:
    def __init__(self) -> None:
        self.nodes: dict[str, RaftNode] = {}
        self.unavailable: set[str] = set()

    async def send_request_vote(self, peer_id, request):
        if peer_id in self.unavailable:
            return None
        return await self.nodes[peer_id].request_vote(request)

    async def send_append_entries(self, peer_id, request):
        if peer_id in self.unavailable:
            return None
        return await self.nodes[peer_id].append_entries(request)

    async def close(self) -> None:
        return None


def build_cluster() -> tuple[FakeNetwork, dict[str, RaftNode]]:
    peers = {node_id: f"http://{node_id}" for node_id in ("raft1", "raft2", "raft3")}
    network = FakeNetwork()
    nodes = {
        node_id: RaftNode(
            node_id=node_id,
            peers=peers,
            transport=network,
            heartbeat_interval=0.1,
            election_timeout_min=0.5,
            election_timeout_max=1.0,
        )
        for node_id in peers
    }
    network.nodes = nodes
    return network, nodes


def test_candidate_becomes_leader_after_majority_and_sends_heartbeat():
    _, nodes = build_cluster()

    async def scenario() -> None:
        await nodes["raft1"].start_election()
        assert (await nodes["raft1"].status())["role"] == "leader"
        assert (await nodes["raft2"].status())["leader_id"] == "raft1"
        assert (await nodes["raft3"].status())["leader_id"] == "raft1"

    asyncio.run(scenario())


def test_cluster_elects_new_leader_after_leader_failure():
    network, nodes = build_cluster()

    async def scenario() -> None:
        await nodes["raft1"].start_election()
        network.unavailable.add("raft1")
        await nodes["raft2"].start_election()
        status = await nodes["raft2"].status()
        assert status["role"] == "leader"
        assert status["term"] == 2
        assert (await nodes["raft3"].status())["leader_id"] == "raft2"

    asyncio.run(scenario())


def test_peer_grants_only_one_vote_per_term():
    _, nodes = build_cluster()
    peer = nodes["raft3"]

    async def scenario() -> None:
        first = await peer.request_vote(RequestVoteRequest(term=1, candidate_id="raft1"))
        second = await peer.request_vote(RequestVoteRequest(term=1, candidate_id="raft2"))
        assert first.vote_granted is True
        assert second.vote_granted is False

    asyncio.run(scenario())


def test_leader_rejects_another_leader_in_the_same_term():
    _, nodes = build_cluster()
    leader = nodes["raft1"]

    async def scenario() -> None:
        await leader.start_election()
        response = await leader.append_entries(
            AppendEntriesRequest(term=1, leader_id="raft2")
        )
        assert response.success is False
        assert (await leader.status())["role"] == "leader"

    asyncio.run(scenario())
