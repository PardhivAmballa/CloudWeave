"""Unit tests for Raft election, voting, and failover behavior."""
import asyncio

from raft.node import RaftNode
from raft.protocol import AppendEntriesRequest, ProposeRequest, RaftLogEntry, RequestVoteRequest
from raft.storage import InMemoryRaftStorage, PersistentState


class FakeNetwork:
    def __init__(self) -> None:
        self.nodes: dict[str, RaftNode] = {}
        self.unavailable: set[str] = set()
        self.append_requests: list[tuple[str, AppendEntriesRequest]] = []

    async def send_request_vote(self, peer_id: str, request: RequestVoteRequest):
        if peer_id in self.unavailable:
            return None
        return await self.nodes[peer_id].request_vote(request)

    async def send_append_entries(self, peer_id: str, request: AppendEntriesRequest):
        self.append_requests.append((peer_id, request))
        if peer_id in self.unavailable:
            return None
        return await self.nodes[peer_id].append_entries(request)

    async def close(self) -> None:
        return None


def build_cluster(
    node_ids: tuple[str, ...] = ("raft1", "raft2", "raft3"),
    stores: dict[str, InMemoryRaftStorage] | None = None,
) -> tuple[FakeNetwork, dict[str, RaftNode]]:
    peers = {node_id: f"http://{node_id}" for node_id in node_ids}
    network = FakeNetwork()
    nodes = {
        node_id: RaftNode(
            node_id=node_id,
            peers=peers,
            transport=network,
            storage=(stores or {}).get(node_id, InMemoryRaftStorage()),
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


def test_split_vote_retries_in_a_higher_term():
    network, nodes = build_cluster(("raft1", "raft2", "raft3", "raft4", "raft5"))
    network.unavailable.update(nodes)

    async def scenario() -> None:
        for node in nodes.values():
            await node.start_election()
        statuses = [await node.status() for node in nodes.values()]
        assert all(status["role"] == "candidate" for status in statuses)

        network.unavailable.clear()
        await nodes["raft1"].start_election()
        status = await nodes["raft1"].status()
        assert status["role"] == "leader"
        assert status["term"] == 2

    asyncio.run(scenario())


def test_vote_rejects_candidate_with_stale_log():
    peers = {node_id: f"http://{node_id}" for node_id in ("raft1", "raft2", "raft3")}
    storage = InMemoryRaftStorage()
    storage.save(
        PersistentState(
            current_term=2,
            log=[RaftLogEntry(index=1, term=2, command_id="kept", kind="metadata.patch")],
        )
    )
    network = FakeNetwork()
    node = RaftNode("raft3", peers, network, storage=storage)

    async def scenario() -> None:
        response = await node.request_vote(
            RequestVoteRequest(term=3, candidate_id="raft1", last_log_index=0, last_log_term=0)
        )
        status = await node.status()
        assert response.vote_granted is False
        assert response.term == 3
        assert status["voted_for"] is None

    asyncio.run(scenario())


def test_leader_backtracks_and_repairs_conflicting_suffix():
    peers = {node_id: f"http://{node_id}" for node_id in ("raft1", "raft2", "raft3")}
    leader_storage = InMemoryRaftStorage()
    leader_storage.save(
        PersistentState(
            current_term=2,
            log=[
                RaftLogEntry(index=1, term=1, command_id="old", kind="worker.register"),
                RaftLogEntry(index=2, term=2, command_id="new", kind="metadata.patch"),
            ],
        )
    )
    follower_storage = InMemoryRaftStorage()
    follower_storage.save(
        PersistentState(
            current_term=2,
            log=[
                RaftLogEntry(index=1, term=1, command_id="old", kind="worker.register"),
                RaftLogEntry(index=2, term=1, command_id="conflict", kind="worker.register"),
            ],
        )
    )
    network = FakeNetwork()
    nodes = {
        "raft1": RaftNode("raft1", peers, network, storage=leader_storage),
        "raft2": RaftNode("raft2", peers, network, storage=follower_storage),
        "raft3": RaftNode("raft3", peers, network, storage=InMemoryRaftStorage()),
    }
    network.nodes = nodes

    async def scenario() -> None:
        await nodes["raft1"].start_election()
        follower_status = await nodes["raft2"].status()
        assert follower_status["last_log_index"] == 2
        assert follower_storage.load().log[1].command_id == "new"
        attempts = [
            request
            for peer_id, request in network.append_requests
            if peer_id == "raft2"
        ]
        assert any(request.prev_log_index == 2 for request in attempts)
        assert any(request.prev_log_index == 1 for request in attempts)

    asyncio.run(scenario())


def test_persistent_store_restores_term_vote_and_log(tmp_path):
    from raft.storage import FileRaftStorage

    store = FileRaftStorage(tmp_path / "raft.json")
    _, nodes = build_cluster(stores={"raft3": InMemoryRaftStorage()})
    peers = {node_id: f"http://{node_id}" for node_id in ("raft1", "raft2", "raft3")}
    original = RaftNode("raft3", peers, nodes["raft3"].transport, storage=store)

    async def scenario() -> None:
        await original.request_vote(RequestVoteRequest(term=1, candidate_id="raft1"))
        vote_restart = RaftNode("raft3", peers, nodes["raft3"].transport, storage=store)
        voted = await vote_restart.status()
        assert voted["term"] == 1
        assert voted["voted_for"] == "raft1"
        await original.append_entries(
            AppendEntriesRequest(
                term=2,
                leader_id="raft2",
                entries=[
                    RaftLogEntry(index=1, term=2, command_id="entry-1", kind="worker.register")
                ],
            )
        )

    asyncio.run(scenario())
    restarted = RaftNode("raft3", peers, nodes["raft3"].transport, storage=store)
    persisted = asyncio.run(restarted.status())
    assert persisted["term"] == 2
    assert persisted["voted_for"] is None
    assert persisted["last_log_index"] == 1


def test_leader_commits_old_entries_only_after_current_term_entry_commits():
    peers = {node_id: f"http://{node_id}" for node_id in ("raft1", "raft2", "raft3")}
    leader_storage = InMemoryRaftStorage()
    leader_storage.save(
        PersistentState(
            current_term=2,
            log=[
                RaftLogEntry(
                    index=1,
                    term=1,
                    command_id="old-entry",
                    kind="worker.register",
                )
            ],
        )
    )
    network = FakeNetwork()
    nodes = {
        "raft1": RaftNode("raft1", peers, network, storage=leader_storage),
        "raft2": RaftNode("raft2", peers, network),
        "raft3": RaftNode("raft3", peers, network),
    }
    network.nodes = nodes

    async def scenario() -> None:
        await nodes["raft1"].start_election()
        assert (await nodes["raft1"].status())["commit_index"] == 0

        await nodes["raft1"].propose(
            ProposeRequest(
                expected_term=3,
                command_id="current-entry",
                kind="metadata.patch",
            )
        )
        leader_status = await nodes["raft1"].status()
        follower_statuses = [
            await nodes[node_id].status() for node_id in ("raft2", "raft3")
        ]
        assert leader_status["commit_index"] == 2
        assert all(status["commit_index"] == 2 for status in follower_statuses)

    asyncio.run(scenario())
