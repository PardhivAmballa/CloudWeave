"""Tests for authenticated Raft RPC endpoints."""
from fastapi.testclient import TestClient

from raft.main import create_app
from raft.storage import InMemoryRaftStorage


class IdleTransport:
    async def send_request_vote(self, peer_id: str, request):
        return None

    async def send_append_entries(self, peer_id: str, request):
        return None

    async def close(self) -> None:
        return None


def build_client() -> TestClient:
    peers = {node_id: f"http://{node_id}" for node_id in ("raft1", "raft2", "raft3")}
    return TestClient(
        create_app(
            node_id="raft1",
            peers=peers,
            shared_token="test-raft-token",
            transport=IdleTransport(),
            storage=InMemoryRaftStorage(),
        )
    )


def test_raft_status_is_readable_without_peer_token():
    with build_client() as client:
        response = client.get("/raft/status")

    assert response.status_code == 200
    assert response.json()["node_id"] == "raft1"
    assert response.json()["role"] == "follower"


def test_vote_rpc_requires_valid_peer_token():
    with build_client() as client:
        unauthorized = client.post(
            "/raft/request-vote",
            json={"term": 1, "candidate_id": "raft2"},
        )
        authorized = client.post(
            "/raft/request-vote",
            headers={"X-Raft-Token": "test-raft-token"},
            json={"term": 1, "candidate_id": "raft2"},
        )

    assert unauthorized.status_code == 401
    assert authorized.status_code == 200
    assert authorized.json() == {"term": 1, "vote_granted": True}


def test_committed_log_entries_require_peer_token_and_are_readable():
    with build_client() as client:
        unauthorized = client.get("/raft/entries")
        append = client.post(
            "/raft/append-entries",
            headers={"X-Raft-Token": "test-raft-token"},
            json={
                "term": 1,
                "leader_id": "raft2",
                "entries": [
                    {
                        "index": 1,
                        "term": 1,
                        "command_id": "registration-1",
                        "kind": "worker.register",
                        "payload": {"worker_id": "worker1"},
                    }
                ],
                "leader_commit": 1,
            },
        )
        entries = client.get(
            "/raft/entries",
            headers={"X-Raft-Token": "test-raft-token"},
        )

    assert unauthorized.status_code == 401
    assert append.status_code == 200
    assert entries.json()["commit_index"] == 1
    assert entries.json()["entries"][0]["command_id"] == "registration-1"
