"""Tests for authenticated Raft RPC endpoints."""
from fastapi.testclient import TestClient

from raft.main import create_app


class IdleTransport:
    async def send_request_vote(self, peer_id, request):
        return None

    async def send_append_entries(self, peer_id, request):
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
