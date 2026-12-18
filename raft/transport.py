"""HTTP transport for Raft peer-to-peer RPCs."""
import logging
from typing import Protocol

import httpx

from raft.protocol import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    RequestVoteRequest,
    RequestVoteResponse,
)

logger = logging.getLogger(__name__)


class RaftTransport(Protocol):
    async def send_request_vote(
        self, peer_id: str, request: RequestVoteRequest
    ) -> RequestVoteResponse | None: ...

    async def send_append_entries(
        self, peer_id: str, request: AppendEntriesRequest
    ) -> AppendEntriesResponse | None: ...

    async def close(self) -> None: ...


class HttpRaftTransport:
    """Send Raft RPCs to configured peers; unavailable peers do not block elections."""

    def __init__(
        self,
        peers: dict[str, str],
        shared_token: str,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.peers = peers
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=1.0,
            headers={"X-Raft-Token": shared_token},
        )

    async def send_request_vote(
        self, peer_id: str, request: RequestVoteRequest
    ) -> RequestVoteResponse | None:
        response = await self._post(peer_id, "/raft/request-vote", request)
        if response is None:
            return None
        return RequestVoteResponse.model_validate(response)

    async def send_append_entries(
        self, peer_id: str, request: AppendEntriesRequest
    ) -> AppendEntriesResponse | None:
        response = await self._post(peer_id, "/raft/append-entries", request)
        if response is None:
            return None
        return AppendEntriesResponse.model_validate(response)

    async def _post(
        self,
        peer_id: str,
        path: str,
        payload: RequestVoteRequest | AppendEntriesRequest,
    ) -> dict | None:
        base_url = self.peers.get(peer_id)
        if base_url is None:
            logger.error("Raft peer %s is not configured", peer_id)
            return None
        try:
            response = await self._client.post(
                f"{base_url.rstrip('/')}{path}",
                json=payload.model_dump(mode="json"),
            )
            response.raise_for_status()
            return response.json()
        except (httpx.HTTPError, ValueError) as exc:
            logger.debug("Raft RPC %s to %s failed: %s", path, peer_id, exc)
            return None

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()
