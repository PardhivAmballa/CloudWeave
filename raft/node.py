"""In-memory Raft election and heartbeat state machine."""
from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Callable

from raft.protocol import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    RequestVoteRequest,
    RequestVoteResponse,
)
from raft.transport import RaftTransport

logger = logging.getLogger(__name__)


class RaftNode:
    """Run Raft leader election for one member of a fixed peer group.

    This educational implementation covers terms, voting, randomized election
    timeouts, and AppendEntries heartbeats. It intentionally does not replicate logs.
    """

    def __init__(
        self,
        node_id: str,
        peers: dict[str, str],
        transport: RaftTransport,
        heartbeat_interval: float = 0.4,
        election_timeout_min: float = 1.5,
        election_timeout_max: float = 3.0,
        clock: Callable[[], float] = time.monotonic,
        rng: random.Random | None = None,
    ) -> None:
        if node_id not in peers:
            raise ValueError(f"Node {node_id!r} must be included in the peer map")
        if len(peers) < 3 or len(peers) % 2 == 0:
            raise ValueError("Raft requires an odd peer group with at least three members")
        if heartbeat_interval <= 0 or election_timeout_min <= heartbeat_interval:
            raise ValueError("Election timeouts must exceed a positive heartbeat interval")
        if election_timeout_max < election_timeout_min:
            raise ValueError("Maximum election timeout must not be less than the minimum")

        self.node_id = node_id
        self.peers = {peer_id: url for peer_id, url in peers.items() if peer_id != node_id}
        self._members = set(peers)
        self._quorum = len(peers) // 2 + 1
        self.transport = transport
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout_min = election_timeout_min
        self.election_timeout_max = election_timeout_max
        self._clock = clock
        self._rng = rng or random.Random()
        self._lock = asyncio.Lock()

        self.current_term = 0
        self.voted_for: str | None = None
        self.role = "follower"
        self.leader_id: str | None = None
        self._votes_received: set[str] = set()
        self._last_log_index = 0
        self._last_log_term = 0
        self._election_deadline = 0.0
        self._next_heartbeat = 0.0
        self._reset_election_deadline()

    async def status(self) -> dict[str, int | str | None]:
        async with self._lock:
            return {
                "node_id": self.node_id,
                "term": self.current_term,
                "role": self.role,
                "leader_id": self.leader_id,
                "voted_for": self.voted_for,
                "quorum": self._quorum,
                "peers": len(self._members),
            }

    async def request_vote(self, request: RequestVoteRequest) -> RequestVoteResponse:
        async with self._lock:
            if request.candidate_id not in self._members or request.term < self.current_term:
                return RequestVoteResponse(term=self.current_term, vote_granted=False)

            if request.term > self.current_term:
                self._become_follower(request.term)

            candidate_log_is_current = (
                request.last_log_term > self._last_log_term
                or (
                    request.last_log_term == self._last_log_term
                    and request.last_log_index >= self._last_log_index
                )
            )
            can_vote = self.voted_for in (None, request.candidate_id)
            if not can_vote or not candidate_log_is_current:
                return RequestVoteResponse(term=self.current_term, vote_granted=False)

            self.voted_for = request.candidate_id
            self.role = "follower"
            self.leader_id = None
            self._reset_election_deadline()
            return RequestVoteResponse(term=self.current_term, vote_granted=True)

    async def append_entries(
        self, request: AppendEntriesRequest
    ) -> AppendEntriesResponse:
        async with self._lock:
            if request.leader_id not in self._members or request.leader_id == self.node_id:
                return AppendEntriesResponse(term=self.current_term, success=False)
            if request.term < self.current_term:
                return AppendEntriesResponse(term=self.current_term, success=False)
            if request.term == self.current_term and self.role == "leader":
                return AppendEntriesResponse(term=self.current_term, success=False)

            if request.term > self.current_term:
                self._become_follower(request.term)
            elif self.role != "follower":
                self.role = "follower"
                self._votes_received.clear()

            if (
                request.entries
                or request.prev_log_index != self._last_log_index
                or request.prev_log_term != self._last_log_term
                or request.leader_commit != 0
            ):
                return AppendEntriesResponse(term=self.current_term, success=False)

            self.leader_id = request.leader_id
            self._reset_election_deadline()
            return AppendEntriesResponse(term=self.current_term, success=True)

    async def start_election(self) -> None:
        async with self._lock:
            if self.role == "leader":
                return
            self.current_term += 1
            election_term = self.current_term
            self.role = "candidate"
            self.leader_id = None
            self.voted_for = self.node_id
            self._votes_received = {self.node_id}
            self._reset_election_deadline()
            request = RequestVoteRequest(
                term=election_term,
                candidate_id=self.node_id,
                last_log_index=self._last_log_index,
                last_log_term=self._last_log_term,
            )
            became_leader = len(self._votes_received) >= self._quorum
            if became_leader:
                self._become_leader()

        if became_leader:
            await self._send_heartbeats()
            return

        responses = await asyncio.gather(
            *(
                self.transport.send_request_vote(peer_id, request)
                for peer_id in self.peers
            )
        )
        for peer_id, response in zip(self.peers, responses):
            if response is None:
                continue
            async with self._lock:
                if response.term > self.current_term:
                    self._become_follower(response.term)
                    return
                if self.role != "candidate" or self.current_term != election_term:
                    return
                if response.vote_granted:
                    self._votes_received.add(peer_id)
                if len(self._votes_received) >= self._quorum:
                    self._become_leader()
                    became_leader = True
                    break

        if became_leader:
            logger.info("Raft node %s elected leader for term %d", self.node_id, election_term)
            await self._send_heartbeats()

    async def run(self) -> None:
        """Run the node's election-timeout and leader-heartbeat loop."""
        while True:
            async with self._lock:
                role = self.role
                election_deadline = self._election_deadline
                next_heartbeat = self._next_heartbeat

            now = self._clock()
            if role == "leader":
                if now >= next_heartbeat:
                    await self._send_heartbeats()
                    continue
                await asyncio.sleep(next_heartbeat - now)
            else:
                await asyncio.sleep(min(0.1, max(0.0, election_deadline - now)))
                if self._clock() >= election_deadline:
                    await self.start_election()

    async def _send_heartbeats(self) -> None:
        async with self._lock:
            if self.role != "leader":
                return
            request = AppendEntriesRequest(
                term=self.current_term,
                leader_id=self.node_id,
                prev_log_index=self._last_log_index,
                prev_log_term=self._last_log_term,
            )
            self._next_heartbeat = self._clock() + self.heartbeat_interval

        responses = await asyncio.gather(
            *(
                self.transport.send_append_entries(peer_id, request)
                for peer_id in self.peers
            )
        )
        higher_terms = [r.term for r in responses if r is not None and r.term > request.term]
        if higher_terms:
            async with self._lock:
                self._become_follower(max(higher_terms))

    def _become_leader(self) -> None:
        self.role = "leader"
        self.leader_id = self.node_id
        self._votes_received.clear()
        self._next_heartbeat = self._clock()

    def _become_follower(self, term: int) -> None:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = "follower"
        self.leader_id = None
        self._votes_received.clear()
        self._reset_election_deadline()

    def _reset_election_deadline(self) -> None:
        self._election_deadline = self._clock() + self._rng.uniform(
            self.election_timeout_min, self.election_timeout_max
        )
