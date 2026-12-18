"""Durable Raft election, replication, and commit state machine."""
from __future__ import annotations

import asyncio
import logging
import random
import time
from collections.abc import Callable

from raft.protocol import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    ProposeRequest,
    ProposeResponse,
    RaftLogEntry,
    RequestVoteRequest,
    RequestVoteResponse,
)
from raft.storage import InMemoryRaftStorage, PersistentState, RaftStorage
from raft.transport import RaftTransport

logger = logging.getLogger(__name__)


class NotLeaderError(RuntimeError):
    def __init__(self, term: int, leader_id: str | None) -> None:
        super().__init__("This Raft peer is not the leader")
        self.term = term
        self.leader_id = leader_id


class StaleTermError(RuntimeError):
    pass


class NoQuorumError(RuntimeError):
    pass


class CommandConflictError(RuntimeError):
    pass


class RaftNode:
    """Run a fixed-membership Raft peer with durable terms, votes, and log."""

    def __init__(
        self,
        node_id: str,
        peers: dict[str, str],
        transport: RaftTransport,
        storage: RaftStorage | None = None,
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
        self.storage = storage or InMemoryRaftStorage()
        self.heartbeat_interval = heartbeat_interval
        self.election_timeout_min = election_timeout_min
        self.election_timeout_max = election_timeout_max
        self._clock = clock
        self._rng = rng or random.Random()
        self._lock = asyncio.Lock()

        persisted = self.storage.load()
        self.current_term = persisted.current_term
        self.voted_for = persisted.voted_for
        self.log = persisted.log
        self.commit_index = persisted.commit_index
        self.role = "follower"
        self.leader_id: str | None = None
        self._votes_received: set[str] = set()
        self._next_index = {peer_id: len(self.log) + 1 for peer_id in self.peers}
        self._match_index = {peer_id: 0 for peer_id in self.peers}
        self._election_deadline = 0.0
        self._next_heartbeat = 0.0
        self._reset_election_deadline()

    async def status(self) -> dict[str, object]:
        async with self._lock:
            return {
                "node_id": self.node_id,
                "term": self.current_term,
                "role": self.role,
                "leader_id": self.leader_id,
                "voted_for": self.voted_for,
                "quorum": self._quorum,
                "peers": len(self._members),
                "commit_index": self.commit_index,
                "last_log_index": len(self.log),
                "last_log_term": self._last_log_term(),
                "next_index": dict(self._next_index),
                "match_index": dict(self._match_index),
            }

    async def request_vote(self, request: RequestVoteRequest) -> RequestVoteResponse:
        async with self._lock:
            if request.candidate_id not in self._members:
                return RequestVoteResponse(term=self.current_term, vote_granted=False)
            if request.term < self.current_term:
                return RequestVoteResponse(term=self.current_term, vote_granted=False)

            changed = False
            if request.term > self.current_term:
                self._become_follower(request.term)
                changed = True

            candidate_is_up_to_date = (
                request.last_log_term > self._last_log_term()
                or (
                    request.last_log_term == self._last_log_term()
                    and request.last_log_index >= len(self.log)
                )
            )
            can_vote = self.voted_for in (None, request.candidate_id)
            if not can_vote or not candidate_is_up_to_date:
                if changed:
                    self._persist_locked()
                return RequestVoteResponse(term=self.current_term, vote_granted=False)

            if self.voted_for != request.candidate_id:
                self.voted_for = request.candidate_id
                changed = True
            self.role = "follower"
            self.leader_id = None
            self._votes_received.clear()
            self._reset_election_deadline()
            if changed:
                self._persist_locked()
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

            changed = False
            if request.term > self.current_term:
                self._become_follower(request.term)
                changed = True
            elif self.role != "follower":
                self.role = "follower"
                self._votes_received.clear()

            if request.prev_log_index > len(self.log):
                if changed:
                    self._persist_locked()
                return AppendEntriesResponse(
                    term=self.current_term,
                    success=False,
                    conflict_index=len(self.log) + 1,
                )

            local_prev_term = self._term_at(request.prev_log_index)
            if local_prev_term != request.prev_log_term:
                if changed:
                    self._persist_locked()
                conflict_term = local_prev_term
                first_index = request.prev_log_index
                while first_index > 1 and self._term_at(first_index - 1) == conflict_term:
                    first_index -= 1
                return AppendEntriesResponse(
                    term=self.current_term,
                    success=False,
                    conflict_index=first_index,
                    conflict_term=conflict_term,
                )

            for offset, entry in enumerate(request.entries, start=1):
                expected_index = request.prev_log_index + offset
                if entry.index != expected_index or entry.term > request.term:
                    if changed:
                        self._persist_locked()
                    return AppendEntriesResponse(
                        term=self.current_term,
                        success=False,
                        conflict_index=expected_index,
                    )

                if entry.index <= len(self.log):
                    local_entry = self.log[entry.index - 1]
                    if local_entry.term != entry.term:
                        if entry.index <= self.commit_index:
                            if changed:
                                self._persist_locked()
                            return AppendEntriesResponse(
                                term=self.current_term,
                                success=False,
                                conflict_index=self.commit_index + 1,
                            )
                        self.log = self.log[: entry.index - 1]
                        changed = True
                    elif local_entry != entry:
                        if changed:
                            self._persist_locked()
                        return AppendEntriesResponse(
                            term=self.current_term,
                            success=False,
                            conflict_index=entry.index,
                            conflict_term=entry.term,
                        )

                if entry.index > len(self.log):
                    self.log.append(entry)
                    changed = True

            if request.leader_commit > self.commit_index:
                self.commit_index = min(request.leader_commit, len(self.log))
                changed = True

            self.leader_id = request.leader_id
            self._reset_election_deadline()
            if changed:
                self._persist_locked()
            return AppendEntriesResponse(
                term=self.current_term,
                success=True,
                match_index=request.prev_log_index + len(request.entries),
            )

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
            self._persist_locked()
            request = RequestVoteRequest(
                term=election_term,
                candidate_id=self.node_id,
                last_log_index=len(self.log),
                last_log_term=self._last_log_term(),
            )

        responses = await asyncio.gather(
            *(self.transport.send_request_vote(peer_id, request) for peer_id in self.peers)
        )
        became_leader = False
        for peer_id, response in zip(self.peers, responses):
            if response is None:
                continue
            async with self._lock:
                if response.term > self.current_term:
                    self._become_follower(response.term)
                    self._persist_locked()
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

    async def propose(self, request: ProposeRequest) -> ProposeResponse:
        async with self._lock:
            if self.role != "leader":
                raise NotLeaderError(self.current_term, self.leader_id)
            if request.expected_term != self.current_term:
                raise StaleTermError(
                    f"Expected term {request.expected_term}, current term is {self.current_term}"
                )

            existing = next(
                (entry for entry in reversed(self.log) if entry.command_id == request.command_id),
                None,
            )
            if existing is not None:
                if existing.kind != request.kind or existing.payload != request.payload:
                    raise CommandConflictError("Command ID already exists with different content")
                if existing.index <= self.commit_index:
                    return ProposeResponse(entry=existing, commit_index=self.commit_index)
                if existing.term == self.current_term:
                    entry = existing
                else:
                    entry = RaftLogEntry(
                        index=len(self.log) + 1,
                        term=self.current_term,
                        command_id=request.command_id,
                        kind=request.kind,
                        payload=request.payload,
                    )
                    self.log.append(entry)
                    self._persist_locked()
            else:
                entry = RaftLogEntry(
                    index=len(self.log) + 1,
                    term=self.current_term,
                    command_id=request.command_id,
                    kind=request.kind,
                    payload=request.payload,
                )
                self.log.append(entry)
                self._persist_locked()
            term = self.current_term
            self._match_index[self.node_id] = len(self.log)

        await self._send_heartbeats(term)

        async with self._lock:
            if self.current_term != term or self.role != "leader":
                raise NotLeaderError(self.current_term, self.leader_id)
            if self.commit_index < entry.index:
                raise NoQuorumError("Command did not reach a voting majority")
            commit_index = self.commit_index

        await self._send_heartbeats(term)
        return ProposeResponse(entry=entry, commit_index=commit_index)

    async def committed_entries(self, after_index: int = 0) -> list[RaftLogEntry]:
        async with self._lock:
            return list(self.log[after_index : self.commit_index])

    async def run(self) -> None:
        """Run the node's election-timeout and leader replication loop."""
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

    async def _send_heartbeats(self, term: int | None = None) -> None:
        async with self._lock:
            if self.role != "leader":
                return
            leader_term = self.current_term
            if term is not None and term != leader_term:
                return
            self._next_heartbeat = self._clock() + self.heartbeat_interval

        await asyncio.gather(
            *(self._replicate_peer(peer_id, leader_term) for peer_id in self.peers)
        )

    async def _replicate_peer(self, peer_id: str, leader_term: int) -> bool:
        while True:
            async with self._lock:
                if self.role != "leader" or self.current_term != leader_term:
                    return False
                next_index = self._next_index.get(peer_id, len(self.log) + 1)
                next_index = max(1, min(next_index, len(self.log) + 1))
                prev_index = next_index - 1
                request = AppendEntriesRequest(
                    term=self.current_term,
                    leader_id=self.node_id,
                    prev_log_index=prev_index,
                    prev_log_term=self._term_at(prev_index),
                    entries=self.log[next_index - 1 :],
                    leader_commit=self.commit_index,
                )

            response = await self.transport.send_append_entries(peer_id, request)
            if response is None:
                return False

            async with self._lock:
                if response.term > self.current_term:
                    self._become_follower(response.term)
                    self._persist_locked()
                    return False
                if self.role != "leader" or self.current_term != leader_term:
                    return False

                if response.success:
                    acknowledged = min(
                        response.match_index,
                        len(self.log),
                    )
                    self._match_index[peer_id] = max(
                        self._match_index.get(peer_id, 0), acknowledged
                    )
                    self._next_index[peer_id] = self._match_index[peer_id] + 1
                    if self._advance_commit_locked():
                        self._persist_locked()
                    return True

                if response.conflict_term is not None:
                    last_for_term = max(
                        (
                            entry.index
                            for entry in self.log
                            if entry.term == response.conflict_term
                        ),
                        default=0,
                    )
                    if last_for_term:
                        candidate_next = last_for_term + 1
                    else:
                        candidate_next = response.conflict_index or next_index - 1
                else:
                    candidate_next = response.conflict_index or next_index - 1
                new_next_index = max(1, min(candidate_next, next_index - 1))
                if new_next_index == next_index:
                    return False
                self._next_index[peer_id] = new_next_index

    def _advance_commit_locked(self) -> bool:
        for index in range(len(self.log), self.commit_index, -1):
            if self.log[index - 1].term != self.current_term:
                continue
            replicas = 1 + sum(match >= index for match in self._match_index.values())
            if replicas >= self._quorum:
                self.commit_index = index
                return True
        return False

    def _become_leader(self) -> None:
        self.role = "leader"
        self.leader_id = self.node_id
        self._votes_received.clear()
        self._next_index = {peer_id: len(self.log) + 1 for peer_id in self.peers}
        self._match_index = {peer_id: 0 for peer_id in self.peers}
        self._next_heartbeat = self._clock()

    def _become_follower(self, term: int) -> None:
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        self.role = "follower"
        self.leader_id = None
        self._votes_received.clear()
        self._reset_election_deadline()

    def _last_log_term(self) -> int:
        return self.log[-1].term if self.log else 0

    def _term_at(self, index: int) -> int:
        return 0 if index == 0 else self.log[index - 1].term

    def _persist_locked(self) -> None:
        self.storage.save(
            PersistentState(
                current_term=self.current_term,
                voted_for=self.voted_for,
                log=list(self.log),
                commit_index=self.commit_index,
            )
        )

    def _reset_election_deadline(self) -> None:
        self._election_deadline = self._clock() + self._rng.uniform(
            self.election_timeout_min, self.election_timeout_max
        )
