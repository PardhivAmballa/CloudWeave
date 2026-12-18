"""Durable and in-memory storage backends for Raft persistent state."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path
import tempfile
from typing import Protocol

from raft.protocol import RaftLogEntry


@dataclass
class PersistentState:
    current_term: int = 0
    voted_for: str | None = None
    log: list[RaftLogEntry] = field(default_factory=list)
    commit_index: int = 0

    def validate(self) -> None:
        if self.current_term < 0:
            raise ValueError("Persisted Raft term cannot be negative")
        if not 0 <= self.commit_index <= len(self.log):
            raise ValueError("Persisted commit index is outside the Raft log")
        previous_term = 0
        for expected_index, entry in enumerate(self.log, start=1):
            if entry.index != expected_index:
                raise ValueError("Persisted Raft log indexes are not contiguous")
            if entry.term < previous_term or entry.term > self.current_term:
                raise ValueError("Persisted Raft log terms are inconsistent")
            previous_term = entry.term

    def to_dict(self) -> dict[str, object]:
        return {
            "current_term": self.current_term,
            "voted_for": self.voted_for,
            "commit_index": self.commit_index,
            "log": [entry.model_dump(mode="json") for entry in self.log],
        }

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> PersistentState:
        raw_log = data.get("log", [])
        if not isinstance(raw_log, list):
            raise ValueError("Persisted Raft log must be a list")
        raw_voted_for = data.get("voted_for")
        if raw_voted_for is not None and not isinstance(raw_voted_for, str):
            raise ValueError("Persisted Raft vote must be a node ID or null")
        state = cls(
            current_term=int(data.get("current_term", 0)),
            voted_for=raw_voted_for,
            commit_index=int(data.get("commit_index", 0)),
            log=[RaftLogEntry.model_validate(entry) for entry in raw_log],
        )
        state.validate()
        return state


class RaftStorage(Protocol):
    def load(self) -> PersistentState: ...

    def save(self, state: PersistentState) -> None: ...


class InMemoryRaftStorage:
    def __init__(self) -> None:
        self._state = PersistentState()

    def load(self) -> PersistentState:
        return PersistentState.from_dict(self._state.to_dict())

    def save(self, state: PersistentState) -> None:
        state.validate()
        self._state = PersistentState.from_dict(state.to_dict())


class FileRaftStorage:
    """Atomically persist one peer's Raft state in a JSON state file."""

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    def load(self) -> PersistentState:
        if not self.path.exists():
            return PersistentState()
        data = json.loads(self.path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            raise ValueError(f"Persisted Raft state at {self.path} must be a JSON object")
        return PersistentState.from_dict(data)

    def save(self, state: PersistentState) -> None:
        state.validate()
        self.path.parent.mkdir(parents=True, exist_ok=True)
        temp_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                dir=self.path.parent,
                prefix=f".{self.path.name}.",
                suffix=".tmp",
                delete=False,
            ) as temp_file:
                temp_path = Path(temp_file.name)
                json.dump(state.to_dict(), temp_file, separators=(",", ":"), sort_keys=True)
                temp_file.flush()
                os.fsync(temp_file.fileno())
            os.replace(temp_path, self.path)
            temp_path = None
            if os.name != "nt":
                directory_fd = os.open(self.path.parent, os.O_RDONLY)
                try:
                    os.fsync(directory_fd)
                finally:
                    os.close(directory_fd)
        finally:
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)
