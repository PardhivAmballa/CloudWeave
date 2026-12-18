"""Raft RPC and replicated control-plane command models."""
from typing import Any

from pydantic import BaseModel, Field


class RaftLogEntry(BaseModel):
    index: int = Field(ge=1)
    term: int = Field(ge=1)
    command_id: str = Field(min_length=1, max_length=128)
    kind: str = Field(min_length=1, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)


class RequestVoteRequest(BaseModel):
    term: int = Field(ge=0)
    candidate_id: str
    last_log_index: int = Field(default=0, ge=0)
    last_log_term: int = Field(default=0, ge=0)


class RequestVoteResponse(BaseModel):
    term: int = Field(ge=0)
    vote_granted: bool


class AppendEntriesRequest(BaseModel):
    term: int = Field(ge=0)
    leader_id: str
    prev_log_index: int = Field(default=0, ge=0)
    prev_log_term: int = Field(default=0, ge=0)
    entries: list[RaftLogEntry] = Field(default_factory=list)
    leader_commit: int = Field(default=0, ge=0)


class AppendEntriesResponse(BaseModel):
    term: int = Field(ge=0)
    success: bool
    match_index: int = Field(default=0, ge=0)
    conflict_index: int | None = Field(default=None, ge=1)
    conflict_term: int | None = Field(default=None, ge=0)


class ProposeRequest(BaseModel):
    expected_term: int = Field(ge=1)
    command_id: str = Field(min_length=1, max_length=128)
    kind: str = Field(min_length=1, max_length=128)
    payload: dict[str, Any] = Field(default_factory=dict)


class ProposeResponse(BaseModel):
    entry: RaftLogEntry
    commit_index: int = Field(ge=0)
