"""Raft election and heartbeat RPC models."""
from typing import Any

from pydantic import BaseModel, Field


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
    entries: list[dict[str, Any]] = Field(default_factory=list)
    leader_commit: int = Field(default=0, ge=0)


class AppendEntriesResponse(BaseModel):
    term: int = Field(ge=0)
    success: bool
