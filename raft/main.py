"""FastAPI service exposing Raft peer status and election RPCs."""
import asyncio
import hmac
import os
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import Depends, FastAPI, Header, HTTPException, Query

from raft.node import (
    CommandConflictError,
    NoQuorumError,
    NotLeaderError,
    RaftNode,
    StaleTermError,
)
from raft.protocol import (
    AppendEntriesRequest,
    AppendEntriesResponse,
    ProposeRequest,
    ProposeResponse,
    RequestVoteRequest,
    RequestVoteResponse,
)
from raft.storage import FileRaftStorage, RaftStorage
from raft.transport import HttpRaftTransport, RaftTransport


DEFAULT_PEERS = (
    "raft1=http://localhost:9001,"
    "raft2=http://localhost:9002,"
    "raft3=http://localhost:9003"
)


def parse_peers(value: str) -> dict[str, str]:
    """Parse peer entries formatted as ``node_id=http://host:port``."""
    peers: dict[str, str] = {}
    for entry in value.split(","):
        node_id, separator, url = entry.strip().partition("=")
        if not separator or not node_id or not url or node_id in peers:
            raise ValueError(f"Invalid or duplicate Raft peer entry: {entry!r}")
        peers[node_id] = url.rstrip("/")
    return peers


def create_app(
    node_id: str | None = None,
    peers: dict[str, str] | None = None,
    shared_token: str | None = None,
    transport: RaftTransport | None = None,
    storage: RaftStorage | None = None,
) -> FastAPI:
    """Build one Raft peer application with its own election state."""
    peer_map = peers or parse_peers(os.environ.get("RAFT_PEERS", DEFAULT_PEERS))
    local_node_id = node_id or os.environ.get("RAFT_NODE_ID", "raft1")
    token = shared_token or os.environ.get("RAFT_SHARED_TOKEN", "local-raft-demo-token")
    rpc_transport = transport or HttpRaftTransport(peer_map, token)
    state_dir = Path(os.environ.get("RAFT_STATE_DIR", "raft-data"))
    node = RaftNode(
        node_id=local_node_id,
        peers=peer_map,
        transport=rpc_transport,
        storage=storage or FileRaftStorage(state_dir / f"{local_node_id}.json"),
        heartbeat_interval=float(os.environ.get("RAFT_HEARTBEAT_SECONDS", "0.4")),
        election_timeout_min=float(os.environ.get("RAFT_ELECTION_TIMEOUT_MIN_SECONDS", "1.5")),
        election_timeout_max=float(os.environ.get("RAFT_ELECTION_TIMEOUT_MAX_SECONDS", "3.0")),
    )

    async def require_raft_token(
        x_raft_token: str | None = Header(default=None, alias="X-Raft-Token"),
    ) -> None:
        if x_raft_token is None or not hmac.compare_digest(x_raft_token, token):
            raise HTTPException(status_code=401, detail="Invalid Raft peer token")

    @asynccontextmanager
    async def lifespan(_: FastAPI):
        task = asyncio.create_task(node.run())
        try:
            yield
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            await rpc_transport.close()

    app = FastAPI(title=f"CloudWeave Raft Peer {local_node_id}", lifespan=lifespan)
    app.state.raft_node = node

    @app.get("/health", tags=["health"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/raft/status", tags=["raft"])
    async def get_status() -> dict[str, object]:
        return await node.status()

    @app.post(
        "/raft/request-vote",
        response_model=RequestVoteResponse,
        tags=["raft"],
        dependencies=[Depends(require_raft_token)],
    )
    async def request_vote(request: RequestVoteRequest) -> RequestVoteResponse:
        return await node.request_vote(request)

    @app.post(
        "/raft/append-entries",
        response_model=AppendEntriesResponse,
        tags=["raft"],
        dependencies=[Depends(require_raft_token)],
    )
    async def append_entries(request: AppendEntriesRequest) -> AppendEntriesResponse:
        return await node.append_entries(request)

    @app.post(
        "/raft/propose",
        response_model=ProposeResponse,
        tags=["raft"],
        dependencies=[Depends(require_raft_token)],
    )
    async def propose(request: ProposeRequest) -> ProposeResponse:
        try:
            return await node.propose(request)
        except NotLeaderError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "not_leader", "term": exc.term, "leader_id": exc.leader_id},
            ) from exc
        except StaleTermError as exc:
            raise HTTPException(status_code=409, detail={"code": "stale_term", "message": str(exc)}) from exc
        except CommandConflictError as exc:
            raise HTTPException(status_code=409, detail={"code": "command_conflict", "message": str(exc)}) from exc
        except NoQuorumError as exc:
            raise HTTPException(status_code=503, detail={"code": "no_quorum", "message": str(exc)}) from exc

    @app.get(
        "/raft/entries",
        tags=["raft"],
        dependencies=[Depends(require_raft_token)],
    )
    async def get_committed_entries(
        after_index: int = Query(default=0, ge=0),
    ) -> dict[str, object]:
        status = await node.status()
        return {
            "term": status["term"],
            "commit_index": status["commit_index"],
            "entries": [
                entry.model_dump(mode="json")
                for entry in await node.committed_entries(after_index)
            ],
        }

    return app


app = create_app()
