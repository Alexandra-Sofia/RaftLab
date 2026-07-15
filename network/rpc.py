"""
rpc.py — FastAPI HTTP server exposing Raft RPC and client endpoints.

All endpoints return HTTP 200 with a JSON body. Raft-level
rejections (e.g. stale term, not leader) are encoded in the
response body — never as HTTP error status codes.

Endpoints
---------
    POST   /request_vote     — RequestVote RPC
    POST   /append_entries   — AppendEntries RPC
    POST   /put              — Client KV write (put)
    GET    /get              — Linearizable client KV read
    GET    /local_get        — Diagnostic local KV read, not linearizable
    DELETE /delete           — Client KV write (delete)
    GET    /status           — Node status (role, term, leader, commit_index)
"""

from contextlib import asynccontextmanager

from fastapi import FastAPI, Query
from pydantic import BaseModel

from core.node import Node

_node: Node = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """
    FastAPI lifespan handler.

    The node instance is injected by main.py before the server starts.
    Election timer and apply loop are started by main.py as asyncio tasks.
    """
    yield


app = FastAPI(lifespan=lifespan)


def set_node(node: Node) -> None:
    """
    Inject the Node instance. Called by main.py before uvicorn starts.

    :param node: Initialised Node instance.
    """
    global _node
    _node = node


class RequestVotePayload(BaseModel):
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


class AppendEntriesPayload(BaseModel):
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: list[dict]
    leader_commit: int


class PutPayload(BaseModel):
    key: str
    value: str
    client_id: str | None = None
    request_id: int | None = None


class DeletePayload(BaseModel):
    key: str
    client_id: str | None = None
    request_id: int | None = None


@app.post("/request_vote")
async def request_vote(payload: RequestVotePayload) -> dict:
    """
    Handle incoming RequestVote RPC.

    :return: {"term": int, "vote_granted": bool}
    """
    return await _node.handle_request_vote(payload.model_dump())


@app.post("/append_entries")
async def append_entries(payload: AppendEntriesPayload) -> dict:
    """
    Handle incoming AppendEntries RPC.

    :return: {"term": int, "success": bool}
    """
    return await _node.handle_append_entries(payload.model_dump())


@app.post("/put")
async def put(payload: PutPayload) -> dict:
    """
    Handle client put request.

    :return: {"success": bool, "leader_id": str | None}
    """
    command = {"op": "put", "key": payload.key, "value": payload.value}
    if payload.client_id is not None and payload.request_id is not None:
        command.update({"client_id": payload.client_id, "request_id": payload.request_id})
    return await _node.handle_client_write(command)


@app.get("/get")
async def get(key: str = Query(...)) -> dict:
    """
    Handle a linearizable client read request.

    :return: {"success": bool, "leader_id": str | None, "value": str | None}
    """
    return await _node.handle_client_read(key)


@app.get("/local_get")
async def local_get(key: str = Query(...)) -> dict:
    """
    Diagnostic local read used to inspect follower catch-up/rejoin state.

    This endpoint is intentionally not linearizable; client code should use
    /get for normal reads.

    :return: {"value": str | None}
    """
    return _node.handle_local_read(key)


@app.delete("/delete")
async def delete(payload: DeletePayload) -> dict:
    """
    Handle client delete request.

    :return: {"success": bool, "leader_id": str | None}
    """
    command = {"op": "delete", "key": payload.key}
    if payload.client_id is not None and payload.request_id is not None:
        command.update({"client_id": payload.client_id, "request_id": payload.request_id})
    return await _node.handle_client_write(command)


@app.get("/status")
async def status() -> dict:
    """
    Return current node status.

    :return: {"role": str, "term": int, "leader_id": str | None, "commit_index": int}
    """
    return _node.get_status()
