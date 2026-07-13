"""
main.py — RaftLab node entrypoint.

Wires together config, log, node, and rpc, then starts the
asyncio event loop with uvicorn.

Usage
-----
    NODE_ID=node1 CLUSTER='[{"id":"node1","url":"http://node1:8000"},...]' python main.py
"""

import asyncio

import uvicorn

import config
from core.node import Node
from network.rpc import app, set_node


async def main() -> None:
    """
    Initialise node, register background tasks, and start uvicorn.
    """
    node = Node()
    set_node(node)

    loop = asyncio.get_event_loop()
    loop.create_task(node.run_election_timer())
    loop.create_task(node.run_apply_loop())

    server_config = uvicorn.Config(
        app=app,
        host="0.0.0.0",
        port=8000,
        loop="asyncio",
        log_level="warning",
    )
    server = uvicorn.Server(server_config)
    await server.serve()


if __name__ == "__main__":
    asyncio.run(main())
