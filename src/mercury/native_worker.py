"""Worker tools for a trusted, operator-owned native Mercury chat process."""
import asyncio
from dataclasses import dataclass
import re
import sys

from . import proxy, codegraph_local


@dataclass(frozen=True)
class NativeTurn:
    mycelium: str
    conversation: str
    turn: str

    def __post_init__(self):
        if self.mycelium != proxy.served_mycelium() or not all(
            re.fullmatch("[0-9a-f]{32}", value)
            for value in (self.mycelium, self.conversation, self.turn)
        ):
            raise ValueError("Invalid Mercury native chat identity")


# Keep the public gateway policy and host-only tools separate from this surface.
NAMES = frozenset({
    "worker_memory_read", "worker_activity", "cores_list",
    "lantern_worker_surfaces", "lantern_worker_start", "lantern_worker_status",
    "lantern_worker_dispatches", "lantern_worker_result", "lantern_worker_cancel",
    "lantern_worker_steer", "lantern_worker_answer_decision", "lantern_worker_notify",
})


def invoke(turn, name, arguments):
    if name not in NAMES or any(key.startswith("_") for key in arguments):
        raise ValueError("Unsupported native worker call")
    previous = proxy.current_admission()
    proxy._ADMISSION.value = turn
    try:
        return proxy._run_internal_tool(name, arguments)
    finally:
        proxy._ADMISSION.value = previous


async def serve(turn):
    from mcp.server import Server
    from mcp.server.stdio import stdio_server
    from mcp.types import TextContent, Tool

    server = Server("mercury_worker")

    @server.list_tools()
    async def tools():
        available = [
            Tool(name=f["name"], description=f["description"], inputSchema=f["parameters"])
            for item in proxy.TOOLS if (f := item["function"])["name"] in NAMES
        ]

        _, projects = codegraph_local.configured()
        if projects:
            available.append(Tool(name="codegraph", description="Look up indexed code symbols, callers or callees. Verify against source before editing.",
                inputSchema={"type": "object", "additionalProperties": False,
                             "properties": {"project": {"enum": sorted(projects), "type": "string"},
                                            "action": {"enum": list(codegraph_local.ACTIONS), "type": "string"},
                                            "symbol": {"type": "string"}},
                             "required": ["project", "action", "symbol"]}))
        return available

    @server.call_tool()
    async def call(name, arguments):
        if name == "codegraph":
            result = await asyncio.to_thread(codegraph_local.lookup, **arguments)
        else:
            result = await asyncio.to_thread(invoke, turn, name, arguments)
        return [TextContent(type="text", text=result)]

    async with stdio_server() as (reader, writer):
        await server.run(reader, writer, server.create_initialization_options())


if __name__ == "__main__":
    asyncio.run(serve(NativeTurn(*sys.argv[1:])))
