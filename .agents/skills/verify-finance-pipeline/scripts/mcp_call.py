#!/usr/bin/env python3
"""Drive the real `finance-mcp` stdio MCP server for verification."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from pathlib import Path
from typing import Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


def _server_params() -> StdioServerParameters:
    return StdioServerParameters(
        command="uv",
        args=["run", "finance-mcp"],
        env=dict(os.environ),
    )


async def _list_tools() -> dict[str, Any]:
    async with stdio_client(_server_params()) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            response = await session.list_tools()
            return {"tools": [tool.name for tool in response.tools]}


async def _call_tool(tool_name: str, arguments: dict[str, Any]) -> dict[str, Any]:
    async with stdio_client(_server_params()) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            response = await session.call_tool(tool_name, arguments=arguments)

            parsed_items: list[Any] = []
            for item in response.content:
                text = getattr(item, "text", None)
                if isinstance(text, str):
                    try:
                        parsed_items.append(json.loads(text))
                    except json.JSONDecodeError:
                        parsed_items.append(text)
                else:
                    parsed_items.append(str(item))

            result: Any = parsed_items[0] if len(parsed_items) == 1 else parsed_items
            is_error = bool(
                getattr(response, "is_error", getattr(response, "isError", False))
            )
            return {
                "tool": tool_name,
                "arguments": arguments,
                "is_error": is_error,
                "result": result,
            }


def main() -> int:
    parser = argparse.ArgumentParser(description="Call finance-mcp tools over real stdio JSON-RPC.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    list_parser = subparsers.add_parser("list-tools", help="List all tools exposed by finance-mcp.")
    list_parser.add_argument("--out", type=Path, default=None, help="Optional output JSON file.")

    call_parser = subparsers.add_parser("call", help="Invoke a finance-mcp tool over stdio.")
    call_parser.add_argument("tool_name", help="Exact MCP tool name.")
    call_parser.add_argument("--args", default="{}", help="JSON object of tool arguments.")
    call_parser.add_argument("--out", type=Path, default=None, help="Optional output JSON file.")

    args = parser.parse_args()

    if args.command == "list-tools":
        payload = asyncio.run(_list_tools())
        exit_code = 0
    else:
        raw_args = json.loads(args.args)
        if not isinstance(raw_args, dict):
            print("Error: --args must be a JSON object", file=sys.stderr)
            return 2
        payload = asyncio.run(_call_tool(args.tool_name, raw_args))
        exit_code = 1 if payload["is_error"] else 0

    rendered = json.dumps(payload, indent=2, ensure_ascii=False)
    if args.out is not None:
        args.out.parent.mkdir(parents=True, exist_ok=True)
        args.out.write_text(rendered + "\n", encoding="utf-8")
    print(rendered)
    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
