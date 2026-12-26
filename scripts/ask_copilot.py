"""Call the ops copilot's MCP server over HTTP, as an AI client would.

    python scripts/ask_copilot.py --url https://<host>/mcp --token $OPS_TOKEN tools
    python scripts/ask_copilot.py ... call explain_errors '{"service": "checkout", "at": "20:03"}'
    python scripts/ask_copilot.py ... ask "why did checkout errors spike at 20:03?"
"""

import argparse
import asyncio
import json
import os
import re
import sys

from mcp import ClientSession
from mcp.client.streamable_http import create_mcp_http_client, streamable_http_client

SERVICES = ("gateway", "catalog", "inventory", "checkout", "payment-mock", "notifier")
TIME = re.compile(r"\b(\d{4}-\d{2}-\d{2}[ T]\d{1,2}:\d{2}(?::\d{2})?|\d{1,2}:\d{2}(?::\d{2})?(?:\s*[ap]m)?)\b", re.I)


class ToolFailed(RuntimeError):
    """The tool ran and reported an error."""


class Copilot:
    def __init__(self, url: str, token: str) -> None:
        self.url, self.token = url, token

    async def _with_session(self, work):
        async with create_mcp_http_client(headers={"Authorization": f"Bearer {self.token}"}) as http:
            async with streamable_http_client(self.url, http_client=http) as streams:
                read, write = streams[0], streams[1]
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    return await work(session)

    async def tools(self) -> list[str]:
        async def work(session):
            return [t.name for t in (await session.list_tools()).tools]
        return await self._with_session(work)

    async def call(self, name: str, arguments: dict) -> dict:
        async def work(session):
            result = await session.call_tool(name, arguments)
            if result.isError if hasattr(result, "isError") else getattr(result, "is_error", False):
                return ToolFailed("; ".join(getattr(c, "text", str(c)) for c in result.content))
            structured = getattr(result, "structuredContent", None) or getattr(result, "structured_content", None)
            if structured is not None:
                return structured.get("result", structured) if isinstance(structured, dict) and set(structured) == {"result"} else structured
            text = "".join(getattr(c, "text", "") for c in result.content)
            return json.loads(text) if text.strip().startswith(("{", "[")) else {"text": text}
        out = await self._with_session(work)
        if isinstance(out, ToolFailed):  # raised here, outside the session's task group
            raise out
        return out

    async def ask(self, question: str) -> dict:
        text = question.lower()
        service = next((s for s in SERVICES if s in text or s.split("-")[0] in text), "gateway")
        found = TIME.search(question)
        return await self.call("explain_errors", {"service": service, "at": found.group(1) if found else "now"})


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default=os.environ.get("OPS_URL", "http://localhost:3005/mcp"))
    parser.add_argument("--token", default=os.environ.get("OPS_TOKEN", ""))
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("tools")
    call = sub.add_parser("call")
    call.add_argument("name")
    call.add_argument("arguments", nargs="?", default="{}")
    ask = sub.add_parser("ask")
    ask.add_argument("question")
    args = parser.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")  # Windows consoles default to a legacy code page

    copilot = Copilot(args.url, args.token)
    if args.command == "tools":
        out = await copilot.tools()
    elif args.command == "call":
        out = await copilot.call(args.name, json.loads(args.arguments))
    else:
        out = await copilot.ask(args.question)
    json.dump(out, sys.stdout, indent=2, ensure_ascii=False)
    print()


if __name__ == "__main__":
    asyncio.run(main())
