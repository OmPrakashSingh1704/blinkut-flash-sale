"""Ask the copilot a question from a terminal, without an MCP client.

    python -m blinkut.ops.ask "why did checkout errors spike at 20:03?"
    python -m blinkut.ops.ask "why did checkout errors spike at 20:03?" --json

Picks the service and the time out of the question, runs explain_errors and
prints the report. Needs PROMETHEUS_URL and LOKI_URL.
"""

import argparse
import asyncio
import json
import re

from .analysis import SERVICES, incident_analyzer

TIME = re.compile(r"\b(\d{4}-\d{2}-\d{2}[ T]\d{1,2}:\d{2}(?::\d{2})?|\d{1,2}:\d{2}(?::\d{2})?(?:\s*[ap]m)?)\b", re.I)


def parse_question(question: str) -> tuple[str, str]:
    text = question.lower()
    service = next((s for s in SERVICES if s in text or s.split("-")[0] in text), "gateway")
    found = TIME.search(question)
    return service, (found.group(1) if found else "now")


def render(report) -> str:
    out = [report.summary, "", f"Window: {report.window} ({report.timezone})"]
    if report.spike.by_route_status:
        out += ["", "5xx in the spike:"] + [f"  {n:>5}  {k}" for k, n in list(report.spike.by_route_status.items())[:8]]
    if report.causes:
        out += ["", "Likely causes, strongest first:"]
        for i, cause in enumerate(report.causes, 1):
            out.append(f"  {i}. {cause.title} [{cause.confidence}]")
            out += [f"       - {e.detail}" for e in cause.evidence[:4]]
    if report.top_log_messages:
        out += ["", "Top warning/error logs:"]
        out += [f"  {g.count:>5}  {g.service} {g.level}: {g.message}" for g in report.top_log_messages[:6]]
    if report.next_steps:
        out += ["", "Next:"] + [f"  - {s}" for s in report.next_steps]
    return "\n".join(out)


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("question")
    parser.add_argument("--window", type=int, default=10, help="minutes either side (default 10)")
    parser.add_argument("--tz", default=None, help="timezone for the time in the question (default OPS_TIMEZONE)")
    parser.add_argument("--json", action="store_true")
    args = parser.parse_args()
    service, at = parse_question(args.question)
    report = await incident_analyzer.explain(service, at, args.window, args.tz, question=args.question)
    print(report.model_dump_json(indent=2) if args.json else render(report))


if __name__ == "__main__":
    asyncio.run(main())
