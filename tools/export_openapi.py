"""Writes every service's OpenAPI spec to docs/openapi/<service>.json, so the
contract can be read without running anything. gateway.json is the public API;
the others document the internal service-to-service routes.

    python -m tools.export_openapi           # write the files
    python -m tools.export_openapi --check   # exit 1 if any file is out of date (used by the tests)
"""

import importlib
import json
import sys
from pathlib import Path

OUT = Path(__file__).resolve().parent.parent / "docs" / "openapi"
SERVICES = {
    "gateway": "blinkut.gateway.app",
    "catalog": "blinkut.catalog.app",
    "inventory": "blinkut.inventory.app",
    "checkout": "blinkut.checkout.app",
    "payment-mock": "blinkut.payment_mock.app",
}


def render(module: str) -> str:
    app = importlib.import_module(module).app
    return json.dumps(app.openapi(), indent=2, sort_keys=True, ensure_ascii=False) + "\n"


def main(check: bool) -> int:
    OUT.mkdir(parents=True, exist_ok=True)
    stale = []
    for name, module in SERVICES.items():
        path = OUT / f"{name}.json"
        text = render(module)
        current = path.read_text(encoding="utf-8") if path.exists() else None
        if current == text:
            continue
        if check:
            stale.append(path.name)
        else:
            path.write_text(text, encoding="utf-8", newline="\n")
            print(f"wrote {path.relative_to(OUT.parent.parent)}")
    if stale:
        print(f"out of date: {', '.join(stale)}. Run: python -m tools.export_openapi")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main("--check" in sys.argv[1:]))
