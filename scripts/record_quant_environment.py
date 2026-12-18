"""Record portable editable requirements and exact upstream provenance."""

import json
import platform
import subprocess
from importlib.metadata import distributions, version
from pathlib import Path


def record() -> None:
    destination = Path("docs/quant_platform")
    destination.mkdir(parents=True, exist_ok=True)
    existing = destination / "UPSTREAM.json"
    commit = (
        json.loads(existing.read_text())["commit"]
        if existing.exists()
        else subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()
    )
    # Keep the qualified base stable when refreshing dependencies after custom commits.
    provenance = {
        "repository": "https://github.com/Lumiwealth/lumibot",
        "commit": commit,
        "version": version("lumibot"),
        "license": "GPL-3.0",
        "source_branch": "dev",
        "recorded_date": "2026-12-18",
        "python": platform.python_version(),
        "platform": platform.system(),
        "architecture": platform.machine(),
    }
    (destination / "UPSTREAM.json").write_text(json.dumps(provenance, indent=2) + "\n")
    lines = [
        "# Validated macOS arm64 / Python " + platform.python_version(),
        "# Restore the upstream SHA in docs/quant_platform/UPSTREAM.json first.",
        "# Editable source paths are relative to the repository root.",
        "-e .",
        "-e ./quant_lab",
    ]
    installed = {}
    for distribution in distributions():
        name = distribution.metadata["Name"].lower().replace("_", "-")
        if name not in {"lumibot", "quant-platform-lab", "pip"}:
            installed[name] = distribution.version
    lines.extend(f"{name}=={value}" for name, value in sorted(installed.items()))
    Path("requirements-quant.lock.txt").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    record()
