"""Built-in, progressively loaded trading skills for LumiBot agents."""

from __future__ import annotations

import hashlib
from functools import lru_cache
from pathlib import Path
from typing import Any

BUILTIN_SKILL_NAMES = (
    "options-trading",
    "research-data",
    "stock-trading",
    "web-documents",
    "futures-trading",
    "crypto-futures-trading",
    "spot-crypto-trading",
    "forex-trading",
    "prediction-markets",
    "indicators-and-signals",
    "fast-ai-strategies",
)
BUILTIN_SKILLS_ROOT = Path(__file__).with_name("skills")

BUILTIN_SKILL_LOADING_INSTRUCTION = (
    "Built-in skills are available through list_skills, load_skill, and "
    "load_skill_resource. Before researching, selecting, opening, modifying, "
    "closing, or managing any stock, ETF, or option position or related pending "
    "order, or any futures, crypto futures, spot crypto, forex, or prediction-market "
    "position, you MUST load the matching asset-class skill and follow it. If a broad "
    "mandate leads you to consider an asset class later, load its skill at that "
    "point before acting on the asset. Before using managed BotSpot public macro or "
    "SEC research tools, you MUST load the research-data skill and follow it. Call "
    "load_skill with the exact name: `stock-trading` for stocks and ETFs, "
    "`options-trading` for options, `futures-trading` for regulated futures, "
    "`crypto-futures-trading` for crypto perpetuals and dated crypto futures, "
    "`spot-crypto-trading` for spot crypto pairs, `forex-trading` for forex and "
    "spot metals, `prediction-markets` for prediction-market contracts (such as Kalshi), "
    "`research-data` for managed research tools, `web-documents` before reading websites "
    "or files (PDF, Word, Excel, CSV, ZIP) with network tools, `indicators-and-signals` "
    "before computing technical indicators or custom signals, and `fast-ai-strategies` "
    "when operating tiered Python pre-filter and fast decide() workflows. Load only the "
    "smallest reference file you need via load_skill_resource. Skill loading supplies "
    "knowledge; it does not choose a trade or override active strategy rules. Skill tools "
    "are registered separately from domain tools. If skill availability is uncertain, call "
    "list_skills or attempt load_skill with the exact built-in name before claiming it is "
    "unavailable. An omitted name in a domain-tool summary is not a failed skill lookup; "
    "report an unavailable skill only from an observed catalog or loading result."
)


def builtin_skill_directories() -> tuple[Path, ...]:
    """Return built-in skill folders in stable catalog order."""
    return tuple(BUILTIN_SKILLS_ROOT / name for name in BUILTIN_SKILL_NAMES)


@lru_cache(maxsize=1)
def builtin_skill_fingerprint() -> str:
    """Hash every model-visible built-in skill file for cache/eval provenance."""
    digest = hashlib.sha256()
    for skill_dir in builtin_skill_directories():
        for path in sorted(skill_dir.rglob("*")):
            if not path.is_file() or path.name == "openai.yaml":
                continue
            digest.update(path.relative_to(BUILTIN_SKILLS_ROOT).as_posix().encode("utf-8"))
            digest.update(b"\0")
            digest.update(path.read_bytes())
            digest.update(b"\0")
    return digest.hexdigest()


@lru_cache(maxsize=1)
def load_builtin_skills() -> tuple[Any, ...]:
    """Load the packaged ADK skill definitions once per process."""
    try:
        from google.adk.skills import load_skill_from_dir
    except ImportError as exc:  # pragma: no cover - dependency error surfaced to users
        raise RuntimeError(
            "LumiBot agent skills require google-adk 2.1.0 or newer."
        ) from exc

    skills = []
    for skill_dir in builtin_skill_directories():
        if not (skill_dir / "SKILL.md").is_file():
            raise RuntimeError(f"Packaged LumiBot skill is missing SKILL.md: {skill_dir}")
        skills.append(load_skill_from_dir(skill_dir))
    return tuple(skills)


def build_builtin_skill_toolset(skill_names: "list[str] | tuple[str, ...] | set[str] | None" = None) -> Any:
    """Build an isolated ADK SkillToolset for one agent run.

    When ``skill_names`` is provided, only those packaged skills are exposed to
    keep Turn-1 skill catalog tokens tight for scoped agents.
    """
    try:
        from google.adk.tools.skill_toolset import SkillToolset
    except ImportError as exc:  # pragma: no cover - dependency error surfaced to users
        raise RuntimeError(
            "LumiBot agent skills require google-adk 2.1.0 or newer."
        ) from exc
    skills = list(load_builtin_skills())
    if skill_names is not None:
        allowed = set(skill_names)
        skills = [skill for skill in skills if skill.name in allowed]
    return SkillToolset(skills=skills)


_SKILL_SHORT_PURPOSE: dict[str, str] = {
    "stock-trading": "stocks/ETFs",
    "options-trading": "options",
    "futures-trading": "futures",
    "crypto-futures-trading": "crypto perpetuals/futures",
    "spot-crypto-trading": "spot crypto",
    "forex-trading": "forex/metals",
    "prediction-markets": "prediction markets",
    "research-data": "BotSpot macro/SEC research",
    "web-documents": "websites/files",
    "indicators-and-signals": "technical indicators",
    "fast-ai-strategies": "tiered gate/decide workflows",
}


def relevant_builtin_skill_names(
    *,
    bound_tool_names: "set[str] | frozenset[str]",
    allow_network: bool = False,
    exclude_tool_groups: "set[str] | frozenset[str]" = frozenset(),
    has_remote_research: bool = False,
) -> tuple[str, ...]:
    """Select the packaged skills relevant to an agent's active capabilities.

    Full default agents (no ``exclude_tool_groups``) keep the complete catalog
    for backwards compatibility. Scoped agents omit skills for excluded or
    unavailable tool groups so Turn-1 catalog tokens stay minimal.
    """
    if not exclude_tool_groups:
        return BUILTIN_SKILL_NAMES

    selected: list[str] = ["stock-trading"]
    if "options" not in exclude_tool_groups and any(n.startswith("options_") for n in bound_tool_names):
        selected.append("options-trading")
    if "prediction" not in exclude_tool_groups and any(n.startswith("prediction_") for n in bound_tool_names):
        selected.append("prediction-markets")
    if "indicators" not in exclude_tool_groups and any(
        n in {"list_indicators", "get_indicator", "get_indicators"} for n in bound_tool_names
    ):
        selected.append("indicators-and-signals")
    if allow_network and "web" not in exclude_tool_groups:
        selected.append("web-documents")
    if has_remote_research or (
        "fundamentals" not in exclude_tool_groups and "macro" not in exclude_tool_groups
    ):
        selected.append("research-data")
    selected.append("fast-ai-strategies")
    # Preserve canonical BUILTIN_SKILL_NAMES order.
    selected_set = set(selected)
    return tuple(name for name in BUILTIN_SKILL_NAMES if name in selected_set)


def scoped_skill_loading_instruction(skill_names: "tuple[str, ...] | list[str] | None" = None) -> str:
    """Return full or scoped built-in skill loading guidance."""
    if skill_names is None or tuple(skill_names) == BUILTIN_SKILL_NAMES:
        return BUILTIN_SKILL_LOADING_INSTRUCTION
    mapping = ", ".join(
        f"`{name}` ({_SKILL_SHORT_PURPOSE.get(name, name)})" for name in skill_names
    )
    return (
        "Skills (list_skills/load_skill/load_skill_resource): before acting on a domain, "
        f"MUST load the matching asset-class skill via load_skill: {mapping}. "
        "Batch load_skill with initial read-only data calls in Turn 1 to avoid extra round trips; "
        "load references via load_skill_resource only when needed."
    )


def resolve_skill_directories(
    *,
    skill_dirs: "list[str | Path] | tuple[str | Path, ...] | None" = None,
    include_builtin: bool = True,
) -> tuple[Path, ...]:
    """Resolve the skill folders one agent should load, built-ins first.

    Built-ins keep their catalog order and user skills come last, so a user
    skill can build on ours rather than being shadowed by them. Pass
    ``include_builtin=False`` to run on your own skills alone.

    Raises ValueError naming the offending path when a directory is missing or
    has no SKILL.md, because a silently ignored skill is worse than an error.
    """
    resolved: list[Path] = list(builtin_skill_directories()) if include_builtin else []
    for entry in skill_dirs or ():
        path = Path(entry).expanduser()
        if not path.is_dir():
            raise ValueError(f"Skill directory does not exist: {path}")
        if not (path / "SKILL.md").is_file():
            raise ValueError(f"Skill directory has no SKILL.md: {path}")
        resolved.append(path)
    return tuple(resolved)


def skill_fingerprint(skill_dirs: "tuple[Path, ...]") -> str:
    """Hash every model-visible file across the given skill folders.

    Used for cache keys and eval provenance. A user skill must change this or a
    receipt would claim a run used skills it did not.
    """
    digest = hashlib.sha256()
    for skill_dir in skill_dirs:
        for path in sorted(skill_dir.rglob("*")):
            if not path.is_file() or path.name == "openai.yaml":
                continue
            digest.update(str(skill_dir.name).encode("utf-8"))
            digest.update(b"\0")
            digest.update(path.relative_to(skill_dir).as_posix().encode("utf-8"))
            digest.update(b"\0")
            digest.update(path.read_bytes())
            digest.update(b"\0")
    return digest.hexdigest()


def load_skills_from_dirs(skill_dirs: "tuple[Path, ...]") -> tuple[Any, ...]:
    """Load ADK skill definitions from arbitrary folders."""
    try:
        from google.adk.skills import load_skill_from_dir
    except ImportError as exc:  # pragma: no cover - dependency error surfaced to users
        raise RuntimeError(
            "LumiBot agent skills require google-adk 2.1.0 or newer."
        ) from exc

    skills = []
    for skill_dir in skill_dirs:
        if not (skill_dir / "SKILL.md").is_file():
            raise RuntimeError(f"Skill folder is missing SKILL.md: {skill_dir}")
        skills.append(load_skill_from_dir(skill_dir))
    return tuple(skills)


def build_skill_toolset(
    *,
    skill_dirs: "list[str | Path] | tuple[str | Path, ...] | None" = None,
    include_builtin: bool = True,
) -> Any:
    """Build an isolated ADK SkillToolset from built-in and user skills."""
    try:
        from google.adk.tools.skill_toolset import SkillToolset
    except ImportError as exc:  # pragma: no cover - dependency error surfaced to users
        raise RuntimeError(
            "LumiBot agent skills require google-adk 2.1.0 or newer."
        ) from exc
    resolved = resolve_skill_directories(skill_dirs=skill_dirs, include_builtin=include_builtin)
    return SkillToolset(skills=list(load_skills_from_dirs(resolved)))


MAX_STICKY_SKILLS = 4
MAX_STICKY_RESOURCES = 4
MAX_STICKY_SKILL_CHARS = 24_000


def _contained_skill_file(skill_dir: Path) -> Path | None:
    """Return resolved SKILL.md only if it stays strictly inside ``skill_dir``."""
    resolved_dir = skill_dir.resolve()
    skill_file = (resolved_dir / "SKILL.md").resolve()
    try:
        skill_file.relative_to(resolved_dir)
    except ValueError:
        return None
    return skill_file if skill_file.is_file() else None


def _skill_dir_map(
    *,
    skill_dirs: "list[str | Path] | tuple[str | Path, ...] | None" = None,
    include_builtin: bool = True,
    allowed_builtin_names: "tuple[str, ...] | list[str] | set[str] | None" = None,
) -> dict[str, Path]:
    """Map trusted skill names to their resolved on-disk directories."""
    mapping: dict[str, Path] = {}
    if include_builtin:
        allowed = set(allowed_builtin_names) if allowed_builtin_names is not None else set(BUILTIN_SKILL_NAMES)
        for skill_dir in builtin_skill_directories():
            if skill_dir.name in allowed and _contained_skill_file(skill_dir) is not None:
                mapping[skill_dir.name] = skill_dir.resolve()
    for entry in skill_dirs or ():
        path = Path(entry).expanduser()
        if path.is_dir() and _contained_skill_file(path) is not None:
            # Built-in skills take precedence on name collisions to match the runtime skill toolset.
            mapping.setdefault(path.name, path.resolve())
    return mapping


def available_skill_names(
    *,
    skill_dirs: "list[str | Path] | tuple[str | Path, ...] | None" = None,
    include_builtin: bool = True,
    allowed_builtin_names: "tuple[str, ...] | list[str] | set[str] | None" = None,
) -> tuple[str, ...]:
    """Return sorted trusted skill names available to an agent."""
    return tuple(
        sorted(
            _skill_dir_map(
                skill_dirs=skill_dirs,
                include_builtin=include_builtin,
                allowed_builtin_names=allowed_builtin_names,
            )
        )
    )


def _strip_frontmatter(text: str) -> str:
    stripped = text.lstrip()
    if not stripped.startswith("---"):
        return text.strip()
    lines = stripped.splitlines()
    if lines[0].strip() != "---":
        return text.strip()
    for idx in range(1, len(lines)):
        if lines[idx].strip() == "---":
            return "\n".join(lines[idx + 1 :]).strip()
    return text.strip()


def load_skill_body(
    skill_name: str,
    *,
    skill_dirs: "list[str | Path] | tuple[str | Path, ...] | None" = None,
    include_builtin: bool = True,
    allowed_builtin_names: "tuple[str, ...] | list[str] | set[str] | None" = None,
) -> str | None:
    """Read a trusted SKILL.md body by exact skill name, or None if unavailable."""
    name = str(skill_name or "").strip()
    if not name:
        return None
    skill_dir = _skill_dir_map(
        skill_dirs=skill_dirs,
        include_builtin=include_builtin,
        allowed_builtin_names=allowed_builtin_names,
    ).get(name)
    if skill_dir is None:
        return None
    skill_file = _contained_skill_file(skill_dir)
    if skill_file is None:
        return None
    try:
        return _strip_frontmatter(skill_file.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError):
        return None


def load_skill_resource_body(
    skill_name: str,
    resource_path: str,
    *,
    skill_dirs: "list[str | Path] | tuple[str | Path, ...] | None" = None,
    include_builtin: bool = True,
    allowed_builtin_names: "tuple[str, ...] | list[str] | set[str] | None" = None,
) -> tuple[str, str] | None:
    """Read a trusted bundled resource file strictly inside its skill directory.

    Rejects path traversal, absolute paths, symlinks escaping the skill folder,
    and binary/non-UTF-8 files. Returns ``(normalized_rel_path, content)`` or None.
    """
    name = str(skill_name or "").strip()
    raw_path = str(resource_path or "").strip().replace("\\", "/")
    if not name or not raw_path or raw_path.startswith("/") or ".." in Path(raw_path).parts:
        return None
    skill_dir = _skill_dir_map(
        skill_dirs=skill_dirs,
        include_builtin=include_builtin,
        allowed_builtin_names=allowed_builtin_names,
    ).get(name)
    if skill_dir is None:
        return None
    candidate = (skill_dir / raw_path).resolve()
    try:
        rel = candidate.relative_to(skill_dir).as_posix()
    except ValueError:
        return None
    if not candidate.is_file() or candidate.name == "openai.yaml":
        return None
    try:
        return rel, candidate.read_text(encoding="utf-8").strip()
    except (OSError, UnicodeDecodeError):
        return None


def render_preloaded_skills_section(
    *,
    skill_names: "list[str] | tuple[str, ...] | set[str]",
    required_skill_names: "list[str] | tuple[str, ...] | set[str]" = (),
    skill_resources: "list[tuple[str, str]] | tuple[tuple[str, str], ...] | set[tuple[str, str]]" = (),
    skill_dirs: "list[str | Path] | tuple[str | Path, ...] | None" = None,
    include_builtin: bool = True,
    allowed_builtin_names: "tuple[str, ...] | list[str] | set[str] | None" = None,
    max_chars: int = MAX_STICKY_SKILL_CHARS,
) -> str:
    """Render deterministic, prompt-cache-stable preloaded skills for multi-bar runs.

    Explicitly required skills (`required_skill_names`, e.g. `preload_skills`) must fit
    completely within `max_chars` or raise `ValueError` rather than silently truncating
    instructions while telling the model not to reload the skill. Optional sticky skills
    and resources are included only when they fit completely within the remaining budget.
    """
    ordered_required = sorted({str(s).strip() for s in required_skill_names if str(s).strip()})
    required_set = set(ordered_required)
    ordered_optional = sorted({str(s).strip() for s in skill_names if str(s).strip()} - required_set)
    ordered_resources = sorted(
        {
            (str(sn).strip(), str(rp).strip().replace("\\", "/"))
            for sn, rp in skill_resources
            if str(sn).strip() and str(rp).strip()
        }
    )
    if not ordered_required and not ordered_optional and not ordered_resources:
        return ""

    blocks: list[str] = []
    included_labels: list[str] = []

    def _render_section(cur_labels: list[str], cur_blocks: list[str]) -> str:
        header = (
            "PRELOADED SKILLS (already loaded in context; do NOT call load_skill or "
            f"load_skill_resource again for {', '.join(cur_labels)} unless you need a different skill or reference):"
        )
        return header + "\n\n" + "\n\n".join(cur_blocks)

    for name in ordered_required:
        body = load_skill_body(
            name,
            skill_dirs=skill_dirs,
            include_builtin=include_builtin,
            allowed_builtin_names=allowed_builtin_names,
        )
        if not body:
            raise ValueError(
                f"preload_skills entry {name!r} could not be read or has an empty SKILL.md body."
            )
        block = f"### Skill: {name}\n{body}"
        label = f"`{name}`"
        candidate_len = len(_render_section(included_labels + [label], blocks + [block]))
        if candidate_len > max_chars:
            raise ValueError(
                f"preload_skills entry {name!r} cannot fit completely within the "
                f"{max_chars:,}-character preload budget ({candidate_len:,} chars). "
                "Shorten the skill or omit it from preload_skills so it can be loaded on demand."
            )
        blocks.append(block)
        included_labels.append(label)

    for name in ordered_optional:
        body = load_skill_body(
            name,
            skill_dirs=skill_dirs,
            include_builtin=include_builtin,
            allowed_builtin_names=allowed_builtin_names,
        )
        if not body:
            continue
        block = f"### Skill: {name}\n{body}"
        label = f"`{name}`"
        if len(_render_section(included_labels + [label], blocks + [block])) > max_chars:
            continue
        blocks.append(block)
        included_labels.append(label)

    for skill_name, resource_path in ordered_resources:
        loaded = load_skill_resource_body(
            skill_name,
            resource_path,
            skill_dirs=skill_dirs,
            include_builtin=include_builtin,
            allowed_builtin_names=allowed_builtin_names,
        )
        if loaded is None:
            continue
        norm_rel, body = loaded
        if not body:
            continue
        block = f"### Skill Resource: {skill_name}/{norm_rel}\n{body}"
        label = f"`{skill_name}/{norm_rel}`"
        if len(_render_section(included_labels + [label], blocks + [block])) > max_chars:
            continue
        blocks.append(block)
        included_labels.append(label)

    if not blocks:
        return ""
    return _render_section(included_labels, blocks)
