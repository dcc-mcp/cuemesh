#!/usr/bin/env python3
"""Check intra-crate layer boundaries inside crates/cuemesh-server/src.

This checker enforces the declared layer assignments and dependency rules for
every top-level module in crates/cuemesh-server/src/lib.rs.

Rules enforced:
- Every top-level `mod` declaration in lib.rs must have an explicit layer:
  `core`, `adapter`, `shared`, `assembly`, or `test`.
- Undeclared `core -> adapter` edges fail.
- Undeclared `adapter -> adapter` edges fail.
- Baseline exceptions are exact `(source_module, target_module)` pairs with no
  wildcards. Stale exception entries that no longer exist in production code
  are also flagged so the baseline only shrinks over time.

Keep this script Python 3.7+ compatible and stdlib-only.
"""
from __future__ import annotations

import pathlib
import re
import sys
from typing import Dict, FrozenSet, List, Optional, Set, Tuple

ROOT = pathlib.Path(__file__).resolve().parents[1]
SERVER_SRC = ROOT / "crates" / "cuemesh-server" / "src"

VALID_LAYERS: FrozenSet[str] = frozenset(
    ("core", "adapter", "shared", "assembly", "test")
)

# Explicit classification of every top-level `mod` in crates/cuemesh-server/src/lib.rs.
# Total: 103 modules (27 core, 40 adapter, 33 shared/assembly, 3 test).
MODULE_LAYERS: Dict[str, str] = {
    # Test-only top-level modules (3)
    "node_contract_tests": "test",
    "runtime_fallback_tests": "test",
    "steer_tests": "test",
    # Scheduling core and policy modules (27)
    "admission": "core",
    "engine_selection": "core",
    "foreground": "core",
    "handoff": "core",
    "quotas": "core",
    "rate_limit_hold": "core",
    "run_approvals": "core",
    "run_control": "core",
    "run_options": "core",
    "runtime_fallback": "core",
    "runtime_options": "core",
    "runtime_policy": "core",
    "runtime_registry": "core",
    "scheduler": "core",
    "session_provenance": "core",
    "session_runtime": "core",
    "steer": "core",
    "subagents": "core",
    "task_checkpoints": "core",
    "task_workspace": "core",
    "turn_admission": "core",
    "turn_timeouts": "core",
    "user_schedules": "core",
    "user_tasks": "core",
    "work": "core",
    "workflows": "core",
    "worktree_reclaim": "core",
    # Concrete runtime, DCC, channel, and integration adapter modules (40)
    "audio": "adapter",
    "automation_mcp": "adapter",
    "bots": "adapter",
    "codebuddy_acp": "adapter",
    "codex_app_server": "adapter",
    "coding_run": "adapter",
    "dcc_context": "adapter",
    "engine_delivery": "adapter",
    "execution_nodes": "adapter",
    "external_import": "adapter",
    "external_sessions": "adapter",
    "external_wakes": "adapter",
    "feishu": "adapter",
    "gateway": "adapter",
    "harness_runtime": "adapter",
    "hotspot_read_state": "adapter",
    "integrations": "adapter",
    "live_call": "adapter",
    "local_recall": "adapter",
    "mcp_apps": "adapter",
    "mcp_skills": "adapter",
    "memory_provider": "adapter",
    "model_api": "adapter",
    "multica_feed": "adapter",
    "notification": "adapter",
    "openmausbot": "adapter",
    "personal": "adapter",
    "pi_rpc": "adapter",
    "plugins": "adapter",
    "relay": "adapter",
    "runtime_discovery": "adapter",
    "runtime_mcp": "adapter",
    "studio": "adapter",
    "studio_mcp": "adapter",
    "super_agent": "adapter",
    "super_agent_mcp": "adapter",
    "superagent": "adapter",
    "surface_bridge": "adapter",
    "web_chat": "adapter",
    "work_trackers": "adapter",
    # Shared infrastructure and assembly-support modules (34)
    "accounts": "shared",
    "agent_env": "shared",
    "app_registry_api": "shared",
    "artifacts": "shared",
    "backups": "shared",
    "collaboration": "shared",
    "command_receipts": "shared",
    "companion": "shared",
    "context_budget": "shared",
    "context_recall": "shared",
    "conversations": "shared",
    "custom_agents": "shared",
    "dcc_route": "shared",
    "deployment": "shared",
    "evolution_engine": "shared",
    "federation": "shared",
    "home_shortcuts": "shared",
    "identity": "shared",
    "images": "shared",
    "inbox": "shared",
    "isolation": "shared",
    "issues": "shared",
    "leader_recall": "shared",
    "library": "shared",
    "live_updates": "shared",
    "manifest_changes": "shared",
    "plugin_capability": "shared",
    "resource_access": "shared",
    "settings": "shared",
    "stream_privacy": "shared",
    "subscriptions": "shared",
    "sync": "shared",
    "thread_recall": "shared",
    "tool_activity": "shared",
    "tool_output_preview": "shared",
}

# Exact baseline exceptions frozen from main @ 5f3c0fe. No wildcards allowed.
# Every entry is (source_module, target_module).
DECLARED_EXCEPTIONS: FrozenSet[Tuple[str, str]] = frozenset(
    (
        ("automation_mcp", "external_sessions"),  # adapter -> adapter
        ("automation_mcp", "external_wakes"),  # adapter -> adapter
        ("automation_mcp", "multica_feed"),  # adapter -> adapter
        ("automation_mcp", "notification"),  # adapter -> adapter
        ("automation_mcp", "personal"),  # adapter -> adapter
        ("automation_mcp", "plugins"),  # adapter -> adapter
        ("automation_mcp", "surface_bridge"),  # adapter -> adapter
        ("codex_app_server", "automation_mcp"),  # adapter -> adapter
        ("codex_app_server", "plugins"),  # adapter -> adapter
        ("coding_run", "codex_app_server"),  # adapter -> adapter
        ("coding_run", "model_api"),  # adapter -> adapter
        ("execution_nodes", "plugins"),  # adapter -> adapter
        ("execution_nodes", "relay"),  # adapter -> adapter
        ("external_import", "personal"),  # adapter -> adapter
        ("external_sessions", "codex_app_server"),  # adapter -> adapter
        ("external_sessions", "external_import"),  # adapter -> adapter
        ("external_sessions", "model_api"),  # adapter -> adapter
        ("external_sessions", "openmausbot"),  # adapter -> adapter
        ("external_sessions", "runtime_discovery"),  # adapter -> adapter
        ("gateway", "external_sessions"),  # adapter -> adapter
        ("gateway", "model_api"),  # adapter -> adapter
        ("gateway", "multica_feed"),  # adapter -> adapter
        ("gateway", "personal"),  # adapter -> adapter
        ("gateway", "work_trackers"),  # adapter -> adapter
        ("hotspot_read_state", "surface_bridge"),  # adapter -> adapter
        ("integrations", "multica_feed"),  # adapter -> adapter
        ("integrations", "openmausbot"),  # adapter -> adapter
        ("live_call", "model_api"),  # adapter -> adapter
        ("live_call", "personal"),  # adapter -> adapter
        ("live_call", "runtime_discovery"),  # adapter -> adapter
        ("mcp_apps", "plugins"),  # adapter -> adapter
        ("mcp_apps", "web_chat"),  # adapter -> adapter
        ("mcp_skills", "superagent"),  # adapter -> adapter
        ("memory_provider", "gateway"),  # adapter -> adapter
        ("memory_provider", "model_api"),  # adapter -> adapter
        ("memory_provider", "personal"),  # adapter -> adapter
        ("model_api", "personal"),  # adapter -> adapter
        ("openmausbot", "model_api"),  # adapter -> adapter
        ("openmausbot", "runtime_discovery"),  # adapter -> adapter
        ("personal", "automation_mcp"),  # adapter -> adapter
        ("personal", "memory_provider"),  # adapter -> adapter
        ("personal", "relay"),  # adapter -> adapter
        ("pi_rpc", "runtime_discovery"),  # adapter -> adapter
        ("plugins", "model_api"),  # adapter -> adapter
        ("rate_limit_hold", "runtime_discovery"),  # core -> adapter
        ("relay", "execution_nodes"),  # adapter -> adapter
        ("relay", "personal"),  # adapter -> adapter
        ("run_approvals", "dcc_context"),  # core -> adapter
        ("run_options", "codex_app_server"),  # core -> adapter
        ("run_options", "pi_rpc"),  # core -> adapter
        ("run_options", "runtime_discovery"),  # core -> adapter
        ("runtime_discovery", "openmausbot"),  # adapter -> adapter
        ("runtime_discovery", "pi_rpc"),  # adapter -> adapter
        ("runtime_mcp", "plugins"),  # adapter -> adapter
        ("runtime_options", "codebuddy_acp"),  # core -> adapter
        ("runtime_options", "codex_app_server"),  # core -> adapter
        ("runtime_policy", "codex_app_server"),  # core -> adapter
        ("scheduler", "bots"),  # core -> adapter
        ("scheduler", "external_wakes"),  # core -> adapter
        ("scheduler", "personal"),  # core -> adapter
        ("session_runtime", "codex_app_server"),  # core -> adapter
        ("session_runtime", "pi_rpc"),  # core -> adapter
        ("session_runtime", "runtime_discovery"),  # core -> adapter
        ("steer", "codex_app_server"),  # core -> adapter
        ("steer", "model_api"),  # core -> adapter
        ("steer", "pi_rpc"),  # core -> adapter
        ("studio_mcp", "studio"),  # adapter -> adapter
        ("subagents", "codex_app_server"),  # core -> adapter
        ("subagents", "personal"),  # core -> adapter
        ("subagents", "superagent"),  # core -> adapter
        ("super_agent", "gateway"),  # adapter -> adapter
        ("super_agent", "memory_provider"),  # adapter -> adapter
        ("super_agent_mcp", "mcp_skills"),  # adapter -> adapter
        ("super_agent_mcp", "superagent"),  # adapter -> adapter
        ("super_agent_mcp", "work_trackers"),  # adapter -> adapter
        ("superagent", "mcp_skills"),  # adapter -> adapter
        ("superagent", "work_trackers"),  # adapter -> adapter
        ("surface_bridge", "hotspot_read_state"),  # adapter -> adapter
        ("surface_bridge", "superagent"),  # adapter -> adapter
        ("task_workspace", "automation_mcp"),  # core -> adapter
        ("task_workspace", "coding_run"),  # core -> adapter
        ("task_workspace", "execution_nodes"),  # core -> adapter
        ("user_schedules", "automation_mcp"),  # core -> adapter
        ("user_schedules", "personal"),  # core -> adapter
        ("work", "bots"),  # core -> adapter
        ("work_trackers", "model_api"),  # adapter -> adapter
        ("work_trackers", "superagent"),  # adapter -> adapter
    )
)

_IDENT_RE = re.compile(r"([a-zA-Z_][a-zA-Z0-9_]*)")
_MOD_SEMI_RE = re.compile(
    r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+([a-zA-Z0-9_]+)\s*;", re.M
)
_MOD_DECL_RE = re.compile(
    r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+([a-zA-Z0-9_]+)\s*(?:;|\{)", re.M
)
_MOD_DECL_WITH_PATH_RE = re.compile(
    r"(?:#\[\s*path\s*=\s*\"([^\"]+)\"\s*\]\s*)?"
    r"^(?:pub(?:\([^)]*\))?\s+)?mod\s+([a-zA-Z0-9_]+)\s*;",
    re.M,
)
_INLINE_MOD_RE = re.compile(
    r"\b(?:pub(?:\([^)]*\))?\s+)?mod\s+([a-zA-Z0-9_]+)\s*\{"
)
_CFG_TEST_RE = re.compile(r"#\[\s*cfg\s*\(\s*test\s*\)\s*\]")
_USE_STMT_RE = re.compile(r"\b(?:pub(?:\([^)]*\))?\s+)?use\s+([^;]+);")
_PATH_PREFIX_RE = re.compile(
    r"(?<![A-Za-z0-9_:])((?:crate|self|super)(?:\s*::\s*super)*)\s*::\s*"
)
_UNQUALIFIED_MOD_PATH_RE = re.compile(
    r"(?<![A-Za-z0-9_:.])([a-zA-Z_][a-zA-Z0-9_]*)\s*::"
)
_CRATE_ROOT_ALIAS = "__crate_root__"


def strip_comments_and_strings(src: str) -> str:
    """Replace Rust comments, strings, and char literals while preserving lines."""
    out: List[str] = []
    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        if c == "/" and i + 1 < n and src[i + 1] == "/":
            i += 2
            while i < n and src[i] != "\n":
                i += 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if src[i] == "/" and i + 1 < n and src[i + 1] == "*":
                    depth += 1
                    i += 2
                elif src[i] == "*" and i + 1 < n and src[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    if src[i] == "\n":
                        out.append("\n")
                    i += 1
            out.append(" ")
            continue
        if (
            (c == "r" or (c == "b" and i + 1 < n and src[i + 1] == "r"))
            and (i == 0 or not (src[i - 1].isalnum() or src[i - 1] == "_"))
        ):
            j = i + (2 if c == "b" else 1)
            hashes = 0
            while j < n and src[j] == "#":
                hashes += 1
                j += 1
            if j < n and src[j] == '"':
                end_pat = '"' + ("#" * hashes)
                j += 1
                pos = src.find(end_pat, j)
                if pos == -1:
                    break
                out.append('""')
                out.extend("\n" for _ in range(src[j:pos].count("\n")))
                i = pos + len(end_pat)
                continue
        if c == '"':
            i += 1
            while i < n:
                if src[i] == "\\":
                    i += 2
                    continue
                if src[i] == "\n":
                    out.append("\n")
                if src[i] == '"':
                    i += 1
                    break
                i += 1
            out.append('""')
            continue
        if c == "'" and i + 1 < n:
            if src[i + 1] == "\\":
                j = i + 2
                while j < n and src[j] != "'" and src[j] != "\n":
                    j += 1
                if j < n and src[j] == "'":
                    out.append("' '")
                    i = j + 1
                    continue
            elif i + 2 < n and src[i + 2] == "'" and src[i + 1] != "'":
                out.append("' '")
                i += 3
                continue
        out.append(c)
        i += 1
    return "".join(out)


def strip_cfg_test_items(code: str) -> str:
    """Remove items annotated with #[cfg(test)] from comment-stripped Rust code."""
    out: List[str] = []
    i = 0
    n = len(code)
    while i < n:
        match = _CFG_TEST_RE.search(code, i)
        if not match:
            out.append(code[i:])
            break
        out.append(code[i : match.start()])
        j = match.end()
        while j < n:
            while j < n and code[j].isspace():
                j += 1
            if code.startswith("#[", j):
                depth = 0
                while j < n:
                    if code[j] == "[":
                        depth += 1
                    elif code[j] == "]":
                        depth -= 1
                        if depth == 0:
                            j += 1
                            break
                    j += 1
            else:
                break
        paren_depth = 0
        bracket_depth = 0
        while j < n:
            ch = code[j]
            if ch == "(":
                paren_depth += 1
            elif ch == ")" and paren_depth > 0:
                paren_depth -= 1
            elif ch == "[":
                bracket_depth += 1
            elif ch == "]" and bracket_depth > 0:
                bracket_depth -= 1
            elif ch == ";" and paren_depth == 0 and bracket_depth == 0:
                j += 1
                break
            elif ch == "{" and paren_depth == 0 and bracket_depth == 0:
                depth = 1
                j += 1
                while j < n and depth > 0:
                    if code[j] == "{":
                        depth += 1
                    elif code[j] == "}":
                        depth -= 1
                    j += 1
                break
            j += 1
        i = j
    return "".join(out)


def _split_top_level_commas(text: str) -> List[str]:
    parts: List[str] = []
    depth = 0
    start = 0
    for idx, ch in enumerate(text + ","):
        if ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
        elif ch == "," and depth == 0:
            item = text[start:idx].strip()
            if item:
                parts.append(item)
            start = idx + 1
    return parts


def _expand_use_tree(prefix: str, tree: str) -> List[str]:
    """Expand a Rust use tree into flat path strings."""
    tree = tree.strip()
    if not tree:
        return []
    brace_pos = tree.find("{")
    if brace_pos == -1:
        full = (prefix + tree) if prefix else tree
        full = re.sub(r"\s+", " ", full).strip()
        return [full]
    head = tree[:brace_pos].strip()
    depth = 1
    end_pos = brace_pos + 1
    while end_pos < len(tree) and depth > 0:
        if tree[end_pos] == "{":
            depth += 1
        elif tree[end_pos] == "}":
            depth -= 1
        end_pos += 1
    group = tree[brace_pos + 1 : end_pos - 1]
    next_prefix = prefix + re.sub(r"\s+", "", head)
    expanded: List[str] = []
    for item in _split_top_level_commas(group):
        if item == "self":
            cleaned = next_prefix.rstrip(":")
            if cleaned:
                expanded.append(cleaned)
        elif item.startswith("self as "):
            cleaned = next_prefix.rstrip(":")
            alias = item[len("self as ") :].strip()
            if cleaned and alias:
                expanded.append("{0} as {1}".format(cleaned, alias))
        else:
            expanded.extend(_expand_use_tree(next_prefix, item))
    return expanded


def _strip_comments_preserve_strings(src: str) -> str:
    """Remove comments while keeping string literals intact (for #[path = ...])."""
    out: List[str] = []
    i = 0
    n = len(src)
    while i < n:
        c = src[i]
        if c == "/" and i + 1 < n and src[i + 1] == "/":
            i += 2
            while i < n and src[i] != "\n":
                i += 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth > 0:
                if src[i] == "/" and i + 1 < n and src[i + 1] == "*":
                    depth += 1
                    i += 2
                elif src[i] == "*" and i + 1 < n and src[i + 1] == "/":
                    depth -= 1
                    i += 2
                else:
                    if src[i] == "\n":
                        out.append("\n")
                    i += 1
            out.append(" ")
            continue
        if c == '"':
            out.append(c)
            i += 1
            while i < n:
                ch = src[i]
                out.append(ch)
                i += 1
                if ch == "\\" and i < n:
                    out.append(src[i])
                    i += 1
                    continue
                if ch == '"':
                    break
            continue
        out.append(c)
        i += 1
    return "".join(out)


def _segments_for_depth(path: str, cur_depth: int, root_aliases: Dict[str, str]) -> Tuple[List[str], Optional[str]]:
    """Parse a flat use path into (segments, optional alias)."""
    alias: Optional[str] = None
    if " as " in path:
        left, right = path.rsplit(" as ", 1)
        path = left.strip()
        alias_name = right.strip()
        if alias_name and alias_name != "_":
            alias = alias_name
    segs = [s.strip() for s in path.split("::") if s.strip()]
    if not segs:
        return [], alias
    if segs[0] == "crate":
        return segs[1:], alias
    if segs[0] == "self":
        if cur_depth == 0:
            return segs[1:], alias
        return [], None
    super_count = 0
    while super_count < len(segs) and segs[super_count] == "super":
        super_count += 1
    if super_count > 0:
        if super_count == cur_depth:
            return segs[super_count:], alias
        return [], None
    # Unqualified path at crate root or referring to a root alias
    if cur_depth == 0 or segs[0] in root_aliases:
        return segs, alias
    return [], None


def _resolve_root_aliases(lib_path: pathlib.Path, all_mods: Set[str]) -> Dict[str, str]:
    """Extract crate-root namespace aliases declared in lib.rs."""
    raw = lib_path.read_text(encoding="utf-8")
    code = strip_cfg_test_items(strip_comments_and_strings(raw))
    aliases: Dict[str, str] = {}
    for match in _USE_STMT_RE.finditer(code):
        for path in _expand_use_tree("", match.group(1)):
            if " as " not in path:
                continue
            segs, alias = _segments_for_depth(path, 0, {})
            if not alias:
                continue
            if not segs:
                aliases[alias] = _CRATE_ROOT_ALIAS
            elif segs[0] in all_mods:
                aliases[alias] = segs[0]
    return aliases


def _inline_mod_ranges(code: str) -> List[Tuple[int, int, int]]:
    """Return (start, end, extra_depth) spans for inline `mod name { ... }` blocks."""
    # Compute brace-depth transitions and identify inline module openings.
    starts: Dict[int, str] = {}
    for m in _INLINE_MOD_RE.finditer(code):
        brace_idx = m.end() - 1
        starts[brace_idx] = m.group(1)
    if not starts:
        return [(0, len(code), 0)]
    events: List[Tuple[int, int]] = []
    mod_stack: List[int] = []
    brace_depth = 0
    for idx, ch in enumerate(code):
        if ch == "{":
            brace_depth += 1
            if idx in starts:
                mod_stack.append(brace_depth)
                events.append((idx + 1, len(mod_stack)))
        elif ch == "}":
            if mod_stack and mod_stack[-1] == brace_depth:
                mod_stack.pop()
                events.append((idx, len(mod_stack)))
            if brace_depth > 0:
                brace_depth -= 1
    ranges: List[Tuple[int, int, int]] = []
    cur_pos = 0
    cur_depth = 0
    for pos, new_depth in events:
        if pos > cur_pos:
            ranges.append((cur_pos, pos, cur_depth))
        cur_pos = pos
        cur_depth = new_depth
    if cur_pos < len(code):
        ranges.append((cur_pos, len(code), cur_depth))
    return ranges


def _collect_code_targets(
    code: str,
    base_depth: int,
    all_mods: Set[str],
    root_aliases: Dict[str, str],
) -> Tuple[Set[str], bool]:
    """Extract referenced top-level modules from a single Rust source file."""
    targets: Set[str] = set()
    has_super_glob = False
    ranges = _inline_mod_ranges(code)
    for start, end, extra_depth in ranges:
        chunk = code[start:end]
        cur_depth = base_depth + extra_depth
        local_aliases: Dict[str, str] = {}
        chunk_has_super_glob = False
        chunk_has_crate_glob = False

        # 1. Expand all `use ...;` statements cleanly (handles grouped imports,
        # nested braces, `use super::{super::gateway::send};`, aliases, and globs).
        for match in _USE_STMT_RE.finditer(chunk):
            for flat in _expand_use_tree("", match.group(1)):
                stripped = flat.strip()
                if stripped == "super::*":
                    chunk_has_super_glob = True
                    if cur_depth == 1:
                        has_super_glob = True
                    continue
                if stripped == "crate::*" or (cur_depth == 0 and stripped == "self::*"):
                    chunk_has_crate_glob = True
                    continue
                segs, alias = _segments_for_depth(stripped, cur_depth, {})
                if alias:
                    if not segs:
                        # e.g. `use crate as root;` or `use super as root;` at depth 1
                        local_aliases[alias] = _CRATE_ROOT_ALIAS
                    elif segs[0] in all_mods:
                        local_aliases[alias] = segs[0]
                        targets.add(segs[0])
                elif segs and segs[0] in all_mods:
                    targets.add(segs[0])

        # 2. Scan inline path prefixes: `crate::foo`, `super::foo`, `super::super::foo`, etc.
        for match in _PATH_PREFIX_RE.finditer(chunk):
            prefix = re.sub(r"\s+", "", match.group(1))
            prefix_segs = prefix.split("::")
            is_crate_root = False
            if prefix_segs[0] == "crate":
                is_crate_root = True
            elif prefix_segs[0] == "self" and cur_depth == 0:
                is_crate_root = True
            elif all(p == "super" for p in prefix_segs) and len(prefix_segs) == cur_depth:
                is_crate_root = True
            if not is_crate_root:
                continue
            seg_match = _IDENT_RE.match(chunk[match.end() :])
            if seg_match:
                seg = seg_match.group(1)
                if seg in all_mods:
                    targets.add(seg)

        # 3. Resolve effective aliases (local + inherited root aliases when glob-imported).
        effective_aliases: Dict[str, str] = {}
        if chunk_has_crate_glob or (cur_depth == 1 and chunk_has_super_glob):
            effective_aliases.update(root_aliases)
            for seg in _UNQUALIFIED_MOD_PATH_RE.findall(chunk):
                if seg in all_mods:
                    targets.add(seg)
        effective_aliases.update(local_aliases)

        for alias_name, resolved in effective_aliases.items():
            alias_re = re.compile(
                r"(?<![A-Za-z0-9_:.]){0}\s*::\s*".format(re.escape(alias_name))
            )
            if resolved == _CRATE_ROOT_ALIAS:
                for am in alias_re.finditer(chunk):
                    seg_match = _IDENT_RE.match(chunk[am.end() :])
                    if seg_match and seg_match.group(1) in all_mods:
                        targets.add(seg_match.group(1))
            elif alias_re.search(chunk):
                targets.add(resolved)

    return targets, has_super_glob


def parse_lib_modules(lib_path: pathlib.Path) -> Tuple[Set[str], Set[str]]:
    """Return (all_top_modules, cfg_test_modules) declared in lib.rs."""
    raw = lib_path.read_text(encoding="utf-8")
    stripped = strip_comments_and_strings(raw)
    semi_mods = set(_MOD_SEMI_RE.findall(stripped))
    prod_stripped = strip_cfg_test_items(stripped)
    prod_mods = set(_MOD_DECL_RE.findall(prod_stripped))
    all_mods = semi_mods | prod_mods
    test_mods = all_mods - prod_mods
    return all_mods, test_mods


def _collect_production_module_files(
    src_root: pathlib.Path,
    mod_file: pathlib.Path,
    depth: int,
    visited: Set[pathlib.Path],
) -> List[Tuple[pathlib.Path, int]]:
    """Recursively follow production `mod` declarations from `mod_file`."""
    resolved = mod_file.resolve()
    if resolved in visited or not resolved.is_file():
        return []
    visited.add(resolved)
    result: List[Tuple[pathlib.Path, int]] = [(resolved, depth)]
    raw = resolved.read_text(encoding="utf-8")
    prod_with_strings = strip_cfg_test_items(_strip_comments_preserve_strings(raw))
    child_base = (
        resolved.parent
        if resolved.name == "mod.rs"
        else resolved.parent / resolved.stem
    )
    for path_override, child_name in _MOD_DECL_WITH_PATH_RE.findall(prod_with_strings):
        if path_override:
            candidate = resolved.parent / path_override
            if candidate.is_file():
                result.extend(
                    _collect_production_module_files(
                        src_root, candidate, depth + 1, visited
                    )
                )
            continue
        direct = child_base / "{0}.rs".format(child_name)
        nested = child_base / child_name / "mod.rs"
        if direct.is_file():
            result.extend(
                _collect_production_module_files(src_root, direct, depth + 1, visited)
            )
        elif nested.is_file():
            result.extend(
                _collect_production_module_files(src_root, nested, depth + 1, visited)
            )
    return result


def scan_module_edges(
    src_root: pathlib.Path,
    all_mods: Set[str],
    test_mods: Set[str],
) -> Tuple[Dict[str, Set[str]], int]:
    """Scan production files and return ({src_mod: {dst_mod, ...}}, super_glob_count)."""
    edges: Dict[str, Set[str]] = {}
    super_glob_count = 0
    root_aliases = _resolve_root_aliases(src_root / "lib.rs", all_mods)
    prod_mods = sorted(all_mods - test_mods)
    for mod in prod_mods:
        visited: Set[pathlib.Path] = set()
        files: List[Tuple[pathlib.Path, int]] = []
        mod_file = src_root / "{0}.rs".format(mod)
        mod_dir_rs = src_root / mod / "mod.rs"
        if mod_file.is_file():
            files.extend(_collect_production_module_files(src_root, mod_file, 1, visited))
        elif mod_dir_rs.is_file():
            files.extend(_collect_production_module_files(src_root, mod_dir_rs, 1, visited))
        mod_edges: Set[str] = set()
        for path, depth in files:
            raw = path.read_text(encoding="utf-8")
            code = strip_cfg_test_items(strip_comments_and_strings(raw))
            targets, has_super_glob = _collect_code_targets(
                code, depth, all_mods, root_aliases
            )
            if has_super_glob:
                super_glob_count += 1
            for target in targets:
                if target in all_mods and target != mod and target not in test_mods:
                    mod_edges.add(target)
        edges[mod] = mod_edges
    return edges, super_glob_count


def forbidden_edges(
    edges: Dict[str, Set[str]],
    module_layers: Dict[str, str],
) -> Set[Tuple[str, str]]:
    """Return all (src, dst) edges that violate core->adapter or adapter->adapter."""
    violations: Set[Tuple[str, str]] = set()
    for src, targets in edges.items():
        src_layer = module_layers.get(src)
        if src_layer not in ("core", "adapter"):
            continue
        for dst in targets:
            dst_layer = module_layers.get(dst)
            if src_layer == "core" and dst_layer == "adapter":
                violations.add((src, dst))
            elif src_layer == "adapter" and dst_layer == "adapter":
                violations.add((src, dst))
    return violations


def layer_violations(
    src_root: pathlib.Path = SERVER_SRC,
    module_layers: Optional[Dict[str, str]] = None,
    declared_exceptions: Optional[FrozenSet[Tuple[str, str]]] = None,
    check_stale: bool = True,
) -> List[str]:
    """Return explicit layer boundary violation messages."""
    layers = MODULE_LAYERS if module_layers is None else module_layers
    exceptions = DECLARED_EXCEPTIONS if declared_exceptions is None else declared_exceptions
    problems: List[str] = []

    for mod, layer in sorted(layers.items()):
        if layer not in VALID_LAYERS:
            problems.append("invalid layer {0!r} for module {1}".format(layer, mod))

    for src, dst in sorted(exceptions):
        if "*" in src or "*" in dst:
            problems.append(
                "wildcard exception ({0}, {1}) is forbidden".format(src, dst)
            )

    all_mods, test_mods = parse_lib_modules(src_root / "lib.rs")
    for mod in sorted(all_mods):
        if mod not in layers:
            problems.append(
                "{0}: top-level module needs an explicit layer assignment".format(mod)
            )

    edges, _ = scan_module_edges(src_root, all_mods, test_mods)
    actual_forbidden = forbidden_edges(edges, layers)

    for src, dst in sorted(actual_forbidden - exceptions):
        problems.append(
            "undeclared {0} -> {1} edge: {2} -> {3}".format(
                layers[src], layers[dst], src, dst
            )
        )

    if check_stale:
        for src, dst in sorted(exceptions - actual_forbidden):
            problems.append(
                "stale declared exception: {0} -> {1} (remove it from DECLARED_EXCEPTIONS)".format(
                    src, dst
                )
            )

    return problems


def main(argv: Optional[List[str]] = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if "--print-edges" in args:
        all_mods, test_mods = parse_lib_modules(SERVER_SRC / "lib.rs")
        edges, super_glob_count = scan_module_edges(SERVER_SRC, all_mods, test_mods)
        bad = forbidden_edges(edges, MODULE_LAYERS)
        print("top_mods={0} test_mods={1} super_glob_prod_files={2}".format(
            len(all_mods), len(test_mods), super_glob_count
        ))
        print("forbidden_edges={0}".format(len(bad)))
        for src, dst in sorted(bad):
            print("    ({0!r}, {1!r}),  # {2} -> {3}".format(
                src, dst, MODULE_LAYERS[src], MODULE_LAYERS[dst]
            ))
        return 0

    problems = layer_violations()
    if problems:
        for problem in problems:
            print("server layer boundary: {0}".format(problem), file=sys.stderr)
        return 1
    print(
        "server layer boundaries: ok ({0} modules, {1} declared baseline exceptions)".format(
            len(MODULE_LAYERS), len(DECLARED_EXCEPTIONS)
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
