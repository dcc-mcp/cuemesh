#!/usr/bin/env python3
"""Enforce the in-process scheduling boundaries declared in server_layers.toml.

This is a source-level guard for Rust paths, not a compiler. Scan all platform
branches, including paths in macro arguments, without compiling the server.
"""
from __future__ import annotations

import pathlib
import re
import sys
import tomllib
from collections import defaultdict
from typing import NamedTuple

HERE = pathlib.Path(__file__).resolve().parent
SERVER = HERE.parent / "crates" / "cuemesh-server" / "src"
POLICY = HERE / "server_layers.toml"

# A few implementations still live in lib.rs or are exposed on AppState.
# Guard these names as well as module paths until they have their own modules.
CONCRETE = {
    "AcpProcess": "stdio",
    "prompt_acp_session": "stdio",
    "is_claude_cli": "claude",
    "claude_replay": "claude",
    "DccMcpAdapter": "dcc",
    "dcc_mcp_adapter": "dcc",
    "dcc_buddy": "dcc_buddy",
    "BuddyHost": "dcc_buddy",
    "GenericAdapter": "generic",
    "generic_adapter": "generic",
    "MonicaAdapter": "monica",
    "monica_adapter": "monica",
    "codex_catalogs": "codex",
    "runtime_mcp": "runtime_mcp",
    "codex_warm": "codex",
    "wecom_connections": "wecom",
    "send_feishu_reply": "feishu",
}
SELECTORS = {"AgentType", "agent_type", "channel_type"}
# Omit literals, comments and lifetimes. Count newlines in skipped text so the
# diagnostics still point to the original use site. Block comments can nest.
TOKEN = re.compile(
    r'//[^\n]*|/\*|(?:b|c)?r(?P<hash>#*)".*?"(?P=hash)|'
    r'''[bc]?"(?:[^"\\]|\\.)*"|b?'(?:[^'\\]|\\(?:x..|u\{[^}]*\}|.))'|'''
    r"'[a-zA-Z_]\w*|(?:r#)?\w+|::|[^\s]",
    re.DOTALL,
)
COMMENT = re.compile(r"/\*|\*/")


def tokens(source: str) -> list[tuple[str, int]]:
    result = []
    pos, line = 0, 1
    while match := TOKEN.search(source, pos):
        text = match[0]
        start = line + source.count("\n", pos, match.start())
        end = match.end()
        if text == "/*":
            depth = 1
            for marker in COMMENT.finditer(source, end):
                depth += 1 if marker[0] == "/*" else -1
                if not depth:
                    end = marker.end()
                    break
            else:
                raise ValueError(f"unclosed block comment at line {start}")
        elif not (text.startswith("//") or '"' in text or "'" in text):
            result.append((text.removeprefix("r#"), start))
        line = start + source.count("\n", match.start(), end)
        pos = end
    return result


class Reference(NamedTuple):
    path: tuple[str, ...]
    line: int
    alias: str | None = None


def imports(items: list[tuple[str, int]]) -> list[Reference]:
    """Flatten Rust use trees, including nested braces, self and aliases."""
    refs, stack, path = [], [], []
    alias = None
    for i, (word, line) in enumerate(items):
        if word == "{":
            stack.append(path)
            path = []
        elif word in (",", "}", ";"):
            if path:
                parts = [name for group in stack for name in group] + path
                if len(parts) > 1 and parts[-1] == "self":
                    parts.pop()
                refs.append(Reference(tuple(parts), items[i - 1][1], alias or parts[-1]))
            path, alias = [], None
            if word == "}":
                stack.pop()
        elif word == "as":
            alias = items[i + 1][0]
        elif word != "::" and alias is None:
            path.append(word)
    return refs


def closing_brace(words: list[str], start: int) -> int:
    depth = 1
    for i in range(start + 1, len(words)):
        if words[i] == "{":
            depth += 1
        elif words[i] == "}":
            depth -= 1
            if not depth:
                return i
    raise ValueError("unclosed module")


def scan(module, items, modules, declarations):
    refs = modules[module] = []
    words = [item[0] for item in items]
    i = 0
    while i < len(items):
        word, line = items[i]
        if word == "#" and words[i:i + 7] == ["#", "[", "cfg", "(", "test", ")", "]"]:
            # Only skip test-only module bodies. Other cfg branches are checked
            # even when the current host would not build them.
            j = i + 7
            while j < len(words) and words[j] == "#":
                j = words.index("]", j) + 1
            if words[j:j + 1] == ["pub"]:
                j += 1
                if words[j:j + 1] == ["("]:
                    j = words.index(")", j) + 1
            if words[j:j + 1] == ["mod"]:
                i = closing_brace(words, j + 2) + 1 if words[j + 2] == "{" else j + 3
                continue
        if word == "mod" and words[i + 2:i + 3] in (["{"], [";"]):
            child = module + (words[i + 1],)
            declarations.add(child)
            refs.append(Reference(("self", words[i + 1]), line))
            if words[i + 2] == "{":
                end = closing_brace(words, i + 2)
                scan(child, items[i + 3:end], modules, declarations)
                i = end + 1
            else:
                i += 3
            continue
        if word == "use":
            end = words.index(";", i)
            refs.extend(imports(items[i + 1:end + 1]))
            i = end + 1
            continue
        if word.isidentifier():
            j = i + 1
            while j + 1 < len(words) and words[j] == "::" and words[j + 1].isidentifier():
                j += 2
            if j > i + 1 or word in CONCRETE or word in SELECTORS:
                refs.append(Reference(tuple(words[i:j:2]), line))
            i = j
        else:
            i += 1


def qualify(module, path, modules):
    """Resolve crate, repeated super, self and local/sibling paths."""
    if path[0] == "crate":
        return path[1:]
    if path[0] == "self":
        return module + path[1:]
    if path[0] == "super":
        while path and path[0] == "super":
            module, path = module[:-1], path[1:]
        return module + path
    for size in range(len(module), 0, -1):
        prefix = module[:size]
        if prefix + path[:1] in modules:
            return prefix + path
    return path


def alias_chain(path, aliases):
    """Inspect both the named path and its destination through re-exports."""
    seen = set()
    while path:
        yield path
        for size in range(len(path), 0, -1):
            key = path[:size]
            if key in aliases:
                if key in seen:
                    return
                seen.add(key)
                path = aliases[key] + path[size:]
                break
        else:
            return


def display(path: tuple[str, ...]) -> str:
    return "::".join(path) or "lib"


def forbidden_target(layer: str, path: tuple[str, ...], owners: dict[str, str]) -> str | None:
    if layer == "core" and SELECTORS.intersection(path):
        return display(path)
    if layer == "core" and path[-2:] == ("ServerError", "ModelApi"):
        return "ServerError::ModelApi"
    if path[0] == "scheduling_host":
        return "scheduling_host"
    # The Mesh controller is assembly for explicit owner requests. Prompt
    # workers must not enter that dispatch path through its public re-exports.
    if layer == "core" and path[0] == "execution_nodes":
        return "execution_nodes"
    for word in path:
        if word in CONCRETE and CONCRETE[word] != layer:
            return word
    if path[0] == "cuemesh_adapters":
        family = {
            "openmausbot": "openmausbot",
            "local_host_pid": "dcc",
            "MAX_DCC_SKILL_NAME_LEN": "dcc",
            "DccMcpAdapter": "dcc",
            "GenericAdapter": "generic",
            "MonicaAdapter": "monica",
        }.get(path[1] if len(path) > 1 else "")
        if layer != family:
            return display(path)
    if layer == "core":
        # Qualified paths may retain a crate/super prefix. Inspect every
        # resolved component so a core import of an adapter root is blocked
        # even when the module was reached through a re-export.
        for component in path:
            owner = owners.get(component)
            if owner not in (None, "core", "assembly"):
                return component
    for size in range(1, len(path) + 1):
        name = display(path[:size])
        owner = owners.get(name)
        if owner and owner not in ("core", "assembly", layer):
            return name
    return None


def violations(modules, owners):
    aliases = {}
    adapter_parents = {
        tuple(name.split("::")[:-1])
        for name, owner in owners.items()
        if owner not in ("core", "assembly")
    }
    for module, refs in modules.items():
        for ref in refs:
            if ref.alias and ref.alias not in ("*", "_"):
                aliases[module + (ref.alias,)] = qualify(module, ref.path, modules)
    edges = defaultdict(list)
    for module, refs in modules.items():
        layer = owners.get(display(module))
        if not layer or layer == "assembly":
            continue
        for ref in refs:
            raw = ref.path
            if not ref.alias and module + raw[:1] in aliases:
                path = module + raw
            else:
                path = qualify(module, raw, modules)
            for candidate in alias_chain(path, aliases):
                if candidate[-1] == "*" and (
                    (len(raw) > 1 and raw[-2] in {"super", "crate"})
                    or (candidate[:-1] in adapter_parents
                        and owners.get(display(candidate[:-1])) in {"assembly", "core"})
                ):
                    target = display(raw)
                else:
                    target = forbidden_target(layer, candidate, owners)
                if target:
                    edges[f"{display(module)} -> {target}"].append(ref.line)
                    break
    return edges


def boundary_violations(root: pathlib.Path, policy: dict) -> list[str]:
    problems = []
    owners = {}
    for layer in ("core", "assembly"):
        if layer in policy["adapters"]:
            problems.append(f"{layer}: reserved layer name")
    for layer, names in [
        ("core", policy["core"]), ("assembly", policy["assembly"]), *policy["adapters"].items()
    ]:
        for name in names:
            if name in owners:
                problems.append(f"{name}: multiple layer assignments")
            owners[name] = layer

    modules, declarations = {}, set()
    for file in sorted(root.rglob("*.rs")):
        parts = file.relative_to(root).with_suffix("").parts
        if parts == ("lib",) or parts[-1] == "mod":
            parts = parts[:-1]
        try:
            scan(parts, tokens(file.read_text(encoding="utf-8")), modules, declarations)
        except (IndexError, ValueError) as error:
            problems.append(f"{file}: could not scan Rust source ({error})")
    actual = {display(module) for module in set(modules) | declarations}
    for name in sorted(actual - owners.keys()):
        problems.append(f"{name}: unassigned module, add it to {POLICY.name}")
    for name in sorted(owners.keys() - actual):
        problems.append(f"{name}: stale layer assignment")

    edges = violations(modules, owners)
    exceptions = policy.get("exceptions", {})
    for edge, rule in exceptions.items():
        if (
            not rule.get("reason", "").strip()
            or type(rule.get("count")) is not int
            or rule["count"] < 1
        ):
            problems.append(f"{edge}: exception requires a reason and a positive count")
        elif len(edges.get(edge, [])) < rule["count"]:
            problems.append(f"{edge}: stale exception, reduce or remove it")
    for edge, lines in sorted(edges.items()):
        limit = exceptions.get(edge, {}).get("count", 0)
        if type(limit) is not int or len(lines) > limit:
            problems.append(f"{edge}: forbidden dependency at line(s) {', '.join(map(str, lines))}")
    return problems


def main() -> int:
    policy = tomllib.loads(POLICY.read_text(encoding="utf-8"))
    problems = boundary_violations(SERVER, policy)
    if problems:
        for problem in problems:
            print(f"server layer: {problem}", file=sys.stderr)
        return 1
    print(f"server layers: ok ({len(policy.get('exceptions', {}))} recorded exceptions)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
