#!/usr/bin/env python3
"""Resolve `.claude/instruction-routes.json` — the ONE routing table for
conditionally-loaded agent instructions.

Why this module exists
----------------------
A conditionally-loaded rule needs two independent triggers, because neither
mechanism alone covers how agents actually reach a file (measured 2026-09-04):

    trigger                         path-scoped rule fires?
    Read / Edit on a matching file  yes
    Grep over the matching dir      NO
    `cat` / `sed` via Bash          NO

This machine runs auto mode, whose standing instruction is to read files with
`cat`/`head`/`sed` rather than the Read tool. A design resting on `paths:`
frontmatter alone would therefore look correct and be dead in the dominant
working mode. So the rule frontmatter covers the tool path and
`.claude/hooks/context-router.sh` covers the Bash path.

Both read THIS table. The org has been bitten before by a classification kept
in two places (`TREE_FREE_CLASSES`, `list_lanes()`): duplicated tables drift
silently because both copies still "work". `--stamp` writes the frontmatter
from the table; `--check` fails when they disagree.

Usage
-----
    python3 scripts/instruction_routes.py --check    # CI gate
    python3 scripts/instruction_routes.py --stamp    # write frontmatter from table
    python3 scripts/instruction_routes.py --match <path-or-pattern>   # Read/Edit/Grep/Glob subject
    python3 scripts/instruction_routes.py --match-bash <command>      # Bash `command` subject
    python3 scripts/instruction_routes.py --match-content -   # Write/Edit TEXT on stdin

Portable kit (ORG-PLAN-331 C11)
-------------------------------
This file and `.claude/hooks/context-router.sh` are copied BYTE-FOR-BYTE into
every governed repo that uses path-scoped rules (`render-org-core.py`), and into
the scaffold templates. Nothing here may name stromy-org: the repo is wherever
this file sits (`scripts/..`), and each repo owns its own
`.claude/instruction-routes.json` and `.claude/rules/`. Edit the canonical copy
in stromy-org/scripts/ and re-render; never edit a satellite's copy.

A route may carry three kinds of selector:

    paths     globs, stamped into the rule's `paths:` frontmatter and matched
              against tool paths and Bash path tokens
    commands  regexes over the Bash command text
    content   regexes over the TEXT a Write/Edit is about to put in a file;
              how a new Google Cloud import in `agents/runner.py` reaches the
              Cloud procedure when neither the path nor a command names it

A route may also carry `operations` (ORG-PLAN-482 C3): the subset of `read`,
`write` and `execute` its PATH selectors fire on. Consuming a skill and
authoring it are different operations, so an authoring-only procedure is
scoped to `["write"]` and a read-only `cat`, `sed -n`, `grep` or Read of the
file no longer injects it. Rules:

    - an absent `operations` field means every operation (the old table shape,
      so a satellite on an older table behaves exactly as before);
    - a shell segment whose intent is not a KNOWN read is `unknown`, and an
      unknown segment fires write-scoped routes too: unknown is never guessed
      read-only;
    - `commands` regexes are execute triggers and fire whatever the scope;
    - a write-scoped rule's frontmatter is stamped with a sentinel glob that
      matches nothing, so Claude's native loader stops injecting it on every
      Read while the router delivers it on Edit/Write and mutating shell calls.

Agents that run no Claude hook (Codex, Gemini, Copilot, cloud) read the
`## Route index` block this script renders into AGENTS.md between
`<!-- route-index:start -->` and `<!-- route-index:end -->` markers.

`--match` and `--match-bash` are deliberately different precision levels (ORG-PLAN-331
C8). A Read/Edit/Grep/Glob call's `file_path`/`path`/`pattern` is a structured argument
the tool is unambiguously about to touch — whether or not it exists yet (a Write creates
a file that cannot exist beforehand) — so `--match` keeps the plain path-token match.
Bash `command` text has no such guarantee: a path-shaped token can be a `cd` destination
never touched again, a fragment of a quoted interpreter program, a heredoc body, or a
bare mention, and firing on all of them injected the wrong rule three times in one
session (Progress Log, 2026-09-24). `--match-bash` is the stricter reading described on
`bash_path_tokens()` below.
"""

from __future__ import annotations

import argparse
import fnmatch
import json
import os
import re
import shlex
import sys
from pathlib import Path

#: CI_INPUTS — the routing table and the rule files it stamps and checks.
#: Verified by scripts/audit-ci-trigger-coverage.py.
CI_INPUTS: tuple[str, ...] = (
    ".claude/instruction-routes.json", ".claude/rules/**", ".claude/hooks/lib.sh",
)

#: Bumped when the portable kit (this file + context-router.sh) changes shape.
PORTABLE_KIT_VERSION = 4  # 4: delivery tiers (full|stub), --tiers/--render, call-wide byte cap
# (3: --skip-native and the router's operator line, ORG-PLAN-482 C4)

#: The operations a route's path selectors can be scoped to (ORG-PLAN-482 C3).
OPERATIONS: tuple[str, ...] = ("read", "write", "execute")
#: Frontmatter glob for a write-scoped rule: matches no file, so the native
#: Read/Edit loader never injects it; the router owns its delivery.
ROUTER_ONLY_PREFIX = ".claude/.router-only/"

REPO = Path(__file__).resolve().parent.parent
TABLE = REPO / ".claude" / "instruction-routes.json"
RULES = REPO / ".claude" / "rules"
AGENTS = REPO / "AGENTS.md"
INDEX_START = "<!-- route-index:start -->"
INDEX_END = "<!-- route-index:end -->"

FRONTMATTER = re.compile(r"\A---\n(.*?)\n---\n", re.DOTALL)


def load() -> list[dict]:
    if not TABLE.exists():
        return []
    data = json.loads(TABLE.read_text())
    if data.get("version") != 1:
        raise SystemExit(f"{TABLE}: unsupported version {data.get('version')!r}")
    return data.get("routes", [])


def rule_path(route: dict) -> Path:
    return RULES / route["rule"]


def declared_paths(route: dict) -> list[str]:
    """The globs the table routes on (router matching)."""
    return list(route.get("paths", []))


def route_operations(route: dict) -> tuple[str, ...]:
    """The operations a route's path selectors fire on; absent = all."""
    return tuple(route.get("operations") or OPERATIONS)


def write_only(route: dict) -> bool:
    return route_operations(route) == ("write",)


def frontmatter_globs(route: dict) -> list[str]:
    """The globs a rule's frontmatter should carry: the table's paths, or the
    router-only sentinel for a write-scoped rule (native Read must not load it)."""
    if write_only(route):
        return [ROUTER_ONLY_PREFIX + route["rule"]]
    return declared_paths(route)


def native_covers(route: dict) -> bool:
    """Whether Claude's own `paths:` frontmatter loads this rule on a matching
    Read/Edit/Write: true for every path route except the write-scoped ones,
    whose frontmatter is the router-only sentinel (ORG-PLAN-482 C4)."""
    return bool(declared_paths(route)) and not write_only(route)


def allows(route: dict, operation: str) -> bool:
    """Does a path selector of this route fire for this operation? `unknown`
    counts as a possible write, never as a read."""
    ops = route_operations(route)
    if operation == "unknown":
        return "write" in ops or "execute" in ops
    return operation in ops


def frontmatter_paths(text: str) -> list[str] | None:
    """Parse `paths:` out of a rule file. None = no frontmatter at all."""
    m = FRONTMATTER.match(text)
    if not m:
        return None
    out: list[str] = []
    in_paths = False
    for line in m.group(1).splitlines():
        if re.match(r"^paths:\s*$", line):
            in_paths = True
            continue
        if in_paths:
            mm = re.match(r'^\s*-\s*"?([^"]+)"?\s*$', line)
            if mm:
                out.append(mm.group(1))
                continue
            if line.strip() and not line.startswith((" ", "\t", "-")):
                in_paths = False
    return out


def stamp(route: dict) -> bool:
    """Rewrite a rule file's frontmatter from the table. True if changed."""
    p = rule_path(route)
    if not p.exists():
        return False
    text = p.read_text()
    body = FRONTMATTER.sub("", text, count=1)
    globs = "\n".join(f'  - "{g}"' for g in frontmatter_globs(route))
    new = f"---\npaths:\n{globs}\n---\n{body.lstrip()}"
    if new != text:
        p.write_text(new)
        return True
    return False


# A subject (a file path, or a whole shell command) is split into the tokens
# that could name a file. Shell punctuation, quotes and `=` separate them, so
# `--file=terraform/x` and `"clients/a b"` still yield a path-shaped token.
_TOKEN = re.compile(r"[^\s\"'=()<>|;&,`]+")
# Another lane's tree: its paths are repo paths once this prefix is removed.
_LANE_PREFIX = re.compile(r"^\.claude/(?:worktrees|lanes)/[^/]+/")


def _repo_roots() -> list[str]:
    """This checkout, plus the default checkout when this one is a lane."""
    roots = {REPO.as_posix()}
    for marker in ("/.claude/worktrees/", "/.claude/lanes/"):
        if marker in REPO.as_posix():
            roots.add(REPO.as_posix().split(marker, 1)[0])
    return sorted(roots, key=len, reverse=True)


def _abs_to_repo_token(abs_path: str) -> str | None:
    """An absolute filesystem path -> its repo-relative token, or None when it
    is outside every known repo root (this checkout, and the default checkout
    when this one is a worktree/lane). Shared by both matchers below.
    """
    roots = _repo_roots()
    # A symlinked spelling (macOS /var -> /private/var) names the same file,
    # so try the canonical path when the literal one misses.
    for spelling in dict.fromkeys((abs_path, os.path.realpath(abs_path))):
        root = next(
            (r for r in roots if spelling == r or spelling.startswith(r + "/")),
            None,
        )
        if root is not None:
            token = spelling[len(root) + 1 :]
            return _LANE_PREFIX.sub("", token.removeprefix("./")) or "."
    return None


def path_tokens(subject: str) -> list[str]:
    """The repo-relative paths a subject names.

    Precision matters as much as recall: a router that fires on "echo all MCPs
    today" or on `~/.claude/projects/x/MEMORY.md` injects a rule nobody asked
    for, and an over-firing loader gets disabled within a week. So a token is a
    repo path only when it is relative, or absolute under this repository.
    Home-relative and foreign absolute paths never are.

    This is the match used for a tool's own structured path argument
    (Read/Edit `file_path`, Grep/Glob `path`/`pattern`) — the tool is
    unambiguously about to touch that path, whether or not it exists yet, so
    no existence or verb-operand test applies here. `bash_path_tokens()`
    below is the stricter reading for free-form Bash `command` text.
    """
    out: list[str] = []
    for token in _TOKEN.findall(subject):
        if token.startswith("~"):
            continue
        if token.startswith("/"):
            resolved = _abs_to_repo_token(token)
            if resolved is None:
                continue
            out.append(resolved)
            continue
        token = _LANE_PREFIX.sub("", token.removeprefix("./"))
        if token:
            out.append(token)
    return out


# ---- Bash-path precision (ORG-PLAN-331 C8) --------------------------------
#
# A command-text token counts as a subject only if it (a) resolves, after
# `cd` tracking, to a path that EXISTS inside the session's own repo
# toplevel, or (b) is the operand of a file-mutating verb — where existence
# is not required, since a formatter, `git add` or `sed -i` can legitimately
# target a path about to be created or a submodule not checked out locally.
# Even then the path must resolve inside the repo toplevel: a formatter
# invoked on `/private/tmp/x.py` must not load a repo rule. A bare `cd <dir>`
# never names a subject on its own — it only moves the tracked `cwd`.
_MUTATING_BARE_VERBS = {"tee", "mv", "cp", "rm"}
# "such as" in the plan text — representative, not exhaustive.
_FORMATTER_TOOLS = {
    "ruff", "black", "prettier", "eslint", "isort", "mypy", "pyright",
    "flake8", "yapf", "autopep8", "stylelint", "rustfmt", "gofmt",
}
_CD_VERBS = {"cd", "pushd"}
_CONTROL_SPLIT = re.compile(r"&&|\|\||[;\n|]")
_HEREDOC_START = re.compile(r"<<-?\s*(['\"]?)(\w+)\1")
_QUOTED_PROGRAM = re.compile(
    r"\b(?:python3?|node|ruby|perl)\b[^\n]*?\s-[ce]\s+(['\"])(.*?)\1",
    re.DOTALL,
)


def _strip_opaque(command: str) -> str:
    """Remove heredoc bodies and quoted `-c`/`-e` interpreter program text.

    Neither is Bash path syntax: a heredoc body is program input and a quoted
    `-c`/`-e` argument is a whole other language's source. A path-shaped
    string living inside either (a Python glob literal, a printed filename)
    is not a shell path argument and must never become a subject.
    """
    lines = command.split("\n")
    out: list[str] = []
    i = 0
    while i < len(lines):
        m = _HEREDOC_START.search(lines[i])
        if m:
            out.append(lines[i][: m.start()])
            delim = m.group(2)
            i += 1
            while i < len(lines) and lines[i].strip() != delim:
                i += 1
            i += 1  # consume the delimiter line itself, if found
            continue
        out.append(lines[i])
        i += 1
    stripped = "\n".join(out)
    return _QUOTED_PROGRAM.sub(lambda m: m.group(0)[: m.start(2) - m.start(0)], stripped)


def _segment_is_mutating(tokens: list[str], raw_segment: str) -> bool:
    """Is this command segment a file-mutating invocation per C8's list?"""
    tokset = set(tokens)
    if tokset & _MUTATING_BARE_VERBS or tokset & _FORMATTER_TOOLS:
        return True
    if "sed" in tokset and any(t == "-i" or t.startswith("-i") for t in tokens):
        return True
    if "git" in tokset and tokset & {"add", "rm", "mv"}:
        return True
    return _redirect_writes_file(raw_segment)


# A redirect writes a file unless its target is a null/std device or another
# fd (ORG-PLAN-514 C3). `2>/dev/null` on a read-only `grep` used to classify
# it as a write and load authoring rules into a read-only command.
_QUOTED = re.compile(r"'[^']*'|\"(?:[^\"\\]|\\.)*\"")
_REDIRECT_OP = re.compile(r"(?:\d+|&)?(>>?|>\|)(&?)[ \t]*([^\s;|&<>()]*)")
_NON_FILE_TARGETS = frozenset({"/dev/null", "/dev/stdout", "/dev/stderr", "/dev/tty"})
# A quoted `>` is program text for these verbs (a shell string, an awk `print >`),
# so it stays a conservative write.
_PROGRAM_VERBS = frozenset({
    "bash", "sh", "zsh", "dash", "ksh", "eval", "ssh", "xargs", "awk", "gawk", "sed",
    "perl", "python", "python3", "node", "ruby",
})


def _redirect_writes_file(raw_segment: str) -> bool:
    """Does this segment redirect output into a FILE (not a device or an fd)?

    Null/fd redirects never make a segment mutating on their own; they also never
    override a mutating verb (checked before this). Quoted text is data for
    ordinary verbs (`echo '>'`), but program text for a shell verb, which stays a
    write. A dynamic or empty target (`> "$f"`, `>$(…)`) is a write.
    """
    words = raw_segment.split()
    verb = os.path.basename(words[0].strip("\"'")) if words else ""
    if verb in _PROGRAM_VERBS and any(">" in q for q in _QUOTED.findall(raw_segment)):
        return True
    unquoted = _QUOTED.sub("Q", raw_segment)
    # A quoted redirect TARGET (`> "out.txt"`) was replaced by Q: still a file.
    for m in _REDIRECT_OP.finditer(unquoted):
        dup, target = m.group(2), m.group(3)
        if dup:  # `2>&1`, `>&2`, `>&-`: fd duplication or close
            if re.fullmatch(r"\d+|-", target):
                continue
            return True  # `>&file` is bash for "stdout+stderr to file"
        if target in _NON_FILE_TARGETS or re.fullmatch(r"/dev/fd/\d+", target):
            continue
        return True  # a path, an empty/dynamic target, or a quoted placeholder
    return False


# Verbs whose segment only READS what it names (ORG-PLAN-482 C3). A segment is
# `read` only when its verb is here and nothing in it mutates; anything else is
# `write` (a mutating verb or redirect) or `unknown`. The list is deliberately
# closed: a verb missing from it costs an extra rule load, never a missed one.
_READ_VERBS = {
    "cat", "head", "tail", "grep", "egrep", "fgrep", "rg", "ls", "wc", "test", "[", "[[",
    "stat", "file", "less", "more", "du", "diff", "cmp", "echo", "printf", "jq", "sort",
    "uniq", "cut", "nl", "basename", "dirname", "realpath", "readlink", "tree", "shasum",
    "sha256sum", "md5", "find", "sed", "awk", "for",
}
_GIT_READ = {
    "log", "show", "diff", "status", "ls-files", "grep", "blame", "rev-parse", "cat-file",
    "ls-tree",
}
_SHELL_KEYWORDS = {
    "do", "then", "else", "elif", "if", "while", "until", "!", "time", "{", "}", "(", ")",
    "done", "fi",
}
_FIND_ACTIONS = {"-delete", "-exec", "-execdir", "-ok", "-okdir", "-fprint", "-fls"}

# Attribution needs a proof, whereas routing deliberately over-selects. Emit
# this stricter subset into lib.sh so the hook's existing jq parse can reuse
# it without starting this interpreter again. Shell expansion, opaque programs
# and unrecognised syntax always retain the ownership/status path.
_PROVEN_READ_VERBS = sorted(
    _READ_VERBS - {"awk", "for", "sed", "less", "more", "file", "printf"} | _CD_VERBS)
_READ_FILE = r"[A-Za-z0-9_./:,\]+=@%#][A-Za-z0-9_./:,\]+=@%#-]*"
# Long options permit utility-specific abbreviations; combined short -o/-O
# options can also write. Keep that syntax unknown rather than maintaining an
# incomplete deny list. Plain paths and a limited short-option alphabet remain.
_READ_LITERAL = "(?:" + _READ_FILE + "|'" + _READ_FILE + "'|\"" + _READ_FILE + "\")"
_READ_ARG = ("(?:" + _READ_LITERAL
             + r"|-{1,2}|-[A-NP-Za-np-z0-9_./:,\]+=@%#][A-NP-Za-np-z0-9_./:,\]+=@%#-]*)")
_READ_SIMPLE = "(?:" + "|".join(re.escape(v) for v in _PROVEN_READ_VERBS) + ")"
_READ_SED = r"sed[ \t]+-n[ \t]+['\"]?[0-9]+(?:,[0-9]+)?p['\"]?(?:[ \t]+" + _READ_FILE + ")*"
# Sed gets filenames only after its one proven print program: an extra -e,
# -f or in-place option can write even when that first program only reads.
# Git's configurable external helpers and assigning builtins retain the full
# ownership path. Routing's broader read classification above is unchanged.
_READ_PART = "(?:" + _READ_SIMPLE + "(?:[ \t]+" + _READ_ARG + ")*|" + _READ_SED + ")[ \t]*"
PROVEN_READ_RE = (r"^[ \t]*" + _READ_PART + r"(?:(?:&&|\|\||[;|\n])[ \t]*" + _READ_PART
                  + r")*;?[ \t\n]*$")
PROVEN_READ_UNSAFE_RE = (
    r"(?:^|[ \t])(?:-o[^ \t]*|-O[^ \t]*|--output[^ \t]*|--pre[^ \t]*|--hostname-bin[^ \t]*"
    r"|--open-files-in-pager[^ \t]*|--compress-program[^ \t]*|--filters|--ext-diff"
    r"|--textconv|-delete|-exec[^ \t]*|-ok[^ \t]*|-fprint[^ \t]*|-fprintf|-fls)(?:[ \t]|$)")
_ATTR_START = "# attribution-classifier:start GENERATED by instruction_routes.py"
_ATTR_END = "# attribution-classifier:end"


def proven_read(command: str) -> bool:
    """A conservative subset of C3 reads; unknown means preserve attribution."""
    return bool(re.fullmatch(PROVEN_READ_RE, command)
                and not re.search(PROVEN_READ_UNSAFE_RE, command))


def attribution_classifier(*, write: bool = False) -> str | None:
    path = REPO / ".claude/hooks/lib.sh"
    if not path.is_file() or _ATTR_START not in path.read_text():
        return None  # older satellite kits do not consume this optional seam
    text = path.read_text()
    start, end = text.index(_ATTR_START), text.index(_ATTR_END) + len(_ATTR_END)
    body = (_ATTR_START + "\nATTRIBUTION_READ_RE=" + shlex.quote(PROVEN_READ_RE)
            + "\nATTRIBUTION_UNSAFE_RE=" + shlex.quote(PROVEN_READ_UNSAFE_RE) + "\n" + _ATTR_END)
    updated = text[:start] + body + text[end:]
    if updated == text:
        return None
    if write:
        path.write_text(updated)
        return None
    return "lib.sh: attribution classifier is stale (run --stamp-attribution-classifier)"


def classify_segment(tokens: list[str], raw_segment: str) -> str:
    """`read`, `write` or `unknown` for one shell segment."""
    if _segment_is_mutating(tokens, raw_segment):
        return "write"
    words = [w for w in raw_segment.split() if w]
    while words and (words[0] in _SHELL_KEYWORDS
                     or ("=" in words[0] and not words[0].startswith(("-", "/")))):
        words.pop(0)
    if not words:
        return "read"
    verb = os.path.basename(words[0].strip("\"'"))
    if verb == "git":
        sub = next((w for w in words[1:] if not w.startswith("-") and not w.startswith("/")
                    and words[words.index(w) - 1] not in ("-C", "-c")), "")
        return "read" if sub in _GIT_READ else "unknown"
    if verb not in _READ_VERBS:
        return "unknown"
    if verb == "sed" and "-n" not in words:
        return "unknown"
    if verb == "find" and _FIND_ACTIONS & set(words):
        return "unknown"
    return "read"


def bash_path_tokens(command: str) -> list[str]:
    """The repo-relative paths a Bash COMMAND names as real subjects.

    See the module docstring and the block comment above for why this is
    stricter than `path_tokens()`.
    """
    return [token for token, _op in bash_path_subjects(command)]


def bash_path_subjects(command: str) -> list[tuple[str, str]]:
    """(repo-relative path, operation) for each real subject of a command."""
    return [(t, op) for t, op, _probe in bash_path_subjects_ex(command)]


# A segment that only ASKS: it names a read-only flag or subcommand and no
# mutating one. Never a licence to skip a rule (the operation stays `unknown`,
# so a write-scoped route still fires); it only lets a route that opted in
# deliver a compact stub instead of its full body. The list is closed and the
# default is the full body, so a word missing here costs bytes, never safety.
_PROBE_ARGS = {
    "--help", "-h", "--version", "--check", "--dry-run", "--list", "--status",
    "status", "list", "view", "show", "report", "explain", "ready", "remaining",
    "reset-in", "context-status", "census", "waiting", "map", "health",
}
_PROBE_BLOCKERS = {
    "--apply", "--write", "--force", "--fix", "--stamp", "--act", "--execute", "--yes",
    "--resume", "--integrate", "--push", "--emit-template", "claim", "release",
    "set", "add", "new", "create", "delete", "remove", "edit", "update", "land",
    "--apply-proposals", "--in-place", "-i",
}


def segment_is_probe(tokens: list[str], raw_segment: str, extra: tuple[str, ...] = ()) -> bool:
    """Read-only by its own arguments: a read-only flag or subcommand, no
    mutating one, no redirect. Conservative by construction."""
    if _segment_is_mutating(tokens, raw_segment):
        return False
    words = set(raw_segment.split())
    return bool(words & (_PROBE_ARGS | set(extra))) and not (words & _PROBE_BLOCKERS)


def bash_path_subjects_ex(command: str, extra: tuple[str, ...] = ()) -> list[tuple[str, str, bool]]:
    """(repo-relative path, operation, probe) for each real subject of a command."""
    command = _strip_opaque(command)
    cwd: str | None = REPO.as_posix()  # a session starts at the repo root
    subjects: list[tuple[str, str, bool]] = []

    for raw_segment in _CONTROL_SPLIT.split(command):
        tokens = _TOKEN.findall(raw_segment)
        if not tokens:
            continue

        if tokens[0] in _CD_VERBS:
            target = next((t for t in tokens[1:] if not t.startswith("-")), None)
            if target is None:
                continue
            if target.startswith("~"):
                cwd = None
            elif target.startswith("/"):
                cwd = os.path.normpath(target)
            elif cwd is not None:
                cwd = os.path.normpath(os.path.join(cwd, target))
            # A bare `cd` never names a subject itself — it only moves `cwd`.
            continue

        operation = classify_segment(tokens, raw_segment)
        probe = operation == "unknown" and segment_is_probe(tokens, raw_segment, extra)
        mutating = operation == "write"
        for token in tokens:
            if token.startswith("~"):
                continue
            if token.startswith("/"):
                resolved = _abs_to_repo_token(token)
            elif cwd is not None:
                resolved = _abs_to_repo_token(os.path.normpath(os.path.join(cwd, token)))
            else:
                resolved = None
            if resolved is None:
                continue
            if mutating or (REPO / resolved).exists():
                subjects.append((resolved, operation, probe))
    return subjects


def matches(route: dict, subject: str, *, kind: str = "path", operation: str = "unknown") -> bool:
    """Does this route fire for a file path (`kind="path"`) or a Bash command
    (`kind="bash"`)? See `path_tokens()`/`bash_path_tokens()` for why they differ.

    `operation` is the tool's own operation for a path subject (Read/Grep/Glob
    = read, Edit/Write = write); a Bash command classifies each segment itself.
    Path selectors honour the route's `operations`; command regexes always fire."""
    if kind == "bash":
        tokens = [t for t, op in bash_path_subjects(subject) if allows(route, op)]
    else:
        tokens = path_tokens(subject) if allows(route, operation) else []
    for g in declared_paths(route):
        candidates = [g]
        # `**/x` must also match a bare root-level `x`. fnmatch does not treat `**`
        # specially, so "pyproject.toml" fails against "**/pyproject.toml" — which is
        # how python-repos.md was declared and silently would not have fired at the
        # repo root. Fixing the class here rather than adding a bare duplicate to
        # every route: a route author should not have to know this.
        if g.startswith("**/"):
            candidates.append(g[3:])
        # Match whole path tokens, never raw substrings of the command: the old
        # `prefix in subject` fallback fired 11 of 16 routes on prose mentions
        # (ORG-PLAN-324 C5). A directory glob such as `terraform/**` still fires
        # for `terraform/` and anything under it.
        for token in tokens:
            if any(fnmatch.fnmatch(token, c) for c in candidates):
                return True
    for rx in route.get("commands", []):
        if re.search(rx, subject):
            return True
    return False


# ---- Delivery tiers (full | stub) ------------------------------------------
#
# `full` is the rule's whole body; `stub` is its title plus a few invariant
# lines and a pointer to read the rest before any mutating step. A route opts
# into stubbing with `stub_on_read`; every other route, and every mutating or
# unknown invocation of any route, is `full`. `gated` routes (explicit: terraform,
# partner onboarding, asset transport, merges and deploys, credential expiry,
# trust register) never stub, even on a read, and are exempt from the call-wide
# byte cap, so nothing ever under-delivers around a gated procedure.

def gated(route: dict) -> bool:
    return bool(route.get("gated", False))


def stubbable(route: dict) -> bool:
    return bool(route.get("stub_on_read")) and not gated(route)


def bash_tier(route: dict, command: str) -> str | None:
    """None = the route does not fire; else `stub` or `full` for this command."""
    stub_ok = stubbable(route)
    extra = tuple(route.get("probe_args", []))
    fired = False
    full = False
    globs = []
    for g in declared_paths(route):
        globs.append(g)
        if g.startswith("**/"):
            globs.append(g[3:])
    for token, op, probe in bash_path_subjects_ex(command, extra):
        if not allows(route, op):
            continue
        if not any(fnmatch.fnmatch(token, c) for c in globs):
            continue
        fired = True
        if not (stub_ok and (op == "read" or probe)):
            full = True
    segments = _CONTROL_SPLIT.split(_strip_opaque(command))
    for rx in route.get("commands", []):
        if not re.search(rx, command):
            continue
        fired = True
        hits = [seg for seg in segments if re.search(rx, seg)]
        if not (stub_ok and hits and all(
                classify_segment(_TOKEN.findall(seg), seg) == "read"
                or segment_is_probe(_TOKEN.findall(seg), seg, extra) for seg in hits)):
            full = True
    if not fired:
        return None
    return "full" if full else "stub"


def path_tier(route: dict, operation: str) -> str:
    return "stub" if operation == "read" and stubbable(route) else "full"


_BULLET = re.compile(r"^(?:[-*]|\d+\.)\s+(.*\S)\s*$")


def stub_for(route: dict, text: str | None = None) -> str:
    """A compact stub generated from the rule's own text: its title, up to five
    invariant lines (top-level bullets and bold-led paragraphs), each kept whole
    or reduced to its own bold lead, and a pointer. Nothing is cut mid-sentence;
    a rule with no usable lines yields the title and the pointer."""
    text = rule_path(route).read_text(encoding="utf-8") if text is None else text
    lines = FRONTMATTER.sub("", text, count=1).strip().splitlines()
    title = next((ln for ln in lines if ln.startswith("# ")), "# " + route["rule"])
    # Blocks: a top-level bullet or a bold-led paragraph, plus its wrapped
    # continuation lines (up to a blank line, heading, quote or the next bullet).
    blocks: list[list[str]] = []
    cur: list[str] | None = None
    in_fence = False
    for ln in lines:
        if ln.startswith("```"):
            in_fence = not in_fence
            cur = None
            continue
        if in_fence:
            continue
        if not ln.strip() or ln.startswith(("#", ">")):
            cur = None
            continue
        m = _BULLET.match(ln)
        if m or ln.startswith("**"):
            cur = [m.group(1) if m else ln.strip()]
            blocks.append(cur)
        elif cur is not None:
            cur.append(ln.strip())
    picked: list[str] = []
    for block in blocks:
        item = " ".join(block)
        if len(item) > 320:
            lead = re.match(r"\*\*(.+?)\*\*", item)
            if not lead:
                continue
            item = f"**{lead.group(1)}**"
        picked.append(f"- {item}")
        if len(picked) >= 5:
            break
    rel = f".claude/rules/{route['rule']}"
    return "\n".join([title + " [stub]", *picked,
                      f"Read `{rel}` in full before any mutating step in this domain."])


def prioritized(routes) -> list[dict]:
    """Delivery order: broad routes (safety procedures among them) before
    write-scoped authoring routes, table order otherwise. The router defers
    whatever exceeds its per-call budget, so the order decides what waits:
    an authoring manual may wait a call, a safety procedure never does."""
    return sorted(routes, key=write_only)


def matches_content(route: dict, text: str) -> bool:
    """Does a Write/Edit's TEXT carry one of this route's `content` selectors?"""
    return any(re.search(rx, text, re.MULTILINE) for rx in route.get("content", []))


def route_index(routes: list[dict]) -> str:
    """The AGENTS.md `## Route index` block: which procedure to open for which work."""
    lines = [INDEX_START, "## Route index", "",
             ("Claude sessions load these procedures automatically. Every other agent opens "
              "the file named here **before** doing the matching work. The always-on rules "
              "above apply either way."), "",
             "| Open | When you touch |", "|---|---|"]
    for r in routes:
        verb = "edit " if write_only(r) else ""
        when = [f"{verb}`{g}`" for g in r.get("paths", [])]
        when += [f"a command matching `{rx}`" for rx in r.get("commands", [])]
        when += [f"code containing `{rx}`" for rx in r.get("content", [])]
        cell = ", ".join(when).replace("|", "\\|")
        lines.append(f"| `.claude/rules/{r['rule']}` | {cell} |")
    lines.append(INDEX_END)
    return "\n".join(lines) + "\n"


def stamp_index(routes: list[dict], *, write: bool) -> str | None:
    """Re-render the AGENTS.md route index when its markers exist.

    Returns a problem string when the block is stale (check mode), else None.
    A repo opts in by adding the two marker lines; the control-plane root
    keeps its hand-written subject-area table and carries no markers.
    """
    if not AGENTS.is_file():
        return None
    text = AGENTS.read_text()
    if INDEX_START not in text:
        return None
    start = text.index(INDEX_START)
    end = text.find(INDEX_END, start)
    if end < 0:
        return f"AGENTS.md: {INDEX_START} without {INDEX_END}"
    tail = text[end + len(INDEX_END):]
    new = text[:start] + route_index(routes) + tail.removeprefix("\n")
    if new == text:
        return None
    if write:
        AGENTS.write_text(new)
        return None
    return "AGENTS.md: route index is stale (run --stamp)"


def _regex_error(rx: str) -> str | None:
    try:
        re.compile(rx)
    except re.error as exc:
        return str(exc)
    return None


def check() -> int:
    routes = load()
    problems: list[str] = []
    warnings: list[str] = []
    if issue := attribution_classifier():
        problems.append(issue)
    if not routes:
        scoped = [p.name for p in sorted(RULES.glob("*.md")) if frontmatter_paths(p.read_text())]
        if scoped:
            for name in scoped:
                print(f"instruction-routing: FAIL {name}: path-scoped but no "
                      "instruction-routes.json route names it, so the Bash/Grep path "
                      "will never load it")
            return 1
        for p in sorted(RULES.glob("*.md")):
            print(f"instruction-routing: warning {p.name}: unscoped, loads into every session")
        print("instruction-routing: no routes declared (nothing to check)")
        return 0

    seen: set[str] = set()
    for r in routes:
        name = r.get("rule", "<unnamed>")
        if name in seen:
            problems.append(f"{name}: declared twice in the table")
        seen.add(name)
        bad_ops = [op for op in r.get("operations", []) if op not in OPERATIONS]
        if bad_ops or ("operations" in r and not r["operations"]):
            problems.append(f"{name}: operations {r.get('operations')!r} must be a non-empty "
                            f"subset of {list(OPERATIONS)}")
        for flag in ("gated", "stub_on_read"):
            if flag in r and not isinstance(r[flag], bool):
                problems.append(f"{name}: {flag} must be true or false")  # noqa: PERF401
        if gated(r) and r.get("stub_on_read"):
            problems.append(f"{name}: a gated route cannot be stub_on_read "
                            "(a gate is never under-delivered)")
        problems.extend(f"{name}: selector {rx!r} is not a valid regex ({err})"
                        for rx in [*r.get("commands", []), *r.get("content", [])]
                        if (err := _regex_error(rx)))

        p = rule_path(r)
        if not p.exists():
            problems.append(f"{name}: route declared but {p.relative_to(REPO)} is missing")
            continue
        if not declared_paths(r):
            problems.append(f"{name}: route has no `paths` — it would never fire")
            continue

        fm = frontmatter_paths(p.read_text())
        if fm is None:
            problems.append(
                f"{name}: no frontmatter — the rule loads UNCONDITIONALLY, "
                f"defeating the route (run --stamp)")
        elif sorted(fm) != sorted(frontmatter_globs(r)):
            problems.append(
                f"{name}: frontmatter {fm} != table {frontmatter_globs(r)} (run --stamp)")

    # A rule file carrying `paths:` but absent from the table is unreachable by
    # the Bash router — the exact half-covered state this module exists to prevent.
    for p in sorted(RULES.glob("*.md")):
        fm = frontmatter_paths(p.read_text())
        if fm and p.name not in seen:
            problems.append(
                f"{p.name}: path-scoped but NOT in instruction-routes.json — "
                f"the Bash path will never load it")
        elif fm is None and p.name not in seen:
            # Still delivered (Claude loads it in every session): a budget
            # finding for the census (`unscoped-rule`), never a delivery hole.
            warnings.append(f"{p.name}: unscoped, loads into every session; give it "
                            f"`paths:` and a route, or fold it into AGENTS.md")

    stale_index = stamp_index(routes, write=False)
    if stale_index:
        problems.append(stale_index)

    for w in warnings:
        print(f"instruction-routing: warning {w}")
    if problems:
        print("instruction-routing: FAIL")
        for x in problems:
            print(f"  - {x}")
        return 1
    print(f"instruction-routing: OK ({len(routes)} route(s), frontmatter in sync)")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true")
    ap.add_argument("--stamp", action="store_true")
    ap.add_argument("--stamp-attribution-classifier", action="store_true")
    ap.add_argument("--match", help="Read/Edit/Grep/Glob-style subject (a path or pattern)")
    ap.add_argument("--match-bash", help="Bash `command` subject (stricter precision, C8)")
    ap.add_argument("--operation", choices=("read", "write", "execute", "unknown"),
                    default="unknown",
                    help="the tool's operation for --match (Read/Grep/Glob=read, Edit/Write=write)")
    ap.add_argument("--match-content",
                    help="Write/Edit text to scan for `content` selectors; `-` reads stdin")
    ap.add_argument("--tiers", action="store_true",
                    help="with --match/--match-bash: print `RULE<TAB>full|stub<TAB>gated|cap`")
    ap.add_argument("--render", metavar="RULE",
                    help="write RULE's content hash, body and generated stub into "
                         "--render-dir (for the router)")
    ap.add_argument("--render-dir", help="directory --render writes hash/body/stub into")
    ap.add_argument("--skip-native", action="store_true",
                    help="with --match: drop routes Claude's native frontmatter already loads "
                         "(a Claude Read/Edit/Write), so the router never duplicates them")
    args = ap.parse_args()
    if args.stamp_attribution_classifier:
        attribution_classifier(write=True)
        return 0

    if args.match_content is not None:
        text = sys.stdin.read() if args.match_content == "-" else args.match_content
        for r in load():
            if matches_content(r, text):
                tier = "gated" if gated(r) else "cap"
                print(f"{r['rule']}\tfull\t{tier}" if args.tiers else r["rule"])
        return 0

    if args.render:
        # (hash, body, stub) written as three files: the router reads them with
        # `$(<file)`, because bash substitutions over a ~30 KB multibyte body are
        # pathologically slow (see the note in context-router.sh).
        import hashlib
        route = next((r for r in load() if r["rule"] == args.render), None)
        if route is None or not rule_path(route).exists() or not args.render_dir:
            return 1
        t = rule_path(route).read_text(encoding="utf-8")
        out = Path(args.render_dir)
        out.mkdir(parents=True, exist_ok=True)
        (out / "stub").write_text(stub_for(route, t), encoding="utf-8")
        (out / "body").write_text(FRONTMATTER.sub("", t, count=1).strip(), encoding="utf-8")
        (out / "hash").write_text(hashlib.sha256(t.encode()).hexdigest()[:12], encoding="utf-8")
        return 0

    def emit(r: dict, tier: str) -> None:
        print(f"{r['rule']}\t{tier}\t{'gated' if gated(r) else 'cap'}" if args.tiers else r["rule"])

    if args.match_bash is not None:
        for r in prioritized(r for r in load() if matches(r, args.match_bash, kind="bash")):
            emit(r, bash_tier(r, args.match_bash) or "full")
        return 0
    if args.match:
        for r in prioritized(r for r in load()
                             if matches(r, args.match, kind="path", operation=args.operation)
                             and not (args.skip_native and native_covers(r))):
            emit(r, path_tier(r, args.operation))
        return 0
    if args.stamp:
        routes = load()
        for r in routes:
            if stamp(r):
                print(f"stamped {r['rule']}")
        stamp_index(routes, write=True)
        return 0
    return check()


if __name__ == "__main__":
    sys.exit(main())
