#!/usr/bin/env bash
# context-router.sh — PreToolUse(Bash|Read|Edit|Write|Grep|Glob) reference loader.
# ci-inputs: .claude/instruction-routes.json scripts/instruction_routes.py .claude/rules/**
#
# WHY THIS EXISTS (measured 2026-09-04).
# The org's instruction files defer detail behind pointers ("see docs/operating-rules/…").
# Across 142 real sessions, docs/operating-rules/ holds 10 files and exactly ONE was ever
# opened, 4 times total. A prose pointer is not a loading mechanism; content moved behind
# one is functionally deleted. That is the failure this hook closes.
#
# Claude Code ships a real mechanism — `paths:` frontmatter on .claude/rules/*.md, which
# loads a rule when Claude READS or EDITS a matching file. Verified working, with a
# negative control (a non-matching rule correctly stays out). But it has a hole that is
# fatal on THIS machine:
#
#     Read(matching)  -> fires        Edit(matching) -> fires
#     Grep(dir)       -> DOES NOT     Bash `cat f`   -> DOES NOT
#
# Auto mode instructs agents to read files with cat/head/sed rather than the Read tool.
# So frontmatter alone would look correct in review and never fire in practice. This hook
# is the second trigger: it watches the Bash/Grep path and injects the same rule body.
#
# CONTRACT
#   - ALWAYS allows, by emitting no decision (an explicit `allow` would also skip
#     Claude's permission system). This is a loader, not a guard; it never blocks a tool call.
#   - AUDIENCE (ORG-PLAN-482 C4): rule bodies go to the model (additionalContext);
#     the operator gets one line naming what loaded (systemMessage, <=800 bytes),
#     identical on Claude and Codex. On a Claude Read/Edit/Write it adds only
#     router-only rules: native frontmatter already loads the rest.
#     (git-guard.sh and generated-guard.sh own the denying. A loader that can deny
#     would acquire a whole new failure mode for zero benefit.)
#   - Injects each rule at most ONCE per session, so a long Bash-heavy session does not
#     re-pay for the same reference on every call. "Once" is per session per SOURCE
#     rule (ORG-PLAN-412 C8): the marker store belongs to the tree FAMILY — a lane or
#     worktree under <root>/.claude/{lanes,worktrees}/ shares its root's store — and
#     each marker is namespaced by the rule's repo (its origin), so a session moving
#     between lanes of one repo is told once, while a same-named rule from a different
#     repo still loads. Measured before the fix: one session delivered python-repos.md
#     by router 16 times, exactly once per distinct lane/worktree root it cd'd into.
#   - A compaction drops injected context, so a SessionStart(compact) event clears THIS
#     session's markers (and no other session's): each rule loads again, once.
#   - Reads .claude/instruction-routes.json through scripts/instruction_routes.py, the
#     same resolver that stamps the frontmatter, so the two triggers cannot drift.
#   - OPERATION-AWARE (ORG-PLAN-482 C3): Read/Grep/Glob are `read`, Edit/Write are
#     `write`, and a Bash segment is classified by the resolver (`unknown` counts as
#     a possible write). A route scoped to `write` no longer loads on a read-only
#     `cat`/`sed -n`/`grep`/Read of its files. Command regexes still always fire.
#   - DELIVERY STATE (F3): the once-per-session marker is keyed by the rule's
#     content hash and is created only AFTER the body was read, so a failed
#     read never marks a rule delivered and an edited rule loads again once. Hosts give
#     no delivery acknowledgement, so the marker records `emitted`, never
#     `received`.
#   - DELIVERY TIERS (context-router diet): a delivery is `full` (the body) or
#     `stub` (title, invariant lines generated from the rule, and a pointer).
#     A read-only or probing call (cat/grep/ls, --help, status, list, show) on a
#     `stub_on_read` route gets the stub; a mutating or unknown call, and every
#     `gated` route (terraform, partner onboarding, asset transport, merges and
#     deploys, ...), gets the full body. One call carries at most
#     STROMY_ROUTER_BUDGET bytes of rules (default 16384), the first rule
#     included; gated rules are exempt, and so is the call's first full rule.
#     Any other rule over the cap DEGRADES to its stub plus a
#     mandatory-read pointer; it is never silently dropped. A full delivery
#     covers later stubs; a stub never blocks a later full delivery.
#
# FAIL-OPEN: missing jq/python3/table/rule, unresolvable input, or any resolver error =>
# exit 0 silently. A loader that breaks the session gets disabled within a week, and that
# reopens the very gap it closes. Consistent with the other hooks in this directory.
set -uo pipefail

command -v jq >/dev/null 2>&1 || exit 0
command -v python3 >/dev/null 2>&1 || exit 0

INPUT="$(cat)"

# _family_root <toplevel> -> the tree whose marker store this toplevel shares:
# the org root for a lane/worktree under <root>/.claude/{lanes,worktrees}/
# (lexical, like lib.sh's _parent_tree_root — a clone lane's git metadata knows
# nothing of the tree it came from), else the toplevel itself.
_family_root() {
  case "$1" in
    */.claude/worktrees/*|*/.claude/lanes/*) printf '%s' "${1%%/.claude/*}" ;;
    *) printf '%s' "$1" ;;
  esac
}

# ORG-664: ONE jq reads every field this hook needs (it was five to seven forks per
# call, each one costing scheduler time on a loaded machine). `@sh` quotes each value
# for the eval, so a command with quotes or newlines cannot inject anything.
_FIELDS="$(printf '%s' "$INPUT" | jq -r '
  @sh "EVT=\(.hook_event_name // "") SRC=\(.source // "") TOOL=\(.tool_name // "") SESSION_ID=\(.session_id // "")
       GPATH=\(.tool_input.path? // "")
       SUBJECT=\([.tool_input.file_path? // empty, .tool_input.path? // empty, .tool_input.pattern? // empty, .tool_input.command? // empty] | join(" "))"' 2>/dev/null)" || exit 0
EVT="" SRC="" TOOL="" SESSION_ID="" GPATH="" SUBJECT=""
eval "$_FIELDS" 2>/dev/null || exit 0

# A compaction drops injected context: re-arm THIS session only (ORG-PLAN-412 C8).
if [ "$EVT" = "SessionStart" ]; then
  [ "$SRC" = "compact" ] || exit 0
  SESSION="$SESSION_ID"
  case "$SESSION" in ''|*/*|.|..) exit 0 ;; esac
  ROOT="$(git rev-parse --show-toplevel 2>/dev/null)" || exit 0
  rm -rf "$(_family_root "$ROOT")/.claude/.instruction-router/$SESSION" 2>/dev/null
  exit 0
fi

case "$TOOL" in
  Bash|Read|Edit|Write|Grep|Glob) ;;
  *) exit 0 ;;
esac

ROOT="$(git rev-parse --show-toplevel 2>/dev/null)" || exit 0
[ -n "$ROOT" ] || exit 0
[ -f "$ROOT/.claude/instruction-routes.json" ] || exit 0
[ -f "$ROOT/scripts/instruction_routes.py" ] || exit 0

# The subject is whatever names a file: an explicit path, or the command text (read above).
# A `case` test, never `${SUBJECT// /}`: SUBJECT is the whole command text, and bash
# 3.2's substitution cost explodes with its length (see the PAYLOAD note at the end).
case "$SUBJECT" in *[!\ ]*) ;; *) exit 0 ;; esac

# A Grep/Glob over a DIRECTORY passes it bare (`stromy/agents`), which a
# `stromy/agents/**` route cannot match. Marking a real directory with a
# trailing slash fixes that without letting a bare WORD in prose or a Bash
# command match a directory glob (ORG-PLAN-331 C11).
if [ "$TOOL" = "Grep" ] || [ "$TOOL" = "Glob" ]; then
  if [ -n "$GPATH" ] && [ "${GPATH%/}" = "$GPATH" ] && [ -d "$GPATH" ]; then
    SUBJECT="${SUBJECT/$GPATH/$GPATH/}"
  fi
fi

SESSION="${SESSION_ID:-nosession}"
STATE="$(_family_root "$ROOT")/.claude/.instruction-router/${SESSION}"
mkdir -p "$STATE" 2>/dev/null || exit 0
# The rule's source identity: its repo's origin (owner/repo), else its toplevel
# path — so a lane and its root share it, and another repo's same-named rule
# does not.
RULE_NS="$(git -C "$ROOT" config --get remote.origin.url 2>/dev/null \
  | sed -E 's#^.*github\.com[:/]##; s#\.git$##; s#/+$##')"
[ -n "$RULE_NS" ] || RULE_NS="$ROOT"
RULE_NS="$(printf '%s' "$RULE_NS" | tr -c 'A-Za-z0-9._-' '_')"

# Bash command text gets the stricter ORG-PLAN-331 C8 matcher (existence- or
# mutating-verb-gated); a Read/Edit/Grep/Glob's own structured path argument
# keeps the plain match, since the tool is unambiguously about to touch it
# whether or not it exists yet (a Write's target cannot exist beforehand).
case "$TOOL" in
  Bash) MATCH_ARGS=(--tiers --match-bash) ;;
  Read|Grep|Glob) MATCH_ARGS=(--tiers --operation read --match) ;;
  *) MATCH_ARGS=(--tiers --operation write --match) ;;
esac
# Native first (ORG-PLAN-482 C4): on a Claude Read/Edit/Write the rule's own
# `paths:` frontmatter loads it (the table above), so the router adds only the
# router-only (write-scoped) rules and never a second copy. Codex has no native
# loader, and Grep/Glob/Bash are the hole the router exists for.
if [ "${STROMY_HOOK_AGENT:-claude}" != "codex" ]; then
  case "$TOOL" in Read|Edit|Write) MATCH_ARGS=(--skip-native "${MATCH_ARGS[@]}") ;; esac
fi
PAYLOAD=""
LOADED=""
PARKED_FLAG=""

# ---- parked / unpublished work on this path (2026-10-02) --------------------
# Work that was parked (park-wip.sh, incl. local-sync's orphan salvage) or left
# unpublished by an ended session is recorded in .claude/.sessions/*.nonterminal.
# The session-start banner shows it once. The session that later PICKS UP the
# plan is the one that must see it, at the moment it touches the file, or it
# redoes the work from the stale copy and repeats the same mistake. Once per
# session per record.
if [ "$TOOL" != "Bash" ] && [ -d "$ROOT/.claude/.sessions" ]; then
  PARKED="$(python3 - "$ROOT" "$SUBJECT" "$STATE" <<'PY' 2>/dev/null
import glob, json, os, subprocess, sys
root, subject, state = sys.argv[1], sys.argv[2], sys.argv[3]
# realpath both sides: git reports /private/var/… where a tool passes /var/…
rel = (os.path.relpath(os.path.realpath(subject), os.path.realpath(root))
       if os.path.isabs(subject) else subject)
out = []


def git_ok(*args):
    try:
        return subprocess.run(["git", "-C", root, *args], capture_output=True, timeout=5).returncode == 0
    except (OSError, subprocess.SubprocessError):
        return False


def blob(spec):
    try:
        p = subprocess.run(["git", "-C", root, "rev-parse", "--verify", "--quiet", spec],
                           capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.SubprocessError):
        return None
    return p.stdout.strip() if p.returncode == 0 else None


def dead(r):
    """ORG-728: a record that no longer means anything is not replayed.
    A parked ref that does not resolve is retired; a parked ref whose copy of this path
    already equals the one on origin/main adds nothing; an UNPUBLISHED record whose path matches
    origin/main with no working-tree diff was published since. Anything unprovable shows."""
    on_origin = blob(f"origin/main:{rel}")
    if r.get("ref"):
        if not git_ok("rev-parse", "--verify", "--quiet", f"{r['ref']}^{{commit}}"):
            return True
        return on_origin is not None and blob(f"{r['ref']}:{rel}") == on_origin
    return on_origin is not None and git_ok("diff", "--quiet", "origin/main", "--", rel)


for rec in sorted(glob.glob(os.path.join(root, ".claude/.sessions/*.nonterminal"))):
    owner = os.path.basename(rec)[: -len(".nonterminal")]
    try:
        top = json.load(open(rec))
    except (OSError, ValueError):
        continue
    for r in [top] + list(top.get("earlier", [])):
        if rel not in r.get("paths", []):
            continue
        key = os.path.join(state, "parked-" + (r.get("ref") or owner + r.get("at", "")).replace("/", "_"))
        if os.path.exists(key) or dead(r):
            continue
        open(key, "w").close()
        if r.get("ref"):
            out.append(f"- `{rel}` has PARKED unpublished edits from session {owner[:20]} ({r.get('at','?')}) "
                       f"at `{r['ref']}` — reason: {r.get('reason','')}. Before editing, look at them "
                       f"(`git show {r['ref']}:{rel}`) and resume them (`scripts/publish-plan.sh --resume {r['ref']}`) "
                       f"or fold them into your edit. Do not redo that work from the stale copy.")
        else:
            out.append(f"- `{rel}` was left UNPUBLISHED by session {owner[:20]} ({r.get('at','?')}): "
                       f"{r.get('reason','')}. Its edits may still be in the working tree; publish or "
                       f"reconcile them before starting over.")
print("\n".join(out))
PY
)"
  [ -n "$PARKED" ] && PAYLOAD="

--- parked work on this path (context-router) ---
${PARKED}" && PARKED_FLAG=1
fi

MATCHED="$(python3 "$ROOT/scripts/instruction_routes.py" "${MATCH_ARGS[@]}" "$SUBJECT" 2>/dev/null)" || MATCHED=""

# Content selectors (ORG-PLAN-331 C11): the TEXT a Write/Edit is about to put
# in a file. A new Google Cloud import in `agents/runner.py` names no Cloud
# path and runs no Cloud command, so only its text can route the procedure.
# Passed on stdin, never argv, so a large file cannot hit the argument limit.
if [ "$TOOL" = "Write" ] || [ "$TOOL" = "Edit" ]; then
  CONTENT_MATCHED="$(printf '%s' "$INPUT" | jq -r '
    [.tool_input.content? // empty, .tool_input.new_string? // empty] | join("\n")' 2>/dev/null \
    | python3 "$ROOT/scripts/instruction_routes.py" --tiers --match-content - 2>/dev/null)" || CONTENT_MATCHED=""
  if [ -n "$CONTENT_MATCHED" ]; then
    MATCHED="$(printf '%s\n%s' "$MATCHED" "$CONTENT_MATCHED")"
  fi
fi
BUDGET="${STROMY_ROUTER_BUDGET:-16384}"
case "$BUDGET" in ''|*[!0-9]*) BUDGET=16384 ;; esac
EMITTED_BYTES=0
DEGRADED=""
STUBBED=""
NONGATED_FULL=0
while IFS=$'\t' read -r RULE TIER GATE; do
  [ -n "$RULE" ] || continue
  TIER="${TIER:-full}"; GATE="${GATE:-gated}"
  [ -f "$ROOT/.claude/rules/$RULE" ] || continue
  # One resolver call writes the content hash, the body (paths: frontmatter
  # stripped: routing metadata, not instruction content) and the generated stub
  # to files, read back with `$(<file)`: bash substitution over a ~30 KB
  # multibyte string is pathologically slow. A failed read leaves no marker, so
  # it is retried, not recorded.
  RDIR="$STATE/.render.$$"
  python3 "$ROOT/scripts/instruction_routes.py" --render "$RULE" --render-dir "$RDIR" 2>/dev/null || continue
  HASH="$(<"$RDIR/hash")"
  BODY="$(<"$RDIR/body")"
  [ -n "$HASH" ] && [ -n "$BODY" ] || continue
  MARK="$STATE/${RULE_NS}__${RULE}__${HASH}"
  # A full delivery of this exact content covers every later call, stub or full.
  [ -e "$MARK" ] && continue
  KIND="$TIER"; DEG=""
  if [ "$KIND" = "full" ] && [ "$GATE" != "gated" ]; then
    # The byte cap covers EVERY injection in the call, the first stub included.
    # Exempt: a gated rule (never under-delivered around a gated procedure) and
    # the call's FIRST full rule (a lone over-cap rule would otherwise
    # reach a mutating step as a stub). Any other rule over
    # the cap DEGRADES to its stub and pointer; it is never silently dropped.
    BODY_BYTES="$(wc -c < "$RDIR/body" | tr -d ' ')"
    if [ $((EMITTED_BYTES + BODY_BYTES)) -gt "$BUDGET" ] && [ "$NONGATED_FULL" -gt 0 ]; then
      KIND="stub"; DEG=1
    fi
  fi
  if [ "$KIND" = "stub" ]; then
    MARK="${MARK}__stub"
    [ -e "$MARK" ] && continue
    EMIT="$(<"$RDIR/stub")"
    STUBBED="${STUBBED}${STUBBED:+, }${RULE}"
  else
    EMIT="$BODY"
    NONGATED_FULL=$((NONGATED_FULL + 1))   # any full body (gated included) ends the first-rule exemption
  fi
  if [ "$KIND" = "stub" ]; then EMIT_BYTES="$(wc -c < "$RDIR/stub" | tr -d ' ')"; else EMIT_BYTES="$(wc -c < "$RDIR/body" | tr -d ' ')"; fi
  # once per session per SOURCE rule, content hash and tier; the create is atomic
  # (noclobber), so two concurrent tool calls of one session cannot both inject it
  ( set -C; printf 'emitted\t%s\t%s\t%s\t%s\n' "$(date +%Y-%m-%dT%H:%M:%S)" "$TOOL" "$EMIT_BYTES" "$KIND" > "$MARK" ) 2>/dev/null || continue
  EMITTED_BYTES=$((EMITTED_BYTES + EMIT_BYTES))
  if [ -n "$DEG" ]; then
    DEGRADED="${DEGRADED}${DEGRADED:+, }${RULE}"
    printf '%s\tdegraded\t%s\t%s\n' "$(date +%Y-%m-%dT%H:%M:%S)" "$RULE" "$BODY_BYTES" >> "$STATE/delivery.log" 2>/dev/null || true
  fi
  if [ "$KIND" = "stub" ]; then LOADED="${LOADED}${LOADED:+, }${RULE} (stub)"; else LOADED="${LOADED}${LOADED:+, }${RULE}"; fi
  PAYLOAD="${PAYLOAD}

--- loaded by context-router (matched \`${SUBJECT:0:80}\`) ---
${EMIT}"

  # Record the firing. InstructionsLoaded does NOT observe hook-injected content, so
  # without this row a route that fired correctly is indistinguishable from one that
  # never fired — measured on the first end-to-end probe, which passed while the log
  # stayed empty. instruction-load-report.py reads both sources.
  LOGDIR="$ROOT/.claude/.instruction-log"
  if mkdir -p "$LOGDIR" 2>/dev/null; then
    printf '%s\trouter\t%s\t%s\n' \
      "$(date +%Y-%m-%dT%H:%M:%S)" "${SESSION:0:8}" ".claude/rules/$RULE" \
      >> "$LOGDIR/$(date +%F).tsv" 2>/dev/null || true
  fi
done <<< "$MATCHED"
rm -rf "$STATE/.render.$$" 2>/dev/null

if [ -n "$DEGRADED" ]; then
  PAYLOAD="${PAYLOAD}

--- degraded by context-router (this call is capped at ${BUDGET} bytes of rules) ---
Only the stub of ${DEGRADED} was injected. REQUIRED before you mutate anything it governs: read the named file(s) in full. Their full text loads on a later call that has room, or on your Read."
fi

# Plain `-n`, not `${PAYLOAD// /}`: bash 3.2's pattern-substitution engine is
# pathologically slow on a large multibyte string under this session's C.UTF-8
# locale — a real multi-rule PAYLOAD (~24KB from 4 combined rule bodies, the
# common case for an MCPs/*.py touch) took 20+ seconds on this single check
# (ORG-PLAN-331 C8, found via the new `ruff check MCPs/**/*.py` positive
# control). PAYLOAD is only ever empty or real rule content — never
# whitespace-only, since every appended BODY already passed `[ -n "$BODY" ]` —
# so the substitution bought nothing this hook needs.
[ -n "$PAYLOAD" ] || exit 0

# Audience (ORG-PLAN-482 C4): the rule bodies are model text (additionalContext);
# the operator gets one bounded line naming what loaded (systemMessage). Both
# clients show the operator the same line. No permissionDecision: on Claude an
# `allow` would also skip the permission system for this call, and a loader
# never decides; the probe showed the context arrives without one.
python3 - "$PAYLOAD" "$LOADED" "$DEGRADED" "$PARKED_FLAG" "${SUBJECT:0:60}" <<'PY'
import json, sys
payload, loaded, degraded, parked, subject = sys.argv[1:6]
parts = []
if loaded:
    parts.append(f"loaded {loaded}")
if degraded:
    parts.append(f"capped {degraded} to its stub")
if parked:
    parts.append("flagged parked work on this path")
line = f"context-router: {'; '.join(parts)} (for `{subject}`)" if parts else ""
line = line.encode()[:800].decode(errors="ignore")
out = {"hookSpecificOutput": {"hookEventName": "PreToolUse", "additionalContext": payload.strip()}}
if line:
    out["systemMessage"] = line
print(json.dumps(out))
PY
exit 0
