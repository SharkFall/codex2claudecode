# CLAUDE.md

Behavioral guidelines to reduce common LLM coding mistakes. Merge with project-specific instructions as needed.

**Tradeoff:** These guidelines bias toward caution over speed. For trivial tasks, use judgment.

## 1. Think Before Coding

**Don't assume. Don't hide confusion. Surface tradeoffs.**

Before implementing:
- State your assumptions explicitly. If uncertain, ask.
- If multiple interpretations exist, present them - don't pick silently.
- If a simpler approach exists, say so. Push back when warranted.
- If something is unclear, stop. Name what's confusing. Ask.

## 2. Simplicity First

**Minimum code that solves the problem. Nothing speculative.**

- No features beyond what was asked.
- No abstractions for single-use code.
- No "flexibility" or "configurability" that wasn't requested.
- No error handling for impossible scenarios.
- If you write 200 lines and it could be 50, rewrite it.

Ask yourself: "Would a senior engineer say this is overcomplicated?" If yes, simplify.

## 3. Surgical Changes

**Touch only what you must. Clean up only your own mess.**

When editing existing code:
- Don't "improve" adjacent code, comments, or formatting.
- Don't refactor things that aren't broken.
- Match existing style, even if you'd do it differently.
- If you notice unrelated dead code, mention it - don't delete it.

When your changes create orphans:
- Remove imports/variables/functions that YOUR changes made unused.
- Don't remove pre-existing dead code unless asked.

The test: Every changed line should trace directly to the user's request.

## 4. Goal-Driven Execution

**Define success criteria. Loop until verified.**

Transform tasks into verifiable goals:
- "Add validation" → "Write tests for invalid inputs, then make them pass"
- "Fix the bug" → "Write a test that reproduces it, then make it pass"
- "Refactor X" → "Ensure tests pass before and after"

For multi-step tasks, state a brief plan:
```
1. [Step] → verify: [check]
2. [Step] → verify: [check]
3. [Step] → verify: [check]
```

Strong success criteria let you loop independently. Weak criteria ("make it work") require constant clarification.

---

**These guidelines are working if:** fewer unnecessary changes in diffs, fewer rewrites due to overcomplication, and clarifying questions come before implementation rather than after mistakes.

---

## Project Notes: codex2claudecode

### Kiro web_search is not auto-injected for Claude Code

Kiro exposes one hosted server tool, `web_search`. The gateway auto-injects it for
non-Claude clients and runs a preflight (`streamWithWebSearchPreflight`) that executes
the search and feeds results back before the model answers. That preflight is disabled
for Claude requests (guarded by `shouldSignalClaudeContextLimit`). If `web_search` is
auto-injected for Claude Code anyway, a model-emitted call runs the search but the turn
ends with `server_tool_use` / `web_search_tool_result` blocks and `stop_reason: end_turn`
and no answer, which Claude Code reads as a finished turn, so the conversation stops right
after it starts. The `autoWebSearch` gate in `generate()` (`src/upstream/kiro/index.ts`) therefore
excludes Claude Code via `isClaudeCodeRequest`, except when the opt-in web-search heuristics mode is
on (which runs the search as a preflight and feeds results back before the model answers, so there is
no dead-end). Do not re-enable auto-injection for Claude Code outside that heuristics preflight without
also implementing the server-tool continuation loop (execute the search, feed the result back to Kiro,
and stream the model's continuation in the same turn).

### Request-log debug script

`scripts/inspect-logs.py` scans the persisted request logs
(`<auth-dir>/request-log-details/*.json`, `~/.codex2claudecode/` for Kiro) and flags two
failure fingerprints: a tool the upstream emitted but the gateway did not deliver, and a
server-side `web_search` that closed the turn with `end_turn` and no answer. Run
`python3 scripts/inspect-logs.py [N] [dir]`. Read-only; the runtime keeps only the most
recent 100 detail files.
