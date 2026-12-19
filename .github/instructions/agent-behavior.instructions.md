---
description: "Operational conduct rules for the AI agent working in this repo: terminal-command timeout handling, search-result discipline, and session/context hygiene. Apply when running terminal commands, issuing searches, or managing long/heavy chat sessions."
---

# Agent Behavior

Cross-cutting operating rules for any agent working in this repository. These
are about HOW the agent operates its tools — not project/domain facts (those
live in `AGENTS.md` and `docs/`).

## Terminal commands: never pass tiny timeouts

- For synchronous one-shot commands (builds, tests, installs, `curl`, `grep`,
  `git`, etc.), **omit the `timeout` parameter entirely** — the tool waits for
  completion and returns the full output inline.
- Passing a small timeout (tens to hundreds of ms) makes the command bounce to
  the background almost instantly ("Command timed out after 60ms"), forcing
  needless poll rounds and wasting turns.
- Only supply a `timeout` when a command is genuinely suspected of hanging, and
  then at a realistic scale (minutes, e.g. `>= 120000` ms) — never tens of ms.
- If a command IS moved to the background, await its completion notification;
  do not spam `get_terminal_output` polls.

## Search discipline

- An empty search result is **definitive after one attempt** — never re-query
  the same absence with varied spellings or synonyms. Treat "no matches" as a
  real answer, not a prompt to keep guessing.

## Session & context hygiene

- Very long sessions accumulate enormous context, which slows every request and
  widens the window where an interleaved user message cancels in-flight work.
  Recommend starting a fresh session (or `/compact`) when beginning a new,
  unrelated workstream.
- "Requests keep dying" is usually cancellation-by-interleaving (plus
  self-inflicted micro-timeouts), NOT server overload, rate limiting, or quota —
  don't chase phantom capacity problems; check for these two causes first.