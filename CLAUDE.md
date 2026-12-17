# Project Instructions for AI Agents

This file provides instructions and context for AI coding agents working on this project.

<!-- BEGIN BEADS INTEGRATION v:1 profile:minimal hash:ca08a54f -->
## Beads Issue Tracker

This project uses **bd (beads)** for issue tracking. Run `bd prime` to see full workflow context and commands.

### Quick Reference

```bash
bd ready              # Find available work
bd show <id>          # View issue details
bd update <id> --claim  # Claim work
bd close <id>         # Complete work
```

### Rules

- Use `bd` for ALL task tracking — do NOT use TodoWrite, TaskCreate, or markdown TODO lists
- Run `bd prime` for detailed command reference and session close protocol
- Use `bd remember` for persistent knowledge — do NOT use MEMORY.md files

## Session Completion

The repo's git remote is `origin` (github.com/dbblackdiamond/thoth, **public**): pushing to it is allowed. Beads is local-only: never `bd dolt push`. Work is complete when it is committed locally.

When ending a work session:

1. **File issues for remaining work** - `bd create` for anything that needs follow-up
2. **Run quality gates** (if code changed), scoped to what changed. The crates depend on each other in a line: `thoth-format` ← `thoth-engine` ← `thoth-replication` ← `thoth-server` ← `thoth-bench`. Test the crates you changed and every crate that depends on them:

   | Change in | Tests |
   |---|---|
   | docs only | none |
   | `thoth-bench` | `cargo test -p thoth-bench` |
   | `thoth-server` | `cargo test -p thoth-server -p thoth-bench`, then the Server suite again with every shard op through the in-memory transport: `THOTH_TEST_SHARD_TRANSPORT=1 cargo test -p thoth-server --tests` |
   | `thoth-replication` | `cargo test -p thoth-replication -p thoth-server -p thoth-bench`, then the transport run above |
   | `thoth-engine` | `cargo test -p thoth-engine -p thoth-replication -p thoth-server -p thoth-bench`, then the transport run above |
   | `thoth-format` | the full workspace run below |

   Always: `cargo fmt --all --check`, and `cargo clippy --all-targets -- -D warnings` with one `-p <crate>` for each crate tested. Other test runs on the machine make tests time out: rerun a failing test alone 3 times before calling it flaky, and report the counts.

   **Full workspace run** before cutting a release and when merging a feature branch into main: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, and the transport run above.
3. **Update issue status** - Close finished work, update in-progress items
4. **Commit** - Nothing uncommitted left in your worktree (a `WIP` commit beats lost work; never `git stash`, the stash is shared across worktrees)
5. **Hand off** - Provide context for next session
<!-- END BEADS INTEGRATION -->


## Build & Test

_Add your build and test commands here_

```bash
# Example:
# npm install
# npm test
```

## Architecture Overview

_Add a brief overview of your project architecture_

## Conventions & Patterns

_Add your project-specific conventions here_

## Agent skills

### Issue tracker

Issues are tracked in beads (`bd`), local-only, no remote. See `docs/agents/issue-tracker.md`.

### Triage labels

Default vocabulary (`needs-triage`, `needs-info`, `ready-for-agent`, `ready-for-human`, `wontfix`) applied as bd labels. See `docs/agents/triage-labels.md`.

### Domain docs

Single-context: `GLOSSARY.md` and `docs/adr/` at the repo root. See `docs/agents/domain.md`.
