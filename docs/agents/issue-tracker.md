# Issue tracker: Beads (bd)

Issues and specs for this repo live in beads (`bd`). Beads has no remote of its own (never `bd dolt push`): its data is local in `.beads/`. `.beads/issues.jsonl` is a local export, ignored by git and never committed (owner, 2026-11-29: the repo is public). Run `bd prime` for the full command reference.

## Conventions

- A feature or spec is an `epic`. The spec text goes in its description: `bd create --type=epic --title="..." --description "$(cat spec.md)"`
- Implementation tickets are child issues of that epic: `bd create --parent <epic-id> --title="..." --description="..."`
- Triage state is a label (see `triage-labels.md`): `bd label add <id> <label>`, `bd label remove <id> <label>`
- Comments and conversation history: `bd comment <id> "text"`, read with `bd comments <id>`
- Never use `bd edit` (opens an editor and hangs the agent); use `bd update <id> --description/--notes/--design` instead

## When a skill says "publish to the issue tracker"

Run `bd create`. For a spec, create an epic. For tickets, create one child per ticket with `--parent <epic-id>` and add `bd dep add` edges where one ticket blocks another.

## When a skill says "fetch the relevant ticket"

`bd show <id>`. The user will normally pass the id directly; otherwise `bd search <keyword>` or `bd list --label <label>`.

## Wayfinding operations

Used by `/wayfinder`. The **map** is an epic with one **child** issue per ticket.

- **Map**: an epic. The Notes / Decisions-so-far / Fog body lives in its description; update it with `bd update <epic-id> --body-file map.md`.
- **Child ticket**: `bd create --parent <epic-id>` with the question in the description. Record the ticket type as a label `type:<research|prototype|grilling|task>`.
- **Blocking**: `bd dep add <child> <blocker>`. A ticket is unblocked when `bd ready` lists it.
- **Frontier**: `bd list --parent <epic-id> --ready`; lowest id wins.
- **Claim**: `bd update <id> --claim` before any work.
- **Resolve**: `bd comment <id> "<answer>"`, `bd close <id>`, then append a context pointer (gist + issue id) to the map's Decisions-so-far.
