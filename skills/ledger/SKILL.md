---
name: ledger
description: Use when an owner ask is open, or a Stop hook says "close refused". The fleet open-ask ledger tracks every owner ask on the Forgejo board and requires proof before closing.
---

The ledger is the fleet's open-ask tracker. Every owner prompt becomes a board issue (label `ledger/ask`) with a SHA. Offer real proof for each ask before the session ends; a reviewer closes it.

**Commands** (work from any shell, not only inside Claude):
- `ledger log` — hook-only: logs the current prompt (runs on UserPromptSubmit)
- `ledger sync [--project NAME] [--all]` — push local closes to the board
- `ledger open [--project NAME] [--live]` — list open asks (cached by default; `--live` hits the board)
- `ledger hook-start` — hook-only: prints the open line (runs on SessionStart)
- `ledger topic NAME [--parent ID] --project NAME` — create a topic issue
- `ledger add TEXT --topic ID --project NAME [--owner OWNER]` — file an ask directly
- `ledger set ID [--topic ID] [--owner OWNER]` — update an ask's topic or owner
- `ledger close ID --proof "..."` — offer proof; the ask then waits in review. A session that did the work never closes it itself
- `ledger review [--project NAME]` — the asks whose proof waits for a reviewer, with the owner's words
- `ledger close ID --as-reviewer [--agent AGENT]` — on the primary host, by another session, or with a merge-gate agent's CLOSE verdict
- `ledger reopen ID --why "..."` — a close or a proof that was too early
- `ledger stop-check` — hook-only: blocks Stop while any ask of this session lacks proof (runs on Stop)
- `ledger session-end` — hook-only: flags unproven asks at SessionEnd (runs on SessionEnd)
- `ledger sweep [--project NAME] [--all] [--report]` — audit asks and topics for missing topic/proof/stale

**Proof** — the script looks each one up; text alone is refused:
- `project#n`: a ticket its reviewer closed. Only this one closes the ask without another review
- a commit that is on the project's trunk
- a file under a home folder, on any host
- `answered: <where, what>` for a question, `refused: <who decided, why>` for an ask that will not be done

An open ask becomes a p0 ticket for its lead and is raised again every 24 h until it is closed.
Owner messages from a project chat (relay or wake) are logged by themselves, with their time and message id. One that reached no home machine: `ledger add "<words>" --project NAME --source <message id> --asked <time>`.

**In a cloud session** there is no board: the hooks do nothing. With `FLEET_QUEUE_KEY` set, use `ledger-cloud` of the fleet-ledger plugin:
- `ledger-cloud add "<owner's words>" --project NAME --source <message id> --asked <time>`
- `ledger-cloud open --project NAME`
- `ledger-cloud close ID --proof <ticket or full commit id>`: a note on the ask; it stays open until somebody at home closes it

**Hook behaviour** (zero tokens, plain shell):
- SessionStart: prints cached open line, e.g. `2 open: A-12, B-7`
- UserPromptSubmit: logs the prompt locally, then background sync
- Stop: blocks with `close refused: N ask(s) without proof: <ids>` until each has proof offered; after 3 blocks for the same unchanged set, it lets the session end and writes a `stop-cap` flag
- SessionEnd: flags any remaining unproven asks, background sync

Install: see README.md
