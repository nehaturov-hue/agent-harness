# agent-harness

I design and run a governed multi-agent engineering loop: agents build, a reviewer gate and staged rollouts keep it safe, and the cost stays bounded.

## In sixty seconds

This repository is a case study of the engineering loop I run, and it ships what I can share of it publicly: three Hermes Agent plugins, with their tests.

The loop is a board of cards. A design lead turns a request into a card with a cause, a design and a readiness criterion. A developer profile claims the card and works in its own git worktree on its own branch. A reviewer profile, with its own context, reads the branch head and either approves or sends the card back. The operator - the profile that owns production - deploys with gates, a canary and automatic rollback, and I approve the gates that touch production. I designed the loop, specified its contracts, and operate it.

The pipeline the loop serves is a job-search system: n8n sourcing into PostgreSQL, a grading board, a wiki, and application packages. I have built agent systems since August 2025, first for clients as a Forward Deployed Engineer (see Author below). The job-search pipeline is my own project, started in April 2026, and this review board has run since 2026-09-21. Stack: Hermes Agent, n8n, PostgreSQL 16, rootless Podman, systemd.

## The loop, one diagram

![A change flows from the design lead to a developer working in its own git worktree, through a review gate to the operator's deploy queue, where a canary either passes or triggers an automatic rollback; no-agent watchdogs and cost routing sit alongside, and the whole loop serves one pipeline box.](diagrams/agent-loop.svg)

## How a change moves

A card starts in `todo`. The design lead reads the request and writes the body: the cause, the design, the files the card owns, and what "ready" means. Nothing is dispatched until the card's parents are done, so a card never builds on an unmerged guess.

A developer profile claims the card and gets a fresh git worktree and a deterministic branch. It commits as it goes, runs its focused tests, and hands the branch to review - never to `main`.

The reviewer is a separate profile with its own context and no path to merge: its tool policy refuses `git merge`, `git push` and `git commit`. It reads the branch head, reproduces the evidence, and approves or returns the card with specific changes. The same developer picks it up again.

The operator is the profile that owns production, and it is an AI agent: it merges and deploys, under rules I set and gates I approve. A deploy enters a queue with preimage and postimage hashes, stages to a canary, checks health signals, and rolls back automatically when the canary fails. A readback follows a day later.

Around the loop, cron watchdogs keep it honest. Silence, crash stalls, slot pressure, provider quota, disk floor and deploy arms each have a watch that wakes the operator's card instead of waiting for a human to notice.

## Cost routing

Read from each profile's `model.default` and `model.provider` at build time, as categories:

- **Free tier.** The developer and the production grading worker run on model ids that carry `free` in the name.
- **Paid or subscription-backed.** The design lead runs on Claude Sonnet through Anthropic, within weekly ceilings I set. The reviewer runs on GPT-6.3 through Codex, and the assistant on Claude Opus.
- **Standard tier, unpriced by the config.** The pipeline profiles on `beam-contributor` are neither marked free nor listed above; the config carries no price for them.

A lane switch can move the developer to Codex for one card. The routing keeps the production loop off the paid models and gives the design work the stronger model.

## Numbers

Counts are read-only and every row carries its own query. Displays round DOWN to a floor (to fifty below a thousand, to a hundred above it), so a row reads "at least this many".

<!-- numbers:start -->
| Metric | Floor | Recounted | Query |
| --- | --- | --- | --- |
| cards done on the review board | 2,600 | 2026-12-19 | `select count(*) from tasks where status='done'` |
| worker runs recorded on the review board | 9,400 | 2026-12-19 | `select count(*) from task_runs` |
| cards done since October 2026 | 2,500 | 2026-12-19 | `select count(*) from tasks where status='done' and completed_at >= strftime('%s','2026-10-01')` |
| cards the reviewer sent back at least once | 600 | 2026-12-19 | `select count(distinct task_id) from task_events where kind='changes_requested'` |
| merge commits on the pipeline repository main since October 2026 | 350 | 2026-12-19 | `git rev-list --count --merges --since=2026-10-01 main` |
| Hermes profiles on this host (not all for the job search) | 15 | 2026-12-19 | `count directories under ~/.hermes/profiles that contain config.yaml` |
<!-- numbers:end -->

## What I built vs what Hermes provides

### What I built

- The board contract: review and test-run limits per card, escalation of blocked cards, and a dissent protocol between the design lead and the operator.
- The deploy discipline: an approved-not-installed ledger, staged rollouts with preimage and postimage hashes, canaries with automatic rollback, and readbacks.
- The watchdogs (cron guards) that wake a card on silence, crash stalls, slot pressure, provider quota, disk floor or a deploy arm.
- The three plugins below, and the privacy tooling that exported this repository: a read-only scanner, a deny list kept outside every repository, and a build that produces this tree as a fresh single-commit repository.

### What Hermes provides

Hermes Agent is the runtime this loop runs on. These are its parts, not mine. Each path was checked against the `hermes-agent` source tree.

| Capability | Path |
| --- | --- |
| Kanban board engine (cards, events, dependencies, runs) | `hermes-agent/hermes_cli/kanban_db.py` |
| Dispatcher that claims ready cards and spawns workers | `hermes-agent/gateway/kanban_watchers_dispatcher.py` |
| Per-card workspace bookkeeping (worktrees, scratch, dirs) | `hermes-agent/hermes_cli/kanban_db_workspace.py` |
| Worktree operations | `hermes-agent/hermes_cli/worktree_ops.py` |
| Notifier and wake subscriptions | `hermes-agent/gateway/kanban_watchers_notifier.py` |
| Wake delivery | `hermes-agent/gateway/wake.py` |
| Plugin API and hook registry | `hermes-agent/hermes_cli/plugins.py` |
| Hook definitions | `hermes-agent/hermes_cli/hooks.py` |
| Tool search | `hermes-agent/tools/tool_search.py` |
| Deferred tool activation | `hermes-agent/agent/tool_executor.py` |
| Context compaction | `hermes-agent/agent/context_compressor.py` |
| Cron scheduler | `hermes-agent/cron/scheduler.py` |
| Profiles | `hermes-agent/hermes_cli/profiles.py` |

## What the agents wrote vs what I designed

The code in this repository was written by the agent lanes I run, on cards, and checked by the reviewer before export. I designed the loop, wrote the cards that specified each behaviour, and set the contracts and gates. The agents did that work. My part is the system that takes a problem from a symptom to a reviewed fix.

## The three plugins

- [wiki-tools](plugins/wiki-tools/) - bounded wiki reads for grading workers: a search returns a short excerpt and a read handle, a read is capped by a per-model context budget, and a re-read does not resend the body.
- [kanban-review-gate](plugins/kanban-review-gate/) - a pre-tool-call policy that stops a developer run from completing its own implementation card.
- [grading-finalizer](plugins/grading-finalizer/) - the standalone shape layer of the grading finalizer plus a reference gate harness: normalise, validate the role-grade contract, and refuse the write until the required sections were read.

The finalizer shape layer and the role-grade contract are production files, with declared neutral transforms listed in PROVENANCE.md. The three kanban-review-gate files are copied verbatim, and PROVENANCE.md records their live sha256. The read gate is the production block with one declared import adaptation, recorded in PROVENANCE.md.

## Run the tests

```
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements-dev.txt
HOME=$(mktemp -d) python -m pytest -q
```

An empty `HOME` keeps the tests from reading the operator's Hermes profile.

## More

The story behind the grading stall is on my portfolio: [case-grading-stall](https://kyryll-nehaturov.vercel.app/case-grading-stall/).

## Author

Kyryll Nehaturov — Leiden (NL) · GitHub nehaturov-hue · kyryll-nehaturov.vercel.app
Forward Deployed Engineer (part-time) at Syntalith since August 2025
