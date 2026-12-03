# ZebraJob

The thin scheduling kernel of ZebraOps: fires HTTP requests on schedule, records every run, and sequences multi-step work with verification gates and human approvals. It holds no business logic.

**English** | [中文](./README.md)

**Deliberately narrow.** ZebraJob decides *when* a request goes out and *in what order* — never *what* it does.

- No business logic: work bodies live in the target services; the scheduler reads no business tables.
- No orchestration engine beyond sequential steps; no drag-and-drop designer, no distributed sharding, no cross-datacenter standby.

<!-- zebra-platform-map: identical in all 10 repos; change one, change them all -->
> **One service of the ZebraOps platform.** Website <https://web.zops.org.cn> · Docs <https://web.zops.org.cn/docs.html> · One-command full demo: [ZebraDemo](https://gitlab.com/zebra-ops/zebraops)

| Service | Responsibility | Port |
| --- | --- | --- |
| [ZebraGateway](https://gitlab.com/zebra-ops/zebra-gateway) | Single entry: JWT auth, dynamic routes, allowlist, access log | 4121 |
| [ZebraRBAC](https://gitlab.com/zebra-ops/zebra-rbac) | Users, departments, roles, permission points, menu tree | 4122 |
| [ZebraCICD](https://gitlab.com/zebra-ops/zebra-cicd) | Applications, builds, releases, K8s clusters and hosts | 4123 |
| [ZebraRAG](https://gitlab.com/zebra-ops/zebra-rag) | Knowledge base, chunking, retrieval, evaluation | 4124 |
| [ZebraAgent](https://gitlab.com/zebra-ops/zebra-agent) | Agent, MCP tool surface, XiaoMa assistant | 4125 |
| [ZebraAlert](https://gitlab.com/zebra-ops/zebraalert) | Alert ingest, normalize, noise control, on-call, incidents | 4127 |
| [**ZebraJob**](https://gitlab.com/zebra-ops/zebrajob) | Scheduler kernel, multi-step orchestration, approvals, retries | 4128 |
| [ZebraAdmin](https://gitlab.com/zebra-ops/zebra-admin) | Web console (React, the only frontend) | 4120 |
| [ZebraWeb](https://gitlab.com/zebra-ops/zebraweb) | Website (static single page, bilingual) | 5173 |
| [ZebraDemo](https://gitlab.com/zebra-ops/zebraops) | Demo stack orchestration + project overview | 8080 |

## 🧭 Part of ZebraOps

[ZebraOps](https://github.com/ZebraOps/zebraops) is an AI-native operations platform built from ten repositories; ZebraJob is the scheduler they share. ZebraAlert drives its probe tick and digest through it, ZebraAgent launches runbooks, ZebraCICD runs timed releases, and ZebraAdmin renders job / approval / run pages at `/jobs`.

## ❓ Why this exists

Three components each carried a private timer loop — the alert probe tick, the escalation scan, CICD's CronJob management — with no shared history, so a missed run could only be diagnosed from logs. ZebraJob collapsed "trigger on schedule" into one layer, and because every execution lands in Postgres it also fixed two recurring pains: a dead job was invisible (failures now enter ZebraAlert and recovery posts `resolved`), and data had no lifecycle (built-in prune jobs expire run records, approvals, and alert history daily).

## ⚙️ Capabilities

| Area | What it does |
|---|---|
| Triggers | `cron` (5 fields, `Asia/Shanghai`), `interval`, `once`; misfire past the 120 s grace: `skip` / `run_once` / `catch_up` |
| Multi-replica | `job_locks` lease elects one leader; `next_run_at` claim blocks double runs; takeover after the TTL |
| Concurrency | `forbid` (record `skipped`), `allow`, `replace` (mark the old run `skipped`) |
| Execution | `http` / `internal` targets (`noop`, `alert.prune`, `jobruns.prune`, `approvals.prune`); `max_retries` (0–10) re-runs the job, one `job_runs` row per attempt |
| Step retry | `retries` (0–5) + `retry_backoff_s` (0–300) retries one step; transient failures only |
| Steps | sequential; `method` / `headers` / `body` / `expect_status`; `verify` gate; `on_failure` = `stop` / `continue` |
| Conditions | `when: {url, expect_status, contains}`; unmet = skip; `on_skip` = `continue` / `stop` |
| Parameters | `{{var}}` in `target` / `body` / `headers` / prompt, persisted with the run |
| Approvals | `min_approvals` 1–5, one-person-one-vote, single veto, per-vote audit; identity from gateway `X-User-Name` |
| Routing | `job_approval_rules` on host / method / job_name (glob) / keyword, all AND, lowest `priority` wins |
| Risk headcount | derived from guarded steps; a declaration can only raise it |
| Timeout | escalate → grace → expired, or abort; escalation posts a P1 `ApprovalOverdue` |
| Alerting | failures post as `signal_kind=job_failure`, recovery as `resolved`; `alert.prune` / `jobruns.prune` / `approvals.prune` |

Ports 4128 / 4129 (`job-a` / `job-b`), gateway `/job`.

## 🏗️ Architecture

```
  scheduler thread (tick per ZEBRA_JOB_TICK)
        |  v
  job_locks row lease -- no lease? tick does nothing
        |  v
  due_jobs() -> claim(): UPDATE ... WHERE next_run_at = <value I read>
        |  v          (zero rows = another replica won)
  thread pool -> runner.execute(job)
        |   no steps: one http / internal target
        |   steps[]: http (target -> expect_status -> verify)
        |            approval (job_approvals, run suspended)
        |            when (skip on miss), retries (transient only)
        |  v
  job_runs / job_approvals write-back (status, attempt, duration, votes)
        |  v
  ZebraAlert  POST /alert/api/ingest/generic  (signal_kind=job_failure)
```

## 🚀 Quick start

```bash
docker exec zebra-pg psql -U zebra -d postgres -c "CREATE DATABASE zebra_job;"

export ZEBRA_JOB_DSN="postgresql://zebra:***@127.0.0.1:15432/zebra_job"
export ZEBRA_JOB_AUTOINIT=1          # create schema + TTL jobs
export ZEBRA_JOB_INSTANCE="job-a"    # MUST differ per replica
python -m uvicorn app.main:app --host 127.0.0.1 --port 4128

curl -X POST localhost:4128/job/api/jobs -H 'Content-Type: application/json' \
  -d '{"name":"ping","kind":"interval","interval_s":3,"target":"http://127.0.0.1:4127/health","method":"GET"}'
```

| Variable | Default | Meaning |
|---|---|---|
| `ZEBRA_JOB_DSN` | local `zebra_job` | Primary database |
| `ZEBRA_JOB_TICK` | 5 | Scan interval (s) |
| `ZEBRA_JOB_LEADER_TTL` | 15 | Lease; worst-case takeover |
| `ZEBRA_JOB_INSTANCE` | `hostname-pid` | Identity, unique per replica |
| `ZEBRA_JOB_MISFIRE_GRACE` | 120 | Lateness before a misfire |
| `ZEBRA_JOB_WORKERS` | 8 | Thread pool size |
| `ZEBRA_JOB_ALERT_URL` | `http://127.0.0.1:4127` | Failure signals; empty disables |
| `ZEBRA_JOB_ALERT_TOKEN` | empty | ZebraAlert inbound token |
| `ZEBRA_JOB_AUTOINIT` | 0 | Schema and TTL jobs at startup |

Platform jobs (probe tick, escalation scan, daily prunes) seed idempotently with `python scripts/bootstrap_platform_jobs.py http://127.0.0.1:4128`; tests run with `pytest tests/`.

## 🔌 HTTP API

| Method | Path | Purpose |
|---|---|---|
| GET | `/job/health`, `/job/api/status` | Liveness incl. DB; instance, leader |
| GET/POST | `/job/api/jobs` | List / create |
| PATCH/DELETE | `/job/api/jobs/{id}` | Update (recomputes `next_run_at`) / delete |
| POST | `/job/api/jobs/{id}/run`, `/job/api/jobs/by-name/{name}/run` | Run now, sync; body becomes `{{var}}` |
| GET | `/job/api/jobs/{id}/runs`, `/job/api/runs` | Runs per job; recent runs overall |
| POST | `/job/api/tick` | One scheduler tick by hand |
| POST | `/job/api/risk/preview` | Score `steps[]`, minimum approver count |
| GET | `/job/api/approvals` | Pending, or `?status=approved\|rejected\|expired` |
| POST | `/job/api/approvals/{id}/decide` | Vote; resumes at the threshold |
| GET/PUT/DELETE | `/job/api/approval-rules` | List / upsert / delete; `/preview` dry-runs |

## 🧠 Design decisions

**The boundary is enforced in code.** The scheduler reads `jobs`, `job_runs`, `job_locks`, and its approval tables — nothing else; anything touching business data belongs in the target service.

**Skipped is not failed.** An unmet condition, a concurrency conflict, or a `skip` misfire writes a `skipped` row with a reason and leaves the job healthy: "nothing to do" is not an incident, and calling it one teaches people to ignore alerts. Only `on_skip=stop` aborts and marks the run `failed`. Conditions are a `GET` plus an assertion, not an expression language; a `verify` gate covers the other failure mode, a 200 that had no effect.

**Approval headcount can only be raised.** The final count is `max(declared, risk requirement, matched rule's min_approvals)`: whoever fills the form does not decide how many people guard a production `DELETE`. The score is arithmetic — method (POST +1, PUT/PATCH +2, DELETE +3), production target +1, batch/bulk +1, internal action +2; ≤1 → one approver, 2 → two, ≥3 → three; `risk: low|medium|high` overrides it (0/2/3).

**Blocking is easier than releasing.** One rejection ends the approval even if enough approvals were collected, and both votes stay on record. A person cannot vote twice (409, enforced in the database). A rule naming approvers admits only those (`*` or empty means unrestricted), with no superuser bypass, and the list is snapshotted into `job_approvals.approver_group` so later edits do not rewrite who was eligible.

**History is append-only.** Runs are never edited except to leave `running`; approvals keep every vote; rule edits do not reach backwards.

## 📌 Known limitations

1. **Orchestration is sequential plus conditions plus approvals plus fail-fast.** No parallel branches, no loops, no cross-step dependencies.
2. **cron is 5 fields only.** No seconds, no 6-field form, no `L` / `W` / `#`.
3. **`replace` only marks; it does not kill.** Python threads cannot be force-terminated, so the old run is marked `skipped` and runs on.
4. **`catch_up` means "catch up once, immediately"**, not "replay every missed slot" — deliberately, to avoid a reload storm on restart.
5. **Run output is truncated at 4 KB.** Large logs belong in the systems that produced them.
6. **No per-job quota and no tenant isolation.** `jobs.tenant_id` is a placeholder and unused.
7. **Step retries have no total budget and use a fixed backoff.** Ten steps with `retries=5` stretch a job sixfold, and a fixed interval makes retries collide again on an overloaded upstream.
8. **Approval routing matches display names.** Non-ASCII names in `X-User-Name` carry encoding risk (the header should be ASCII); production uses ASCII usernames, so CJK names need routing by employee ID.
9. **Expired approvals have no TTL of their own**; the `approvals.prune` job keeps them from piling up.

## 📄 License

Apache License 2.0 — see [LICENSE](./LICENSE). Notices in [NOTICE](./NOTICE).

## 🔗 Related Repositories

Private GitLab (`zebra-ops` group):

| Repo | Role |
|---|---|
| [zebra-admin](https://gitlab.com/zebra-ops/zebra-admin) | Frontend console |
| [zebra-gateway](https://gitlab.com/zebra-ops/zebra-gateway) | Gateway (auth + reverse proxy) |
| [zebra-rbac](https://gitlab.com/zebra-ops/zebra-rbac) | Identity and permission centre |
| [zebra-cicd](https://gitlab.com/zebra-ops/zebra-cicd) | Release / Kubernetes execution hub |
| [zebra-rag](https://gitlab.com/zebra-ops/zebra-rag) | Knowledge base and retrieval |
| [zebra-agent](https://gitlab.com/zebra-ops/zebra-agent) | AI layer: MCP tool surface + assistant |
| [zebra-alert](https://gitlab.com/zebra-ops/zebraalert) | Alert intake and response |
| [zebra-job](https://gitlab.com/zebra-ops/zebrajob) | Scheduler and orchestration (this repo) |
| [zebra-ops](https://gitlab.com/zebra-ops/zebraops) | Project front door + one-command demo stack |
| [zebra-web](https://gitlab.com/zebra-ops/zebraweb) | Marketing site |
