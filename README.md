# ESL Management System

A multi-tenant web platform that keeps electronic shelf labels (ESL) in a retail chain in sync with current prices. A price change travels from the source data to the physical label, and the system only reports it as done after the label itself confirms what it shows.

**Stack:** Python · FastAPI · PostgreSQL · Redis · Celery · Next.js · React · TypeScript · Docker

![Architecture: how a price change reaches a confirmed shelf label](docs/architecture.svg)

## At a glance

- **Full-stack system built end to end by one developer:** REST API, background processing, database design, web dashboard, deployment.
- **2,600+ automated backend tests** plus end-to-end browser tests. Bugs are fixed with a failing test first.
- **Load tested with 250,000 simulated labels** across many stores, against pass/fail criteria defined before the run.
- **Vendor-independent by design.** Label hardware sits behind one adapter interface, so a new vendor is a new adapter and the core stays untouched.
- **Multi-tenant and audited.** Tenant isolation, role-based access and an audit trail of who changed what.

> Status: the platform runs against a built-in device simulator. Connecting physical vendor hardware is the next step. This repository is a portfolio showcase with demo data only.

<!-- TODO: add 2-3 screenshots (dashboard, label detail with timeline, audit log) to docs/screenshots/ and link them here. -->

## The problem

A grocery chain changes thousands of prices a week. Paper labels mean printing, sorting and walking the aisles, and a shelf price that differs from the checkout price is both a customer complaint and a legal risk. Electronic labels remove the paper, but they add a harder question: how do you know that every label in every store really shows the right price?

This system answers that question. It treats "we sent the update" and "the label shows it" as two different facts.

## How it works

1. **A price changes**, through an import from the retailer's business system or a manual edit.
2. **The backend records the desired state** and creates an update job. The price save never depends on the hardware being reachable.
3. **Workers dispatch updates in fair batches** per store, so one busy or broken store cannot starve the others.
4. **The adapter layer talks to the store gateway**, which pushes the content to the label.
5. **A separate readback confirms** what the label displays. Only then is the device marked in sync.
6. **Everything lands in the audit log and the dashboard**, which shows exceptions (offline, failed, out of sync, low battery) instead of thousands of healthy rows.

More detail in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## Engineering highlights

| Area | What was done |
|---|---|
| Correctness | Desired and confirmed state are stored separately. A content fingerprint detects a label that shows the right price with the wrong layout. |
| Resilience | Retries with backoff, a circuit breaker per connection, and controlled recovery after a store comes back online, without a retry storm. |
| Fairness | A dispatcher with per-store batch limits and budgets, verified under stress tests. |
| Multi-tenancy | Every query is tenant-scoped. Isolation is covered by dedicated tests at the HTTP level. |
| Observability | Health checks, offline and battery alerts with de-duplication, a per-device history timeline, and a performance harness. |
| Data safety | Database migrations are verified in three passes: upgrade, downgrade, upgrade again. Backup and restore have a tested runbook. |
| Extensibility | Hardware vendors, source-data providers and label templates are pluggable. A full device simulator can inject faults: timeouts, delayed confirmations, rate limits, offline gateways. |

## Tech stack

| Layer | Technology |
|---|---|
| Frontend | Next.js (App Router), React, TypeScript, Tailwind CSS |
| API | Python, FastAPI, SQLAlchemy, Alembic |
| Async processing | Celery workers, Celery Beat scheduler |
| Data | PostgreSQL, Redis |
| Auth and security | JWT access and refresh tokens, role-based access control, TOTP two-factor login, encrypted secrets, rate limiting |
| Testing | pytest, Playwright, load and soak tests against the simulator |
| Delivery | Docker Compose, deployable to cloud or on-premises |

## Testing and quality

- **Unit and integration tests** cover state transitions, tenant isolation, access control, the update pipeline and the adapter contract.
- **End-to-end tests** drive the real UI through the main operator workflows.
- **Scale runs** use the simulator to model a whole retail network and measure latency, throughput, queue age and database behaviour.
- **Overnight soak and stress runs** found two real dispatcher defects before any hardware was involved. Both were reproduced with a failing test, fixed, and kept as regression tests.
- **Dependency and security scanning** fails closed: no data means a failed check, not a silent pass.

## Running locally

Requirements: Docker and Docker Compose.

```bash
cp backend/.env.example backend/.env
docker compose up --build
```

Then open the web app at `http://127.0.0.1:3000` (the API listens on `http://127.0.0.1:8000`). The development seed in `backend/app/seed.py` creates a demo tenant with a demo admin account. Its credentials are development-only defaults.

```bash
docker compose exec backend pytest -q
```

## Roadmap

- First physical hardware adapter and a hardware lab test
- Read-only connector to a retailer's source systems, then shadow mode
- Store-level, regional and network-level dashboard views
- Price compliance checks (unit price, lowest recent price for discounts)

## How it was built

I designed the architecture, wrote the specifications and made the engineering decisions. Implementation used AI coding agents in a strict loop: a written ticket with acceptance criteria, an agent implementation, an independent review, and a mandatory pass or fail result before the next ticket. Nothing was merged on trust. The test suite and the review gate are what make that speed safe.

## About

Built by Kryštof Kočí, full-stack developer focused on custom systems, automation and AI agents.

Contact: kryspinkoci7@gmail.com

## License

Copyright © 2026 Kryštof Kočí. All rights reserved. The code is published for portfolio review. See [LICENSE](LICENSE).
