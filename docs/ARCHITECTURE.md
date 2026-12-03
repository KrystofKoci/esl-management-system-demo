# Architecture

This document explains the principles behind the system and the decisions that shaped it. It stays at the level of concepts. It does not describe any particular customer or deployment.

![Architecture overview](architecture.svg)

## Design principles

1. **The business system owns the truth about prices.** This platform does not replace a retailer's ERP or point of sale. It takes the approved price, builds its own canonical state and carries it to the shelf.
2. **Sent is not the same as shown.** A successful send call never marks a label as up to date. Only an independent readback from the device can do that.
3. **Hardware is replaceable.** No vendor is hardcoded. All devices are reached through one adapter interface.
4. **One store's problem stays in that store.** Outages, slow gateways and retries are isolated per store and per connection.
5. **Operators see exceptions.** At network scale nobody reads a list of healthy devices. The dashboard counts what is healthy and lists what is not.
6. **Every change is attributable.** User actions and automatic actions are recorded with who or what performed them.

## Components

| Component | Responsibility |
|---|---|
| Web frontend | Operator dashboard, product and label management, templates, campaigns, audit log |
| Backend API | Business rules, authentication and authorisation, tenant scoping, job creation, audit |
| Database | Durable source of truth: products, prices, devices, desired and confirmed state, jobs, events |
| Broker and cache | Task queues, distributed locks, rate limits |
| Background workers | Update pipeline, dispatching, retries, reconciliation, health polling |
| Scheduler | Periodic tasks: polling, reconciliation, cleanup of expired leases |
| Device adapter layer | Translates generic operations into a vendor's protocol |
| Simulator | A full adapter implementation with fault injection, used for development, tests and load runs |

## Lifecycle of a price change

```mermaid
sequenceDiagram
    participant Src as Source data / operator
    participant API as Backend API
    participant DB as Database
    participant W as Workers
    participant Ad as Adapter
    participant L as Gateway and label

    Src->>API: New price
    API->>DB: Save price, set desired state
    API->>DB: Create update job, write audit entry
    API-->>Src: Accepted
    W->>DB: Pick a fair batch of pending items
    W->>Ad: Update display
    Ad->>L: Push content
    L-->>Ad: Accepted
    Note over W,L: Accepted is not confirmed
    W->>Ad: Read back status
    Ad->>L: Query what is displayed
    L-->>Ad: Current content
    W->>DB: Confirmed state matches desired: mark in sync
    W->>DB: No match or no answer: retry with backoff
```

## State model

Each device carries two states side by side:

- **Desired state:** what the label should show, with a version and a fingerprint of the rendered content.
- **Confirmed state:** what the label last proved it shows, with the level of confirmation.

A device is in sync only when the confirmed fingerprint matches the desired one. Comparing fingerprints instead of prices catches a case that is easy to miss: the same price on a different template or with a different promotion flag.

## Dispatching and failure handling

- **Fair dispatch.** Work is taken in batches with limits per store and per connection, so a large update in one store cannot block price changes elsewhere.
- **Retries with backoff.** Transient failures are retried on a growing interval. Permanent failures are classified and surfaced to the operator.
- **Circuit breaker.** When a connection keeps failing, the system stops sending, probes periodically, and resumes in a controlled way.
- **Reconnect without a storm.** When a store comes back online, queued work is released within batch limits to protect the gateway and the radio network.
- **Reconciliation.** A periodic job compares desired and confirmed state and repairs drift.
- **De-duplicated alerts.** Offline and low battery events fire on a state transition, not on every polling cycle.

## Multi-tenancy and access

- Every table that holds customer data is scoped to a tenant, and every query goes through that scope.
- Roles limit what a user can do and which stores they can see.
- Cross-tenant access returns "not found", so the existence of another tenant's data is never revealed.
- Integration credentials are stored encrypted and referenced indirectly, never kept in plain configuration.

## Decisions and trade-offs

| Decision | Why | Cost |
|---|---|---|
| Readback before confirmation | A wrong shelf price is the worst failure the system can have | An extra round trip per update |
| Adapter interface plus simulator first | Development and load testing do not wait for hardware | The real adapter still needs a hardware lab to prove |
| PostgreSQL as the durable source, Redis only for transport | A lost queue must never lose a price change | Workers re-read state from the database |
| A price save never fails because of hardware | Business data must not depend on a radio link | Eventual consistency between price and shelf, made visible in the UI |
| Summary views for the dashboard | Reading totals per store scales, scanning every device does not | Summaries have to be kept current |

## Known limits

- All results so far come from the simulator. Physical hardware will bring its own limits on batch size, radio capacity and timing.
- Scale figures are software evidence, not a certification of a production deployment.
- Production hosting, high availability and a professional security review are separate steps before a real rollout.
