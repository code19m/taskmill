# How taskmill is built

This section is for contributors. It explains how taskmill works inside, what
it promises, and why it is built this way.

New to taskmill? Read [How it works](../concepts/how-it-works.md) and
[Guarantees](../concepts/guarantees.md) first, then
[CONTRIBUTING.md](../../CONTRIBUTING.md) before your first pull request.

## What to read first

| Order | Page | Read it to learn |
|---|---|---|
| 1 | [Task lifecycle and guarantees](task-lifecycle.md) | The contract: every state change, the invariants, and how each guarantee is kept |
| 2 | [Storage schema](schema.md) | The tables and indexes, and the reasoning behind them |
| 3 | [Key statements](schema-statements.md) | The statements that enqueue, fetch, and complete tasks, and record their failures |
| 4 | [Lists and counts](schema-lists.md) | The statements that list and count tasks, and why dead and canceled tasks come by finish time |
| 5 | [Lists by creation time](schema-creation-order.md) | Why a list with a range of creation times has an order and two indexes of its own, and what they cost |
| 6 | [Operator actions](schema-operations.md) | The statements that retry, cancel, and delete tasks, one or many |
| 7 | [FIFO groups and deduplication](schema-groups.md) | How a group keeps its order, and how a dedupe key admits one task |
| 8 | [Maintenance and notifications](schema-maintenance.md) | What the maintainer runs, and how workers are woken |
| 9 | [Queue statistics and health](schema-statistics.md) | How the maintainer counts the queues, what lag leaves out, what probes and autoscalers read, and how workers add the activity |
| 10 | [Rows that taskmill did not write](schema-rows.md) | Which rows taskmill supports, which values the tables refuse, and which guards contain the others |
| 11 | [Schema migrations](schema-migrations.md) | How `Migrate` changes a busy schema: one process at a time, indexes built online, and a guard for the older migrations that block writes |
| 12 | [How the dashboard is built](dashboard.md) | What its pages and its script may use, how a page stays live, and how it fits into the page of another application |
| 13 | [The API's shape](api-shape.md) | Why each point of the API has its shape, and when we look at it again |
| 14 | [Dependencies and modules](dependencies.md) | Why pgx is the only dependency, why OpenTelemetry, the ORM examples, and the browser tests have modules of their own, and how to add a dependency |
| 15 | [Benchmarks](benchmarks.md) | The performance targets, how we measure them, and the latest results |
| 16 | [Releasing](releasing.md) | How the project team publishes a version |
| 17 | [Writing docs](writing-docs.md) | The style guide and the page templates |
| 18 | [Writing doc comments](writing-godoc.md) | What a doc comment holds, and how godoc and the pages share the work |

**Each page gives its decisions next to the mechanism that they explain:**
what is so, why, and the options that we rejected. These pages are the home
of "why". One reason lives with its policy instead:
[Compatibility](../reference/compatibility.md#supported-go-and-postgresql-versions)
says why taskmill supports the versions that it does.

## Decisions

The main decisions, the page that holds each one's reasons, and what would
make us look at it again:

| Decision | Page | What would reopen it |
|---|---|---|
| The outbox is a package on the engine, in the core module | [Why the outbox is a package on the engine](#why-the-outbox-is-a-package-on-the-engine) | Volumes around 100,000 messages a second, which need a storage of its own behind the same API; or a dependency of its own, which makes it a module |
| pgx is the only direct dependency | [Dependencies and modules](dependencies.md) | A need that the standard library and pgx cannot meet, with its reason recorded there |
| The tables are internal: only `migrations` is public | [The product shape](#the-product-shape) | Users who need a SQL function to enqueue from other languages or from triggers |
| Scalers read `Client.Queues` or the gauges, never the tables | [Queue statistics and health](schema-statistics.md#scalers-read-clientqueues-or-the-gauges-never-the-tables) | A scaling need that neither path meets |
| A notification wakes every worker of its queue | [Maintenance and notifications](schema-maintenance.md#notifications) | Empty fetches that cost the database more than a coordinator would |
| The heartbeat comes every 5 seconds, not with every wake | [Maintenance and notifications](schema-maintenance.md#notifications) | Schemas in one database that no longer pay for each other's notifications |
| Migrations build indexes online, while `Migrate` holds the lock of `migrations` in a second connection | [Schema migrations](schema-migrations.md#online-steps) | An index of the history, which PostgreSQL cannot build concurrently on a partitioned table; or a schema change other than an index that blocks writes |
| The querier interfaces, the untagged result types, `ui.New` and its hook, a missing result, and the names | [The API's shape](api-shape.md#when-we-look-at-a-point-again) | The condition of each point, in the table there |
| A retry takes back the dedupe key that its cancel freed | [Operator actions](schema-operations.md#a-retry-takes-its-dedupe-key-back) | A dedupe promise that ends at the cancel, if users would rather have a retry that never conflicts |
| The maintainer compares the workers' schedules, by a hash of each definition | [Maintenance and notifications](schema-maintenance.md#maintenance) | Schedules that a deploy step stores once, instead of each worker defining them |
| The dashboard is rendered on the server, with no framework | [How the dashboard is built](dashboard.md) | A dashboard that grows far beyond five pages, or needs a JSON API anyway |

## Change the docs with the code

A change to documented behavior updates the docs in the same pull request:
the user docs in `docs/`, the godoc, these design pages, and CHANGELOG.md. If
the change goes against a decision on a design page, change that page in the
same pull request, and say why in it. Teams run taskmill in production from
these docs, so they must match the code.

## The product shape

taskmill is one engine, the `taskmill` package, with focused packages on top
of it. The packages use only the engine's public API, plus small internal
helpers such as UUID generation.

In this diagram, each arrow points to a package that the other one uses:

```mermaid
flowchart BT
    E["taskmill: the engine"]
    O["outbox"] --> E
    U["ui: the dashboard"] --> E
    T["taskmilltest"] --> E
    C["cmd/taskmill-ui"] --> U
    M["otel: a module of its own"] --> E
    M --> O
```

- **One Go module, except `otel`.** Everything is in one module, except the
  OpenTelemetry integration, which has a module of its own. Integrations
  that need third-party modules, such as broker clients, live in separate
  modules too, never in the core. They build on the core's middleware for
  enqueues and attempts. [Dependencies and modules](dependencies.md) has
  the rule and its reasons.
- **The outbox is a package on the engine, not a project.** The section
  [below](#why-the-outbox-is-a-package-on-the-engine) explains why.
- **The tables are internal,** so that they can change. Only the
  `migrations` table is public, for teams that apply migrations with their
  own tools. A stable SQL function to enqueue from other languages or from
  triggers can come once users need it.

### Why the outbox is a package on the engine

A service that publishes to a message broker needs a transactional outbox:
it stores the message in the same transaction as the business data, and
then publishes it reliably and in order. An outbox needs almost everything
that the engine has: rows written in the caller's transaction, safe
concurrent fetching, leases and lease tokens, retries and dead tasks, order
per key, batching, notifications, the election of a maintainer, migrations,
and monitoring. These are the hardest parts to get right. But outbox users
think in topics, keys, and messages, not in tasks and handlers.

| Option | Why, or why not |
|---|---|
| A separate project with its own engine | The hardest parts would be built twice, and a service that needs both would run two systems |
| Outbox features mixed into the engine's API | One API would speak of tasks and handlers, and of topics, keys, and messages |
| **A package on top of the engine** | Chosen. `outbox` is built on the engine's public API, and speaks of topics, keys, and messages. Users implement a small publisher interface with the broker client of their choice |

What follows:

- **There is one engine to make correct.** A service that needs background
  tasks and an outbox runs one system, with one schema and one dashboard.
- **The outbox tests the engine's API.** If the outbox cannot be built
  cleanly on the public API, the API is wrong.
- **The engine provides what the outbox needs:** FIFO groups, batch
  handlers, permanent failures, and deleting tasks on completion.
- **It is a package of the core module, not a module of its own,** because
  it has no dependency of its own. It becomes a module only if that
  changes. Ready-made broker adapters need a broker's client, so they are
  separate modules.
- **Another storage model can come later.** At very high volumes, around
  100,000 messages per second, rows that are only appended and read in
  order are faster. The outbox API hides its storage, so such an engine can
  be added without changing users' code.

## Out of scope

Some features are out of scope on purpose: workflows, being a message
broker, exactly-once delivery across systems, users and roles in the
dashboard, databases other than PostgreSQL, and a command-line tool for
operations. [Why taskmill](../start/why-taskmill.md) lists them. Read it
before you propose a large feature.

## See also

- [CONTRIBUTING.md](../../CONTRIBUTING.md): set up, test, and send a change
- [How it works](../concepts/how-it-works.md): the user's view of the same
  design
- [Package docs on pkg.go.dev](https://pkg.go.dev/github.com/code19m/taskmill)

**Next:** [Task lifecycle and guarantees](task-lifecycle.md)
