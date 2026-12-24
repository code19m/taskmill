# Documentation

taskmill runs background tasks for Go from your PostgreSQL database. Tasks
commit with your data, run at least once, and survive a crashed worker.

## Where do you want to start?

| I want to… | Go to |
|---|---|
| Decide if taskmill fits my project | [Why taskmill](start/why-taskmill.md) |
| Run my first task in 15 minutes | [Quickstart](start/quickstart.md) |
| Fit taskmill to my monolith, modules, services, serverless functions, regions, or tenants | [Fit taskmill to your architecture](start/architectures.md) |
| Learn by building a small shop, step by step | [Tutorial](tutorial/README.md) |
| Understand how it works | [How it works](concepts/how-it-works.md) |
| Use a feature: retries, schedules, the outbox… | [Guides](guides/README.md) |
| Find the best way to do something | [How do I…?](recipes/README.md) |
| Go to production | [Production checklist](production/checklist.md) |
| Fix a problem | [Troubleshooting](production/troubleshooting.md) |
| Look up a function, a type, a default, a limit, or an error | [API on pkg.go.dev](https://pkg.go.dev/github.com/code19m/taskmill) |
| Look up a log line, a metric, a timing, or the `taskmill-ui` command | [Reference](reference/README.md) |
| Contribute | [CONTRIBUTING.md](../CONTRIBUTING.md) and [How taskmill is built](design/README.md) |

## Learning path

New to taskmill? Follow these steps in order. First you run a finished
program, then you build it yourself, and then you read why it works. After
that, open a [guide](guides/README.md) when you need a feature.

| Step | Page | What you do | Time |
|---|---|---|---|
| 1 | [Why taskmill](start/why-taskmill.md) | Decide if it fits | 5 min |
| 2 | [Quickstart](start/quickstart.md) | Run a finished shop, and watch it in the dashboard | 15 min |
| 3 | [Tutorial](tutorial/README.md) | Build that shop yourself, in seven parts of 10 to 15 minutes | 85 min |
| 4 | [How it works](concepts/how-it-works.md) | See the parts in one picture | 5 min |
| 5 | [Guarantees](concepts/guarantees.md) | Learn why your handler may run twice | 5 min |
| 6 | [Production checklist](production/checklist.md) | Check your app before it goes live | 3 min |

## All pages

### [Get started](start/README.md)

- [Why taskmill](start/why-taskmill.md)
- [Fit taskmill to your architecture](start/architectures.md)
- [Quickstart](start/quickstart.md)

### [Tutorial](tutorial/README.md)

- [Part 1: Your first task](tutorial/1-first-task.md)
- [Part 2: Tasks with your data](tutorial/2-tasks-with-your-data.md)
- [Part 3: When a task fails](tutorial/3-when-a-task-fails.md)
- [Part 4: Queues, delays, and schedules](tutorial/4-queues-delays-schedules.md)
- [Part 5: The outbox](tutorial/5-outbox.md)
- [Part 6: Test it](tutorial/6-test-it.md)
- [Part 7: Ready to ship](tutorial/7-ready-to-ship.md)

### [Concepts](concepts/README.md)

- [How it works](concepts/how-it-works.md)
- [Task lifecycle](concepts/task-lifecycle.md)
- [Guarantees](concepts/guarantees.md)
- [Glossary](concepts/glossary.md)

### [Guides](guides/README.md)

- [Set up the database and client](guides/setup.md)
- [Define tasks](guides/define-tasks.md)
- [Enqueue tasks](guides/enqueue.md)
- [Use your own transactions](guides/transactions.md)
- [Handle tasks](guides/handle-tasks.md)
- [Retries and errors](guides/retries-and-errors.md)
- [Handle tasks in batches](guides/batch-handlers.md)
- [Add middleware](guides/middleware.md)
- [Workers and queues](guides/workers-and-queues.md)
- [Task order and FIFO groups](guides/ordering.md)
- [Avoid duplicate tasks](guides/deduplication.md)
- [Run tasks on a schedule](guides/schedules.md)
- [Publish events with the outbox](guides/outbox.md)
- [The dashboard](guides/dashboard.md)
- [Manage tasks from code](guides/operations-api.md)
- [Logs, traces, and metrics](guides/observability.md)
- [Test your code](guides/testing.md)

### [How do I…?](recipes/README.md)

- [Do work once](recipes/do-work-once.md)
- [Call a rate-limited API](recipes/call-a-rate-limited-api.md)
- [Keep order per key](recipes/keep-order-per-key.md)
- [Share a queue fairly between customers or tenants](recipes/share-a-queue-between-customers.md)
- [Keep at most one waiting task per key](recipes/one-waiting-task-per-key.md)
- [Cancel or replace a delayed task](recipes/cancel-a-delayed-task.md)
- [Run a task at each customer's local time](recipes/run-at-each-customers-local-time.md)
- [Move a cron job to a schedule](recipes/move-a-cron-job-to-a-schedule.md)
- [Consume from a broker](recipes/consume-from-a-broker.md)
- [Change a task safely](recipes/change-a-task-safely.md)
- [Run long tasks](recipes/run-long-tasks.md)
- [Recover from an incident](recipes/recover-from-an-incident.md)
- [Organize tasks by module](recipes/organize-tasks-by-module.md)
- [Split work across services](recipes/split-across-services.md)
- [Work with other languages](recipes/work-with-other-languages.md)
- [One dashboard for many services](recipes/one-dashboard-for-many-services.md)
- [Use your own migration tool](recipes/use-your-migration-tool.md)

### [Run in production](production/README.md)

- [Production checklist](production/checklist.md)
- [Database](production/database.md)
- [Connection poolers](production/connection-poolers.md)
- [Backups, failover, and replicas](production/backups-and-failover.md)
- [Deploys](production/deploys.md)
- [Kubernetes](production/kubernetes.md)
- [Autoscaling](production/autoscaling.md)
- [Capacity planning](production/capacity.md)
- [Monitoring](production/monitoring.md)
- [Security](production/security.md)
- [Troubleshooting](production/troubleshooting.md)
- [Upgrading](production/upgrading.md)

### [Reference](reference/README.md)

- [Packages](reference/packages.md)
- [Configuration](reference/configuration.md)
- [Errors](reference/errors.md)
- [The `taskmill-ui` command](reference/taskmill-ui.md)
- [Dashboard pages](reference/dashboard-pages.md)
- [Log messages](reference/log-messages.md)
- [Metrics and traces](reference/metrics.md)
- [Fixed timings and limits](reference/defaults-and-limits.md)
- [Compatibility](reference/compatibility.md)
- [Performance](reference/performance.md)

### [How taskmill is built](design/README.md)

These pages are for contributors.

- [Task lifecycle and guarantees](design/task-lifecycle.md)
- [Storage schema](design/schema.md)
- [Key statements](design/schema-statements.md)
- [Lists and counts](design/schema-lists.md)
- [Lists by creation time](design/schema-creation-order.md)
- [Operator actions](design/schema-operations.md)
- [FIFO groups and deduplication](design/schema-groups.md)
- [Maintenance and notifications](design/schema-maintenance.md)
- [Queue statistics and health](design/schema-statistics.md)
- [Rows that taskmill did not write](design/schema-rows.md)
- [Schema migrations](design/schema-migrations.md)
- [How the dashboard is built](design/dashboard.md)
- [The API's shape](design/api-shape.md)
- [Dependencies and modules](design/dependencies.md)
- [Benchmarks](design/benchmarks.md)
- [Releasing](design/releasing.md)
- [Writing docs](design/writing-docs.md)
- [Writing doc comments](design/writing-godoc.md)

### Contribute

- [CONTRIBUTING.md](../CONTRIBUTING.md): setup, tests, and pull requests

## See also

- [API reference](https://pkg.go.dev/github.com/code19m/taskmill) on pkg.go.dev
- [Shop example](../examples/shop/README.md): most features in one small program
- [Changelog](../CHANGELOG.md): what changed in each release
- [llms.txt](../llms.txt): every package and every page in one line each, for tools and AI agents

**Next:** [Get started](start/README.md)
