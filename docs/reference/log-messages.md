# Log messages

Every line that taskmill logs: its level, what it means, and what to do.
Search this page for the message you see.

## Where logs go

taskmill logs through `log/slog`. Without a logger, it logs nothing.

| Part | Logger | Default |
|---|---|---|
| A client, and the workers built on it | `ClientConfig.Logger` | Nothing is logged |
| `Migrate` | `MigrateConfig.Logger` | Nothing is logged |
| The dashboard, from the `ui` package | `ui.Config.Logger` | Nothing is logged |
| The `taskmill-ui` command | Text lines on standard error, at Info and above. JSON lines with `TASKMILL_UI_LOG_FORMAT=json` | — |

> [!TIP]
> Pass your app's logger to all three configs, and run at Info. Send Error
> lines to a person. Watch Warn lines that repeat.

## Levels

Each message has one level, chosen by what it asks of you.

| Level | Meaning | What you do |
|---|---|---|
| Error | Something needs a person: a task is dead, an operation has failed for a minute, a privilege is missing, or the workers' schedules differ. | Act on each one. |
| Warn | Something failed or looks wrong, but taskmill continues and recovers by itself. | Act if it repeats or lasts. |
| Info | Lifecycle: a worker starts or stops, the [maintainer](../concepts/glossary.md#maintainer) changes, a migration runs, an operation recovers, someone acts in the dashboard. | Nothing. Keep these lines if you need a record of what was done in the dashboard. |
| Debug | Routine events of single tasks, such as a retry. | Turn it on to follow one kind's retries. |

## Attributes

The same key always means the same thing.

| Key | Value |
|---|---|
| `task_id`, `kind`, `queue`, `attempt` | The task, its kind and queue, and the attempt number |
| `worker_id` | The worker. Every line from a worker has it |
| `error` | What went wrong |
| `duration` | How long something took |
| `operation`, `failures` | A repeated operation, and how often it failed (see below) |
| `tasks`, `task_ids` | How many tasks a line is about, and the IDs of up to 20 of them |
| `retry_in` | The wait before the next attempt |
| `released` | Tasks given back to their queue at shutdown |
| `queues`, `kinds`, `group`, `partition`, `schemas` | Names of queues, kinds, a FIFO group, a history partition, schemas |
| `workers`, `missing_here`, `missing_there`, `defined_differently` | Workers whose schedules differ from the maintainer's, and the names of those schedules (see [The maintainer](#the-maintainer)) |
| `max_conns`, `concurrency`, `timeout` | Settings named by the line |
| `version`, `name` | A migration, or the version of `taskmill-ui` |
| `action`, `target`, `skipped`, `path`, `page` | The dashboard's actions and requests |
| `addr`, `prefix`, `read_only` | The settings of `taskmill-ui` |

No line shows a task's payload or metadata. A connection error shows what pgx
reports, such as the host, user, and database, but never the password. For
that, a connection URL must percent-encode its password:
[Security](../production/security.md#keep-secrets-out-of-tasks-and-errors)
says how.

**Keep secrets out of your errors.** A handler's error is logged as the
handler returned it, so a token or a card number in an error appears in your
logs.

## Operations that repeat

A worker repeats some operations all the time, such as fetching tasks. While
the database is down, they fail at every try. To keep the log small, each
operation logs only three kinds of lines about one incident:

```mermaid
flowchart LR
    A["operation failed<br/>(Warn)"] --> B["operation still failing<br/>(Error, at most once a minute)"]
    B --> C["operation recovered<br/>(Info)"]
    A --> C
```

The `operation` attribute names it. `failures` counts the failures of the
incident, and `duration` runs from its first failure to its last. An
incident lasts while failures come less than a minute apart, even with some
successes between them.

| Operation | What it does | How often | If it keeps failing, check |
|---|---|---|---|
| `fetch tasks` | Takes tasks of the queue in `queue` | Every poll, and on each [notification](../concepts/glossary.md#notification) | The database |
| `renew leases` | Renews the [leases](../concepts/glossary.md#lease) of running tasks | Every third of `LeaseDuration`, every thirtieth of it while renewals fail, and after a fetch that took longer or ran out of time | The database, and the pool size |
| `record check-in` | Notes in the database that the worker is alive, at its [check-in](../concepts/glossary.md#check-in) | Every third of `LeaseDuration` | The database |
| `record results` | Saves the results of finished attempts | After each attempt | The database. If `error` says `lock timeout`, a transaction holds a FIFO group's row for long, such as one that enqueues into the group: the worker tries again until it is free |
| `load queue settings` | Reads pauses and limits of the queues. A worker fetches no tasks before its first read worked | When the worker starts, then every 10 seconds. While the first read fails, again after 0.1 to 10 seconds | The database, and the role's right to read `queues` |
| `record activity` | Writes the counts for the charts | Every 10 seconds | The database |
| `listen for notifications` | Keeps the connection that receives notifications. Idle queues poll every `PollInterval` meanwhile | On failure, again after 1 to 30 seconds | `ListenConfig`, and any proxy in between |
| `elect maintainer` | Takes or keeps the maintainer role | Every second on the maintainer, and every 2 to 3 seconds on the other workers | The database |
| `promote due tasks` | [Promotes](../concepts/glossary.md#promote) delayed tasks and retries | As they come due | The database |
| `wake queues` | Notifies queues whose tasks wait, and sends the [heartbeat](../concepts/glossary.md#heartbeat) | Every second | The database |
| `rescue expired leases` | [Rescues](../concepts/glossary.md#rescue) the tasks of workers that lost their leases | Every second | The database |
| `run schedules` | Enqueues due schedule runs | Every second | The database. If `error` starts with `panic:`, the schedule's args failed to encode, or an enqueue middleware panicked: the stack says where. The run waits, and goes once the code works |
| `refresh statistics` | Counts tasks for `Client.Queues` | Every 10 seconds | The database |
| `apply retention` | Prepares history partitions, and deletes old history and rows | Every minute | That the role that runs workers owns the taskmill tables. If `error` says `detach …: timeout`, a long transaction, such as a backup, uses the history: the maintainer tries again every minute |
| `delete removed schedules` | Deletes stored schedules that are gone from the code | Every minute | The database |
| `compare schedules` | Reads the schedules of the other workers, to compare them with the maintainer's | Every minute | The database |

`elect maintainer` runs on every worker that takes part in the election.
The eight operations after it run only on the maintainer.

## Messages

Messages are grouped by the part that logs them. Attributes are in
backticks.

### Repeated operations

| Message | Level | What it means | What to do |
|---|---|---|---|
| `operation failed` | Warn | An operation started to fail. `error` says why. The worker tries again by itself. | Nothing yet. |
| `operation still failing` | Error | It has failed for a minute or more. | Fix what `error` names, often the database or a privilege. See the table above. |
| `operation recovered` | Info | It works again. | Nothing. |

### Worker lifecycle

| Message | Level | What it means | What to do |
|---|---|---|---|
| `the pool has fewer connections than the worker's total Concurrency plus 5; see https://github.com/code19m/taskmill/blob/main/docs/production/database.md#size-the-connection-pool` | Warn | `Run` started with a pool of `max_conns` connections, fewer than `concurrency`, the sum of its queues' `Concurrency`, plus 5. Handlers that share the pool can take every connection, and the worker's fetches, completions, and failed attempts wait for them. Nor does the worker keep a connection in reserve for its renewals: they wait too, leases can run out, and tasks run twice. pgx's default size, the larger of 4 and the number of CPUs, is below the default `Concurrency` of 10. | Raise the pool's `MaxConns`, for example with `pool_max_conns` in the URL. See [Database](../production/database.md#size-the-connection-pool). |
| `worker started` | Info | `Run` started, and reads the queues in `queues`. | Nothing. |
| `the worker does not read the default queue of these registered kinds` | Warn | The worker has handlers for `kinds`, but does not read their default queues. Their tasks wait for another worker. | Add the queues to `WorkerConfig.Queues`, or run a worker that reads them. |
| `worker stopping; waiting for running tasks` | Info | `Run`'s context ended while `tasks` tasks ran. It waits up to `timeout` for them. A worker that runs no task does not log this line. | Nothing. |
| `handler ignored its context; abandoning its attempt` | Warn | A handler did not return within 5 seconds after its context was canceled, by its `Timeout`, a cancel of its task, or a lost lease, which `error` names. The attempt ends as that cause says: a timeout fails it, and a cancel cancels the task. The handler may still be running, while its task runs again. | Make the handler return when its context ends. |
| `handler ignored its context; its task keeps running because its queue has a MaxRunning limit` | Warn | The same, in a queue with a `MaxRunning` limit. The attempt is not abandoned: its task would run again beside the handler, beyond the limit. It stays running, and counts, until the handler returns. | Make the handler return when its context ends. |
| `handler ignored shutdown; releasing its task` | Warn | A handler did not return within 5 seconds after its context was canceled. Its task goes back to the queue and runs again. The handler may still be running. | Make the handler return when its context ends. |
| `worker stopped` | Info | `Run` returned. `released` tasks went back to their queues. | Nothing. |
| `unregister worker failed` | Warn | The stopped worker could not remove itself from the list of workers. It stays listed, as stale, until the maintainer removes it: after 5 minutes, or twice its `LeaseDuration` if that is longer. | Nothing, unless it repeats: then check the database. |
| `worker was removed as stale; registering again` | Warn | The worker made no check-in for 5 minutes, and for twice its `LeaseDuration`, for example while its machine slept, so the maintainer removed it. It registers again and continues. | Find out what paused the process. |

### Tasks and attempts

| Message | Level | What it means | What to do |
|---|---|---|---|
| `attempt failed; retrying` | Debug | The handler failed. The task runs again in `retry_in`. Also has `attempt`, `error`, and `duration`. | Nothing. |
| `attempt failed; the task is dead` | Error | The task failed permanently: no attempts left, `Permanent`, a payload or a row that did not decode, or no handler within `NoHandlerWait`, an hour by default. Also logged when the last attempt's worker lost its lease. | Fix the cause. Then retry the task, or delete it. A dead task [halts its FIFO group](../concepts/glossary.md#halted-group). |
| `no handler for task kind; its tasks wait for a worker that has one` | Warn | This worker has no handler for `kind`. Its tasks wait for a worker that has one, up to `NoHandlerWait`, an hour by default, without using attempts. Logged at most once a minute for each kind: `tasks` counts the tasks that began to wait since the last line. | Normal during a rolling deploy. Otherwise, give every worker of the queue the same handlers. |
| `no handler for task kind; snoozing` | Debug | The same, for each task and each snooze, with `task_id`. | Nothing. |
| `the pool was full, so the worker waited for a connection; handlers that share it, or statements that wait for the database or a pooler, hold its connections` | Warn | All `max_conns` connections of the pool were in use, so a statement of the worker waited `duration` for one: a fetch, a completion, the record of another outcome, a renewal, or a check-in. Tasks then start and end late. If the pool has the worker's total `Concurrency` plus 5 connections, a renewal or check-in waits a thirtieth of the lease at most, and then uses a connection that the worker keeps in reserve. After a failover, connections that stopped answering fill it too: a check of the idle ones holds them for a thirtieth of the lease at most, and pgx keeps the place of each for up to 15 seconds while it closes it. Logged at most once a minute. | It depends on what holds the connections. Handlers that share the pool: raise its `MaxConns`, for example with `pool_max_conns` in the URL, or give handlers a pool of their own ([Database](../production/database.md#size-the-connection-pool)). A pooler in transaction mode, whose own pool handler transactions fill: neither helps, so give taskmill's pool server connections of its own ([Connection poolers](../production/connection-poolers.md#size-the-poolers-pool)). If the log also shows `operation failed` for the worker's operations, the database or the network does not answer: fix that. |
| `attempt lost its lease; canceling it` | Warn | The worker could not renew the lease in time: no renewal succeeded for a whole `LeaseDuration`, or the database said that the task was taken. The task may already run on another worker. The worker also logs it when it fetches a task again while its own older attempt still runs: the task was rescued meanwhile, and the older attempt is canceled. | Check the database. |
| `fetch gave up waiting for the queue's row` | Debug | A fetch from `queue`, which has a `MaxRunning` limit, waited 1 second for the queue's row, and gave up. The worker fetches again when the queue is next woken or polled. This is not a failed operation: the queue's fetches take the row in turn, and with many workers the turns alone can take that long. | Nothing. |
| `result discarded: the attempt lost its lease` | Debug | An attempt ended after it lost its lease. Its result does not count. | Nothing. |
| `record attempt failed; the task is rescued when its lease runs out` | Warn | The result of the attempt could not be saved in time. Once the lease runs out, the maintainer rescues the task. | Check the database. |
| `completion waits for a row that another transaction holds` | Warn | The task in `task_id` succeeded, but for longer than its lease (`duration`), another transaction has held its row, or its FIFO group's, such as an open `CancelTx`, or a transaction that enqueues into the group. The worker keeps trying; the completion goes through once the row is free, unless the maintainer has rescued the task by then. Logged once per task. | Find the long transaction in `pg_stat_activity`, and end it. |
| `complete tasks failed; they are rescued when their leases run out` | Warn | `tasks` successful attempts could not be saved. Those tasks run again. `task_ids` names up to 20 of them. | Check the database. Check the work of those tasks, which runs twice. |
| `completed tasks could not take back the dedupe keys that their cancels freed` | Warn | `tasks` tasks whose cancels were requested while they ran completed all the same, but could not take back the dedupe keys that the cancels freed: another transaction held a key's row for more than 100 ms, or the database failed. `error` says why. The tasks stay completed, without their keys, so an enqueue of one of those keys is not a duplicate. | Nothing, unless it repeats: then look for long transactions that enqueue with those keys. |
| `handler failed after completing its task; it stays completed` | Warn | The handler returned an error after its `CompleteTx` transaction committed. | Return nil once the transaction has committed. |
| `enqueue middleware failed after the tasks were enqueued` | Warn | An enqueue middleware returned `error` after `tasks` tasks committed. The enqueue succeeded, but the middleware's work, such as a span, may be missing. | Fix the middleware. |
| `fifo group missing` | Error | A task left its FIFO group in `queue` and `group`, or halted it, and the group has no row. `task_id` names the task, unless several tasks left the group together. The task still ended as it should. This should never happen. | Please [report it](https://github.com/code19m/taskmill/issues). |

### The maintainer

| Message | Level | What it means | What to do |
|---|---|---|---|
| `elected maintainer` | Info | This worker now does the shared work. | Nothing. |
| `no longer maintainer` | Info | Another worker took over, or the election failed. Incidents of the maintainer's operations end here, without `operation recovered`, and so does a difference of the schedules, without the line that they match again. | Nothing. |
| `resign maintainer failed; another worker takes over when the lease runs out` | Warn | A stopping maintainer could not hand over. The next one starts within about 12 seconds. | Nothing, unless it repeats. |
| `rescued tasks whose workers lost their leases` | Warn | `tasks` attempts failed because their workers stopped renewing their leases: a worker crashed, was killed, or lost the database. `task_ids` names up to 20 of them. The tasks are retried. Those with no attempts left become dead. | If it repeats, look for crashed or killed workers, and check the grace period at shutdown. |
| `dropped expired history` | Info | Retention dropped the history `partition`. | Nothing. |
| `the schedules of other workers differ from the maintainer's` | Error | Other workers have defined other schedules than this maintainer, for at least 10 minutes. Its fields, below, say which. Logged again at most once an hour while it lasts. | Fix the side that lacks schedules, as the fields below say. |
| `the schedules of other workers match the maintainer's again` | Info | The workers define the same schedules again, after the error above. `duration` says how long they differed. | Nothing. |

The line `the schedules of other workers differ from the maintainer's` has
these fields. Each list names up to 20 schedules, then how many more.

| Field | What it holds |
|---|---|
| `worker_id` | The maintainer |
| `workers` | Up to 10 workers whose schedules differ from the maintainer's |
| `duration` | How long they have differed: at least 10 minutes. A rolling deploy that changes a schedule ends well before, and a worker that is stopping is not compared |
| `missing_here` | Schedules that those workers define, and the maintainer does not. These don't run now |
| `missing_there` | Schedules that the maintainer defines, and some of those workers do not. These stop while one of those workers leads |
| `defined_differently` | Schedules that those workers define in another way, such as another timetable, priority, or payload |

Fix the side that lacks schedules. When the maintainer lacks them
(`missing_here`), as when it defines none, `workers` lists the workers
that are right, and the one to fix is `worker_id`. Give every worker that
can become the maintainer the same `Schedules`, or set `NoMaintainer` on
the others: [Run tasks on a schedule](../guides/schedules.md).

### Notifications

| Message | Level | What it means | What to do |
|---|---|---|---|
| `notifications disabled; polling only` | Error | The worker cannot listen. `ListenConfig` was not created with `pgx.ParseConfig`, or the connection goes through a pooler in transaction mode, such as PgBouncer. The worker polls every `PollInterval` instead: tasks start later, and the database works more. | Point `ListenConfig` at a direct connection, made with `pgx.ParseConfig`. See [Connection poolers](../production/connection-poolers.md). |
| `maintainer heartbeats arrive; idle queues poll once a minute` | Info | The maintainer's heartbeats reach this worker, at start or after a gap. | Nothing. |
| `maintainer heartbeats do not arrive; idle queues poll every PollInterval` | Warn | No heartbeat came for 15 seconds, so idle queues poll every `PollInterval`. Either no maintainer runs, or notifications don't reach this worker: [Troubleshooting](../production/troubleshooting.md#the-log-says-maintainer-heartbeats-do-not-arrive) lists the causes. The worker logs it again only after the heartbeats came back. | Check that a maintainer runs: `Client.Workers`, or the `taskmill_stats_age_seconds` gauge. Point `ListenConfig` at the primary of the same database. |
| `notification failed` | Warn | The notifications for `queues` were not sent. Their tasks start a little later, when the maintainer wakes the queues or a worker polls. | Nothing, unless it repeats: then check the database. |

### History and migrations

| Message | Level | What it means | What to do |
|---|---|---|---|
| `every role may create objects in a schema on the search path` | Warn | `NewClient` found that every role may create objects in `schemas`, which are on its connection's search path. A role could then replace a function that taskmill's statements call, with the rights of the role that runs them. Databases created before PostgreSQL 15 grant this on `public`. | Remove the grant: `REVOKE CREATE ON SCHEMA public FROM PUBLIC;`. See [Security](../production/security.md#know-who-can-reach-the-database). |
| `task history has no partition for today; completed tasks skip history` | Error | Neither the workers, when they started, nor the maintainer could create today's history partition. Tasks still complete, but without history. | Make the role that runs workers own the taskmill tables. See [Database](../production/database.md). |
| `applied migration` | Info | `Migrate` applied migration `version` (`name`) in `duration`. | Nothing. |
| `waiting for another process to migrate` | Info | Another process holds the lock of the `migrations` table. `Migrate` tries it again at least every second, until its context ends. | Nothing. If it lasts, see [`Migrate` fails, or never returns](../production/troubleshooting.md#migrate-fails-or-never-returns). |
| `waiting for an index build` | Info | The online step of migration `version` (`name`) waits for a build of an index of the same table, often by a `Migrate` whose process stopped. It looks again at least every second. | Nothing. The build shows in `pg_stat_progress_create_index`. |
| `prepare history partitions failed` | Warn | `Migrate` found the schema up to date, or a worker started, but could not create the missing history partitions. `error` says why. The worker still starts, and the maintainer tries again. | If `task history has no partition` follows, fix the table owner. |

### Dashboard

| Message | Level | What it means | What to do |
|---|---|---|---|
| `dashboard action` | Info | Someone did `action` on `target` in the dashboard. A bulk action also has `tasks`: how many tasks it changed, and `skipped`: how many it left, because another transaction held them. [Actions in the log](taskmill-ui.md#actions-in-the-log) lists every `action`. | Nothing. To log who did it, see [One dashboard for many services](../recipes/one-dashboard-for-many-services.md). |
| `dashboard request failed` | Warn | A page or an action at `path` failed. The page says "Can’t reach the database" when the dashboard cannot connect to it, and "Something went wrong" otherwise. If `error` starts with `BeforeAction:`, your own function failed, and the action did not run. | Check the database, if it repeats, or your function. |
| `dashboard request timed out` | Warn | The database did not answer within 10 seconds, or before an earlier deadline that your app set in the request's context. Or it ended a read of tasks at the read's limit of 5 seconds. The page says "Taking too long". | Check the database's load. For a task list at `path`, see [which lists read more](https://pkg.go.dev/github.com/code19m/taskmill#Client.List) than they show. |
| `read activity failed` | Warn | The overview's charts could not read their history, and show none. | Check the database, if it repeats. |
| `read FIFO group failed` | Warn | A task's page could not read how the task stands in its FIFO group, and shows the task without it. | Check the database, if it repeats. |
| `read filter choices failed` | Warn | The task list could not read the choices of a filter, named by `target`. | Check the database, if it repeats. |
| `search groups failed` | Warn | The search for FIFO groups in a filter failed. | Check the database, if it repeats. |
| `render page failed` | Error | A page template failed: `page` names it. | Please [report it](https://github.com/code19m/taskmill/issues). |

### The `taskmill-ui` command

| Message | Level | What it means | What to do |
|---|---|---|---|
| `taskmill-ui listening` | Info | The command serves the dashboard on `addr`, with its `version`, `prefix`, and `read_only` setting. | Nothing. |
| `the dashboard has no password: set TASKMILL_UI_PASSWORD, unless something in front of it authenticates` | Warn | Anyone who reaches the address can use the dashboard. | Set `TASKMILL_UI_PASSWORD`, unless a proxy in front of it asks for a login. |
| `taskmill-ui not ready` | Warn | `/readyz` asked the database, which did not answer. `error` says why. Until the database answers, `/readyz` fails, and Kubernetes sends no one to the pod. Only a request to `/readyz`, such as a probe, asks. | Check the database. The pod recovers by itself. |
| `taskmill-ui ready again` | Info | The database answers `/readyz` again, after `taskmill-ui not ready`. | Nothing. |
| `taskmill-ui stopped` | Error | The command could not start or serve, and exited. `error` says why: for example, the schema is not migrated yet, or a setting is wrong. | Fix what `error` names: [Why it exits at start](taskmill-ui.md#why-it-exits-at-start) lists the causes. |
| A message that starts with `http:` | Error | Go's HTTP server reports a failure of its own: a request handler panicked, or the server could not accept a connection. | For a panic, please [report it](https://github.com/code19m/taskmill/issues). For `Accept error`, check the limit of open files of the process. |

## See also

- [Monitoring](../production/monitoring.md): which lines and metrics to alert on
- [Troubleshooting](../production/troubleshooting.md): from a symptom to its fix
- [Logs, traces, and metrics](../guides/observability.md): how to set up logs, traces, and metrics

**Next:** [Metrics and traces](metrics.md)
