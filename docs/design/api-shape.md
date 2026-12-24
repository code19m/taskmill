# The API's shape

From v1.0.0 on, [the API does not break](../reference/compatibility.md): an
interface keeps its methods, a name stays until v2, and CI fails a change
that is not compatible. So today's API is the API for years. This page says
why each point that could have another shape has this one, which options we
rejected, and when we look at a point again.

| Point | Its shape |
|---|---|
| `PgxQuerier` and `SQLQuerier` | Each has only the two methods that taskmill calls |
| The JSON form of the result types | No result type has JSON tags |
| `ui.New` | It returns `http.Handler` |
| `ui.Config.BeforeAction` | It gets the action as a value, and returns an error |
| A nil or short result of a batch | A task without a result fails |
| `Middleware`, `AttemptError`, the two `Counts`, `GroupParams` | The names stay as they are |
| `TaskInfo.FinishedAt` | A task's finish has one name |
| The reads and actions over many tasks | Each takes params |
| A range of times | It is part of `TaskFilter` |
| The methods on the caller's transaction | Each name ends in `Tx` |
| `outbox.New` | It takes no config |

## The querier interfaces hold what taskmill calls, and no more

`PgxQuerier` is `Exec` and `Query`, and `SQLQuerier` is `ExecContext` and
`QueryContext`. Neither has `QueryRow` or `QueryRowContext`: taskmill never
calls them on a caller's value. An interface keeps its methods for good.
So with them, every wrapper that a user writes, to trace statements or for
a test, would carry a method that nothing calls.

A pgx or `database/sql` value passes as it is, and a user's wrapper of a
transaction needs two methods. taskmill tells a transaction by its
`Commit` and `Rollback` methods, for pgx as for `database/sql`, and never
calls them: a wrapper that has them too counts as a transaction, which
`CancelTx` and `CompleteTx` need. The cost: the interfaces are not the type
for a value of the caller's own that needs more of pgx. The `DBTX` that
sqlc generates for pgx has `QueryRow`, for example. Such code passes the
`pgx.Tx` or the pool itself there, or declares an interface of its own.

## The result types have no JSON tags, and get none

The types that taskmill hands to an application are Go values, not a
format for the network: the types that `Client` returns, the `Task` of a
handler, and the outbox's `Delivery`. They have no JSON tags, and no
marshal methods, which change the JSON as a tag does.

- **Go's default JSON keeps its keys anyway.** Field names cannot change
  within v1. So a release never renames a key, and adds one only with a new
  field. The promise is only this one: no tags, and no marshal methods.
- **A program that sends a result to another program encodes a type of its
  own.**
- **The stored names live in a private type.** taskmill reads the `errors`
  column of a task into that type, and converts each entry to an
  `AttemptError`. With tags on `AttemptError`, the public type would also be
  the storage format, and an encoded `TaskInfo` would have two styles of
  keys. A test pins the stored names.

## `ui.New` returns `http.Handler`

The dashboard starts no goroutine and owns no resource: it uses the
client's pool. So it needs no method, such as `Close`. Callers wrap the
result, as in `dashboard = requireAdmin(dashboard)`, and that line stops
building if `New` returns a concrete type. The standard library returns
`http.Handler` from its helpers of this kind too.

## `BeforeAction` gets an action, not a request

`ui.Config.BeforeAction` is a `func(context.Context, ui.Action) error`. A
middleware in front of the dashboard can refuse an action too, but its
answer is not a page of the dashboard. So the reader cannot see why. The
hook runs inside, once the dashboard has read the request.

- **`Action` is a value that names the action as the log does,** with its
  target: a task's ID, a filter, or a name. With the `*http.Request`, every
  application would read these out of the dashboard's addresses itself. What
  the application knows of the reader, its login has put into the context.
- **Only the text of `ui.Refuse` reaches the reader.** Any other error is a
  failure of the hook, and its text can hold a query or an address of the
  database. So the log has that error, and the page says only that the
  action did not run.
- **A hook that fails stops the action.** A reader can send an action
  again. An audit log cannot get back an action that it missed.

## A task without a result fails

When a `BatchHandler` or an `outbox.Publisher` returns nil, or fewer errors
than tasks, each task without an entry fails, and is retried. The other
rule, "nil means that all succeeded", reads like Go. But compare what each
mistake costs:

| The rule | The mistake | What happens |
|---|---|---|
| A missing result fails | A publisher ends in `return nil` after it sent its messages | The messages are sent again at each retry. It is loud: the tasks stay retryable, their errors say why, and `QueueInfo.MostFailures` grows. Duplicates are within the promise of at least once |
| A missing result succeeds | A handler returns early with nil, or forgets one entry | The tasks are completed, and their work was never done. Nothing shows it |

A lost task breaks the first promise of the project, so the rule fails
closed, and the doc comments of both types say so. Attempt middleware that
returns nil without calling `next` fails for the same reason.

## The names stay

Each of these names is less regular than it could be. Each rename would
break the build of its callers for no change in behavior.

| Name | Why it stays |
|---|---|
| `Middleware`, next to `EnqueueMiddleware` | `WorkerConfig.Middleware []Middleware` reads right: it is the worker's. The later and rarer kind has the longer name. A rename changes every user's middleware, and the `otel` module |
| `AttemptError`, which is no `error`, and also holds notes | It is an entry of `TaskInfo.Errors`, and callers rarely write its name. It cannot pass for an error: the compiler refuses to return it as one, and `go vet` reports `errors.As` with it |
| `QueueInfo.Counts` and `Activity.Counts`, with different values | The facts differ. A queue's count may have stopped at its cap, so it is a `TaskCount`. A point of the activity holds the largest of several counts, where "capped" has no clear meaning, so it is a number |
| `GroupParams`, next to `GroupsResult` | `ListParams` and `ListResult` follow their method's name, and `GroupParams` does not. `GroupsParams` would be regular, but the gain is cosmetic |

`GroupParams` stays the one name of its kind that does not follow its
method. New pairs follow `ListParams` and `ListResult`. A result type costs
far less to rename than a params type, since callers rarely write its name:
so `CountResult` follows `CountParams`, before v1.0.0.

## A task's finish has one name

`TaskInfo.FinishedAt`, `State.Finished`, and the `FinishedSince` and
`FinishedBefore` of `TaskFilter` all say "finished", as the comments and
the pages do. A range's `Since` starts a period, as in `ActivityParams`, and
its `Before` leaves the end out, as `time.Time.Before` does. `CreatedSince`
and `CreatedBefore` follow them, and `TaskInfo.CreatedAt`.

Unlike [the names that stay](#the-names-stay), which are only less regular,
two names for one concept make a reader look for two things. So this one
name follows the others while the version is below v1.0.0, where a change
that breaks the API is still allowed.

The column keeps its name, `finalized_at`: renaming it needs a migration,
and the workers of the release before would fail on it during a rolling
deploy.

## The reads and actions over many tasks take params

`Client.Count` took a bare `*TaskFilter`, the only read or action that did.
Then no option could ever be added to it without breaking its callers. So
it takes `*CountParams`, whose `Filter` holds the filter, as `ListParams`
and `BulkParams` do. That broke its callers once, while the version is
below v1.0.0.

The rule is for the calls over a set that can grow large, and gain
options: `List`, `Count`, `Groups`, `Activity`, and the bulk actions. A
call on one target takes it as an argument: an ID, or the name of a queue
or a schedule. `Queues`, `Schedules`, `Workers`, and `Settings` take
nothing: each reads a small table whole, with a row per queue, schedule,
or worker, or one row for the schema, which a caller filters in memory.

## A range of times is part of the filter

`TaskFilter` holds `CreatedSince`, `CreatedBefore`, `FinishedSince`, and
`FinishedBefore`, next to the queues, states, kinds, and groups. So one
value selects the same tasks in `List`, `Count`, and the bulk actions, and
a count with an action's filter says what the action would change. A rule
that ties a range to the states, such as a range of finish times only for
dead and canceled tasks, is checked in one value. And a new way to select
tasks is added once, not to three params types.

A range says when, not which tasks, and a bulk action must say which
tasks it changes. So its filter must name queues, states, kinds, or
groups: a range alone is refused, as an empty filter is.

## The methods on the caller's transaction end in `Tx`

`EnqueueTx`, `EnqueueManyTx`, `CancelTx`, `Task.CompleteTx`, and
`outbox.Outbox.StoreTx` take an `Executor`, and their names say so, as the
pattern in CONTRIBUTING.md asks. The bare name stays free for a call in a
transaction of its own, as `Enqueue` sits next to `EnqueueTx`.

`StoreTx` returns the ID of each message's delivery, as `EnqueueTx`
returns the task's. So the producer can log the ID that consumers
deduplicate by, or pass it on. From v1.0.0 on, a result can no longer be
added to a function.

## `outbox.New` takes no config

`NewClient`, `NewWorker`, `ui.New`, and `otel.New` take a config, and
`outbox.New` takes only the client. The outbox's settings have their places
already: a relay's in `RelayOptions`, and a message's in `Message`. A config
with no field would be an option for a need that nobody has.

## Options we rejected

| Option | Why not |
|---|---|
| `QueryRow` and `QueryRowContext` in the querier interfaces | They cost nothing today. But an interface that never grows never shrinks either: the unused methods would stay until v2 |
| Tag every result type in snake_case | The tags are cheap to write. Their cost is the promise: a wire format for about 15 types, kept for all of v1, that taskmill itself never puts on a wire. A duration would still be a number of nanoseconds in it, unless we also wrote an encoder for durations |
| Tags on `AttemptError` only | One type would encode with other keys than the rest, and the reference would explain that accident for good |
| Keep the field named after its column, `finalized_at` | One field would say "finalized" in an API that says "finished" everywhere else. Before v1.0.0, a rename costs each caller one line. From v1.0.0 on, the odd name would stay until v2 |
| No tags, and still decode the stored entries into `AttemptError` | It works, because `encoding/json` matches keys without regard to case. But the storage format would rest on a rule that nobody sees in the code |
| `ui.New` returns a concrete type | It pays now, with code that stops building, for a need that is a guess. And `ui.Handler`, the natural name of that type, was the name of an earlier constructor |
| "Nil means that all succeeded" | Its mistake is silent: see the table above |
| Show the text of any error that `BeforeAction` returns | It is shorter to write. But an error that the application forgot to wrap would show the reader what only the log may have |
| A type for each action of the dashboard, behind an interface | Eleven types would say what one struct says: a name, and a target |
| Rename `GroupParams` to `GroupsParams`, or add that name as an alias | The rename is allowed until v1.0.0 is tagged, and breaks the build of every caller of `Client.Groups` for a gain that no user feels. The alias gives one thing two names until v2 |
| The range of times beside the filter, in each params type | Each new way to select tasks would go into three types, and a count would say what an action changes only if the caller copied five fields |
| `outbox.Outbox.Store`, which returned only an error | The one method on the caller's transaction without `Tx`. And the producer could not learn the ID that consumers deduplicate by |

## What guards the shape

`make api` compares the API with the latest release. It does not see a
struct tag, and it calls a new method compatible.
[`compatibility_test.go`](../../compatibility_test.go) sees both. It fails
on:

- a tag or a marshal method in any type that a method of `Client` returns,
  in `Task`, and in `outbox.Delivery`;
- a wrapper with only the two methods of a querier interface that can no
  longer enqueue;
- a stored error entry that no longer reads back.

## When we look at a point again

Only when this happens:

| Point | When | What then |
|---|---|---|
| The querier interfaces | taskmill needs another method of the caller's transaction, such as a batch | A new optional interface, never a method on these two |
| The JSON form | taskmill itself sends results to another program, such as a JSON API of the dashboard | Types of its own for that API, with tags. The result types still get none |
| `ui.New` | The dashboard owns something that the caller must close | A second constructor that returns a concrete type. `New` stays, and calls it |
| `ui.Config.BeforeAction` | Applications need to know more of an action than its name and its target | A new field of `ui.Action`, which any minor release may add |
| A missing result | Users make this mistake often | An error code of its own for it, which any minor release may add. The rule stays for all of v1 |
| `outbox.New` | The outbox needs a setting that neither a message nor a relay can hold | A second constructor that takes a config. `New` stays, and calls it |
| The names | v2 | Rename them together |

## See also

- [Compatibility](../reference/compatibility.md): the promise that this shape must keep
- [CONTRIBUTING.md](../../CONTRIBUTING.md): the pattern that method names follow, and `make api`
- [`BatchHandler` on pkg.go.dev](https://pkg.go.dev/github.com/code19m/taskmill#BatchHandler): the rule for a missing result

**Next:** [Dependencies and modules](dependencies.md)
