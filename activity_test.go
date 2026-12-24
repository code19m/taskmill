package taskmill_test

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/code19m/taskmill"
)

func TestActivityCountsAttempts(t *testing.T) {
	t.Parallel()
	e := newEnv(t)

	stop := runWorker(t, e, &taskmill.WorkerConfig{
		Handlers: handlers(func(_ context.Context, task *taskmill.Task[sendEmail]) error {
			if task.Args.UserID == 1 {
				return taskmill.Permanent(errors.New("no such user"))
			}
			return nil
		}, nil),
		Queues: defaultQueue(2),
	})

	ok1, ok2 := e.enqueue(t, sendEmail{}, nil), e.enqueue(t, sendEmail{}, nil)
	bad := e.enqueue(t, sendEmail{UserID: 1}, nil)
	e.waitState(t, ok1, taskmill.StateCompleted)
	e.waitState(t, ok2, taskmill.StateCompleted)
	e.waitState(t, bad, taskmill.StateDead)

	// The maintainer counts the tasks each refresh; then a worker that stops
	// writes the attempts it counted.
	waitFor(t, "the maintainer to count the dead task", func() bool {
		points, err := e.client.Activity(t.Context(), nil)
		return err == nil && len(points) > 0 && points[len(points)-1].Counts[taskmill.StateDead] == 1
	})
	stop()

	points, err := e.client.Activity(t.Context(), &taskmill.ActivityParams{Queues: []string{taskmill.DefaultQueue}})
	if err != nil {
		t.Fatal(err)
	}

	var completed, failed int64
	for _, p := range points {
		completed, failed = completed+p.Completed, failed+p.Failed
	}
	if completed != 2 || failed != 1 {
		t.Fatalf("got %d completed and %d failed attempts, want 2 and 1: %+v", completed, failed, points)
	}
}

// A worker writes its counts while it runs, and gives up a write that takes
// longer than the time between two writes, to try it again. Here a
// transaction holds activity_writes until a write has failed.
func TestActivityIsWrittenWhileTheWorkerRuns(t *testing.T) {
	t.Parallel()
	logs := &logRecorder{}
	e := newEnv(t).withLogger(t, slog.New(logs))
	w := newWorker(t, e, &taskmill.WorkerConfig{Handlers: noopHandlers(), Queues: defaultQueue(1)})
	taskmill.SetTiming(w, taskmill.Timing{Activity: time.Second})

	busy := e.begin(t)
	e.txExec(t, busy, "LOCK TABLE {s}.activity_writes")
	startWorker(t, w)
	e.waitState(t, e.enqueue(t, sendEmail{}, nil), taskmill.StateCompleted)
	waitFor(t, "a write to fail", func() bool { return len(operationLines(logs.all())["record activity"]) > 0 })
	if err := busy.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "the count of the task", func() bool { return completedAttempts(t, e) == 1 })
}

// A worker adds its counts to the activity once, also when it cannot tell
// whether a write of them committed: a write that it gave up may commit all
// the same, as one whose commit waits for a standby, or fail. The next try
// waits for the end of the first. Here a trigger holds the first try at its
// commit, also once it is canceled, until the next try waits for it. The
// table first_try gets a row if the first try commits.
func TestActivityCountsAWriteInDoubtOnce(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		name      string
		end       string // how the trigger ends the commit that the worker gave up
		committed bool   // whether that commit succeeds
	}{
		{"a commit that succeeds", "", true},
		{"a commit that fails", "RAISE EXCEPTION 'no';", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			e := newEnv(t)
			e.exec(t, `CREATE TABLE {s}.first_try (at timestamptz)`)
			e.exec(t, `CREATE SEQUENCE {s}.canceled`)
			e.exec(t, `
CREATE FUNCTION {s}.hold_commit() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('{s}', 0));
    RETURN NULL;
EXCEPTION WHEN query_canceled THEN
    INSERT INTO {s}.first_try VALUES (now());
    PERFORM nextval('{s}.canceled');
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('{s}', 0));
    `+c.end+`
    RETURN NULL;
END $$`)
			e.exec(t, `CREATE CONSTRAINT TRIGGER hold_commit AFTER INSERT ON {s}.activity
			           DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION {s}.hold_commit()`)

			w := newWorker(t, e, &taskmill.WorkerConfig{Handlers: noopHandlers(), Queues: defaultQueue(1)})
			flush := func(ctx context.Context) <-chan struct{} {
				flushed := make(chan struct{})
				go func() {
					defer close(flushed)
					taskmill.FlushActivity(ctx, w)
				}()
				return flushed
			}

			held := e.begin(t)
			e.txExec(t, held, "SELECT pg_advisory_xact_lock(hashtextextended('{s}', 0))")
			ctx, giveUp := context.WithCancel(t.Context())
			taskmill.Tally(w, taskmill.DefaultQueue, 3)
			first := flush(ctx)
			// The worker gives the write up only once the trigger waits. At a
			// deadline, the cancel could come before the trigger runs, on a
			// busy machine, and end the write.
			e.waitBlockedCount(t, 1)
			giveUp()
			recv(t, first, "the worker to give up the first try")
			waitFor(t, "the first try to be canceled", func() bool {
				return e.count(t, "SELECT count(*) FROM {s}.canceled WHERE is_called") == 1
			})

			taskmill.Tally(w, taskmill.DefaultQueue, 2)
			next := flush(t.Context())
			e.waitBlockedCount(t, 2)
			if err := held.Rollback(t.Context()); err != nil {
				t.Fatal(err)
			}
			recv(t, next, "the next try to end")

			if n := completedAttempts(t, e); n != 5 {
				t.Errorf("the activity counts %d completed attempts, want 5", n)
			}
			if got := e.count(t, "SELECT count(*) FROM {s}.first_try") == 1; got != c.committed {
				t.Errorf("the first try committed: %t, want %t", got, c.committed)
			}
		})
	}
}

// A write that the worker tries again adds its counts once: if the first
// try was lost, as in a failover to a standby that lacks it, and not again
// if the first try committed. The same flush then writes the counts made
// meanwhile, under a number of their own, so that they count also when the
// first try committed. The next write adds its own counts, except those
// that the worker could not write for an hour.
func TestActivityWriteTriedAgainAddsItsCountsOnce(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	w := newWorker(t, e, &taskmill.WorkerConfig{Handlers: noopHandlers(), Queues: defaultQueue(1)})

	for _, c := range []struct {
		how       string
		number    int64
		age       time.Duration
		meanwhile int // attempts counted while the write failed
		want      int
	}{
		{"a write whose first try was lost", 1, 0, 0, 3},
		{"the same write, whose first try committed, with counts made meanwhile", 1, 0, 2, 5},
		{"the next write, with counts made meanwhile", 3, 0, 2, 10},
		{"a write of counts from over an hour ago", 5, 61 * time.Minute, 0, 10},
	} {
		taskmill.Tally(w, taskmill.DefaultQueue, c.meanwhile)
		taskmill.FlushActivityAgain(t.Context(), w, c.number, taskmill.DefaultQueue, 3, c.age)
		if n := e.count(t, "SELECT coalesce(sum(completed), 0) FROM {s}.activity"); n != c.want {
			t.Fatalf("after %s, the activity counts %d completed attempts, want %d", c.how, n, c.want)
		}
	}
}

// A write that fails is tried again before any other: the counts made
// meanwhile wait, so that a later write cannot take the number that the
// failed write must still claim. Here a transaction holds activity_writes,
// and the writes fail at their deadline.
func TestActivityWriteThatFailedGoesFirst(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	w := newWorker(t, e, &taskmill.WorkerConfig{Handlers: noopHandlers(), Queues: defaultQueue(1)})

	busy := e.begin(t)
	e.txExec(t, busy, "LOCK TABLE {s}.activity_writes")
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	taskmill.FlushActivityAgain(ctx, w, 1, taskmill.DefaultQueue, 3, 0)
	cancel()
	taskmill.Tally(w, taskmill.DefaultQueue, 2)
	ctx, cancel = context.WithTimeout(t.Context(), 200*time.Millisecond)
	taskmill.FlushActivity(ctx, w)
	cancel()
	if err := busy.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}

	taskmill.FlushActivity(t.Context(), w) // the failed write, then the counts made meanwhile
	if n := e.count(t, "SELECT coalesce(sum(completed), 0) FROM {s}.activity"); n != 5 {
		t.Fatalf("the activity counts %d completed attempts, want 5", n)
	}
}

// A worker that could not write its counts for an hour drops them, and
// still tries the write, so that its log of the failed writes ends once the
// database answers, and not before, also when it counts nothing more. Here
// a transaction holds activity_writes while the write fails, and again an
// hour later, when its counts have aged out.
func TestActivityRecoveryIsLoggedAfterTheCountsAgeOut(t *testing.T) {
	t.Parallel()
	logs := &logRecorder{}
	e := newEnv(t).withLogger(t, slog.New(logs))
	w := newWorker(t, e, &taskmill.WorkerConfig{Handlers: noopHandlers(), Queues: defaultQueue(1)})

	busy := e.begin(t)
	e.txExec(t, busy, "LOCK TABLE {s}.activity_writes")
	for _, age := range []time.Duration{0, 61 * time.Minute} {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		taskmill.FlushActivityAgain(ctx, w, 1, taskmill.DefaultQueue, 3, age)
		cancel()
	}
	// pgx cancels a statement after its deadline, from another connection:
	// one that waits for the lock when it ends could still commit.
	waitFor(t, "the failed writes to stop waiting", func() bool {
		return e.count(t, "SELECT count(*) FROM pg_locks WHERE relation = '{s}.activity_writes'::regclass AND NOT granted") == 0
	})
	if err := busy.Rollback(t.Context()); err != nil {
		t.Fatal(err)
	}
	if n := logs.count("operation failed"); n != 1 {
		t.Fatalf("got %d lines of a failed write, want 1", n)
	}
	if n := logs.count("operation recovered"); n != 0 {
		t.Fatal("a recovery was logged while the write still failed")
	}

	taskmill.FlushActivity(t.Context(), w)
	if n := logs.count("operation recovered"); n != 1 {
		t.Errorf("got %d lines of a recovery, want 1", n)
	}
	if n := e.count(t, "SELECT coalesce(sum(completed), 0) FROM {s}.activity"); n != 0 {
		t.Errorf("the activity counts %d completed attempts, want none", n)
	}
}

// Each worker numbers its writes in a row of its own, under a random key: a
// worker that got the ID of a worker from the last day, as one of the same
// host name and process ID can, still adds its counts, though its writes
// have lower numbers.
func TestActivityOfAWorkerWithAnEarlierWorkersID(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	var total int
	for _, number := range []int64{5, 1} { // the earlier worker's write, then the later one's
		w := newWorker(t, e, &taskmill.WorkerConfig{Handlers: noopHandlers(), Queues: defaultQueue(1)})
		taskmill.SetWorkerID(w, "host-1-abcdef")
		taskmill.FlushActivityAgain(t.Context(), w, number, taskmill.DefaultQueue, 3, 0)
		total += 3
		if n := e.count(t, "SELECT coalesce(sum(completed), 0) FROM {s}.activity"); n != total {
			t.Fatalf("after write %d of a worker, the activity counts %d completed attempts, want %d", number, n, total)
		}
	}
}

// completedAttempts returns the completed attempts that the activity of the
// last hour counts.
func completedAttempts(t *testing.T, e *env) int64 {
	t.Helper()
	points, err := e.client.Activity(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	var n int64
	for _, p := range points {
		n += p.Completed
	}
	return n
}

func TestActivitySteps(t *testing.T) {
	t.Parallel()
	e := newEnv(t)

	base := time.Now().Truncate(5 * time.Minute).Add(-20 * time.Minute)
	insert := `INSERT INTO {s}.activity (minute, queue, completed, failed, scheduled, pending, available,
	                                     running, retryable, dead, canceled)
	           VALUES ($1, $2, $3, $4, $5, 0, $6, 0, 0, 0, 0)`
	e.exec(t, insert, base, "a", 3, 1, 4, 5)
	e.exec(t, insert, base, "b", 2, 0, 0, 1)
	e.exec(t, insert, base.Add(time.Minute), "a", 1, 0, 9, 2)

	// A minute in which workers counted attempts, but no maintainer counted
	// tasks.
	e.exec(t, `INSERT INTO {s}.activity (minute, queue, completed) VALUES ($1, 'a', 4)`, base.Add(5*time.Minute))

	for _, c := range []struct {
		queues []string
		want   []taskmill.Activity
	}{
		{nil, []taskmill.Activity{
			{At: base, Completed: 6, Failed: 1, Counts: counts(9, 6)},
			{At: base.Add(5 * time.Minute), Completed: 4},
		}},
		{[]string{"b"}, []taskmill.Activity{{At: base, Completed: 2, Counts: counts(0, 1)}}},
	} {
		points, err := e.client.Activity(t.Context(), &taskmill.ActivityParams{
			Queues: c.queues, Since: base.Add(-time.Hour), Step: 5 * time.Minute,
		})
		if err != nil {
			t.Fatal(err)
		}
		if !sameActivity(points, c.want) {
			t.Fatalf("queues %v: got %+v, want %+v", c.queues, points, c.want)
		}
	}

	for _, step := range []time.Duration{-time.Minute, 90 * time.Second, 25 * time.Hour} {
		if _, err := e.client.Activity(t.Context(), &taskmill.ActivityParams{Step: step}); !errors.Is(err, taskmill.ErrInvalidArgument) {
			t.Fatalf("step %v: got %v", step, err)
		}
	}
	// A time that PostgreSQL cannot store.
	since := lastTimestamp.Add(time.Microsecond)
	if _, err := e.client.Activity(t.Context(), &taskmill.ActivityParams{Since: since}); !errors.Is(err, taskmill.ErrInvalidArgument) {
		t.Fatalf("a start after the last timestamp: got %v", err)
	}
}

// The maintainer counts the tasks several times a minute, and a minute of
// activity keeps the most that it counted in each state. So a queue that
// fills and drains within a minute still shows in the chart.
func TestActivityKeepsTheMostTasksCountedInAMinute(t *testing.T) {
	t.Parallel()
	e := newEnv(t)
	w := newWorker(t, e, &taskmill.WorkerConfig{})
	ctx := t.Context()

	refresh := func() {
		t.Helper()
		if err := taskmill.RefreshStats(ctx, w); err != nil {
			t.Fatal(err)
		}
	}

	for range 5 {
		e.enqueue(t, sendEmail{}, nil)
	}
	refresh()
	e.exec(t, "DELETE FROM {s}.tasks WHERE id > (SELECT min(id) FROM {s}.tasks)")
	refresh()

	// The two refreshes ran in one minute, or in two: the first one's count
	// is the most of its minute either way.
	points, err := e.client.Activity(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}

	var most int64
	for _, p := range points {
		most = max(most, p.Counts[taskmill.StateAvailable])
	}
	if most != 5 {
		t.Fatalf("the activity shows at most %d available tasks, want the 5 counted first: %+v", most, points)
	}
}

// counts returns the counts of a step in which the scheduled and available
// tasks were the given numbers, and no others.
func counts(scheduled, available int64) map[taskmill.State]int64 {
	return map[taskmill.State]int64{
		taskmill.StateScheduled: scheduled, taskmill.StatePending: 0, taskmill.StateAvailable: available,
		taskmill.StateRunning: 0, taskmill.StateRetryable: 0, taskmill.StateDead: 0, taskmill.StateCanceled: 0,
	}
}

func sameActivity(got, want []taskmill.Activity) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		g, w := got[i], want[i]
		if !g.At.Equal(w.At) || g.Completed != w.Completed || g.Failed != w.Failed || len(g.Counts) != len(w.Counts) {
			return false
		}
		for s, n := range w.Counts {
			if g.Counts[s] != n {
				return false
			}
		}
	}
	return true
}

func TestActivityIsKeptForADay(t *testing.T) {
	t.Parallel()
	e := newEnv(t)

	insert := `INSERT INTO {s}.activity (minute, queue, completed) VALUES (date_trunc('minute', now()) - $1::interval, 'a', 1)`
	e.exec(t, insert, "25 hours")
	e.exec(t, insert, "23 hours")

	// So are the numbers of the workers' last writes: a write tried again
	// carries only counts from the last hour, so its first try was within
	// the hour.
	writes := `INSERT INTO {s}.activity_writes (writer, last_write, written_at) VALUES ($1, 1, now() - $2::interval)`
	const gone, idle = "00000000-0000-7000-8000-000000000001", "00000000-0000-7000-8000-000000000002"
	e.exec(t, writes, gone, "25 hours")
	e.exec(t, writes, idle, "23 hours")

	taskmill.RunRetention(t.Context(), newWorker(t, e, &taskmill.WorkerConfig{}))
	if n := e.count(t, "SELECT count(*) FROM {s}.activity"); n != 1 {
		t.Fatalf("got %d minutes of activity, want the one from 23 hours ago", n)
	}
	if n := e.count(t, "SELECT count(*) FROM {s}.activity_writes WHERE writer = $1", gone); n != 0 {
		t.Error("the number of a worker that wrote 25 hours ago was kept")
	}
	if n := e.count(t, "SELECT count(*) FROM {s}.activity_writes WHERE writer = $1", idle); n != 1 {
		t.Error("the number of a worker that wrote 23 hours ago was deleted")
	}
}
