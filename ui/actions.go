package ui

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/code19m/taskmill"
)

// errBudget is why a bulk action stopped before it was done.
var errBudget = errors.New("the bulk action used its time")

// selection is what a task list shows, and what a bulk action on it acts
// on: the tasks that its filter selects, in its range of the time that
// orders it.
type selection struct {
	filter taskmill.TaskFilter // with the range in the fields of that time
	order  listOrder
}

// selectionOf reads the selection in the query of a task list. Its range is
// of finish times on a list in finish order, and of creation times on every
// other.
func selectionOf(q url.Values) (selection, error) {
	since, before, err := listRange(q)
	f := taskFilter(q)
	order := orderOf(f, !since.IsZero() || !before.IsZero())
	if order.ByFinish {
		f.FinishedSince, f.FinishedBefore = since, before
	} else {
		f.CreatedSince, f.CreatedBefore = since, before
	}
	return selection{filter: f, order: order}, err
}

// bounds returns the bounds of the selection's range; zero for none.
func (sel selection) bounds() (since, before time.Time) {
	if sel.order.ByFinish {
		return sel.filter.FinishedSince, sel.filter.FinishedBefore
	}
	return sel.filter.CreatedSince, sel.filter.CreatedBefore
}

// filtered reports whether the selection's filters select tasks by what they
// are, as a bulk action needs: a range alone is no filter.
func (sel selection) filtered() bool {
	f := sel.filter
	return len(f.States)+len(f.Queues)+len(f.Kinds)+len(f.GroupKeys) > 0
}

// query returns the query of the selection, for links and redirects.
func (sel selection) query() url.Values {
	since, before := sel.bounds()
	return withRange(filterQuery(sel.filter), since, before)
}

// bulkLinks lead to the pages of the bulk actions on the tasks that the
// filters select; empty for an action that no selected state allows.
type bulkLinks struct {
	Retry, Cancel, Delete string
}

func (s *server) bulkLinks(sel selection) *bulkLinks {
	states := sel.filter.States
	if len(states) == 0 {
		states = listedStates
	}

	q := sel.query().Encode()
	href := func(name string) string {
		a := bulkActions[name]
		if !slices.ContainsFunc(states, a.allows) {
			return ""
		}
		return s.path(a.path + "?" + q)
	}
	return &bulkLinks{href("retry"), href("cancel"), href("delete")}
}

// bulkAction is an action on every task that the task list's filters select.
type bulkAction struct {
	Verb    string // what its button says
	Icon    string
	Danger  bool
	Explain string // what it does
	None    string // why it may find no task
	path    string
	allows  func(taskmill.State) bool // the states that it changes
	do      func(*taskmill.Client, context.Context, *taskmill.BulkParams) (taskmill.BulkResult, error)
	count   func(*taskmill.CountResult) taskmill.TaskCount
}

// changes counts the tasks of the selection that the action would change.
// It counts only the states that the action changes: the others can hold
// many more tasks, such as every completed task of a kind, which the count
// would read for nothing. With none of those states left, it counts
// nothing. A state that is not one stays, for the client to refuse.
func (a bulkAction) changes(ctx context.Context, client *taskmill.Client, sel selection) (taskmill.TaskCount, error) {
	p := &taskmill.CountParams{Filter: sel.filter}
	states := p.Filter.States
	if len(states) == 0 {
		states = listedStates
	}
	p.Filter.States = slices.DeleteFunc(slices.Clone(states), func(st taskmill.State) bool {
		return slices.Contains(listedStates, st) && !a.allows(st)
	})
	if len(p.Filter.States) == 0 {
		return taskmill.TaskCount{}, nil
	}

	counts, err := client.Count(ctx, p)
	if err != nil {
		return taskmill.TaskCount{}, err
	}
	return a.count(counts), nil
}

var bulkActions = map[string]bulkAction{
	"retry": {
		Verb: "Retry", Icon: "retry",
		Explain: "They run again with a fresh set of attempts. A dead task that halts its FIFO group resumes the group. A canceled task stays canceled if another task holds its dedupe key.",
		None:    "Retry applies to dead and canceled tasks.",
		path:    "/tasks/bulk/retry",
		allows:  taskmill.State.CanRetry,
		do:      (*taskmill.Client).RetryMatching,
		count:   func(c *taskmill.CountResult) taskmill.TaskCount { return c.Retry },
	},
	"cancel": {
		Verb: "Cancel", Icon: "cancel",
		Explain: "Waiting tasks will not run. Running tasks stop when their handlers return.",
		None:    "Cancel applies to unfinished tasks, except running tasks already asked to stop.",
		path:    "/tasks/bulk/cancel",
		allows:  taskmill.State.CanCancel,
		do:      (*taskmill.Client).CancelMatching,
		count:   func(c *taskmill.CountResult) taskmill.TaskCount { return c.Cancel },
	},
	"delete": {
		Verb: "Delete", Icon: "trash", Danger: true,
		Explain: "Running tasks are kept. This cannot be undone.",
		None:    "Delete applies to every task except running ones.",
		path:    "/tasks/bulk/delete",
		allows:  taskmill.State.CanDelete,
		do:      (*taskmill.Client).DeleteMatching,
		count:   func(c *taskmill.CountResult) taskmill.TaskCount { return c.Delete },
	},
}

// filterRow is one filter that a bulk action's page shows.
type filterRow struct {
	Title         string
	Values        []string
	Mono          bool
	Group         bool      // the values are FIFO group keys
	Since, Before time.Time // the bounds of a row of a range, which the script words in the reader's time zone
}

// bulkData is what a bulk action's page shows.
type bulkData struct {
	bulkAction
	Filters []filterRow
	N       int64  // the tasks that the action would change
	Tasks   string // N in words
	Path    string // where its form sends the action
	Back    string // the task list of the filters
}

// bulkSelection reads the selection of a bulk action from the query. It
// refuses one whose range is not valid, or that has no filter: a bulk action
// needs one, so that it never acts on every task by mistake.
func (s *server) bulkSelection(w http.ResponseWriter, r *http.Request) (sel selection, ok bool) {
	sel, err := selectionOf(r.URL.Query())
	if err != nil {
		s.refuse(w, r, http.StatusBadRequest, "Invalid request", reason(err), backTo(listPath(filterQuery(sel.filter))))
		return sel, false
	}
	if !sel.filtered() {
		s.refuse(w, r, http.StatusBadRequest, "Choose filters first",
			"A bulk action acts on the tasks that the task list's filters select.", backTo("/tasks"))
		return sel, false
	}
	return sel, true
}

// bulkPage shows what a bulk action would change, with a button to do it:
// the confirmation. Without the script it is a page, and with it, the
// dialog shows it over the task list. It counts the tasks once, and does
// not update itself.
func (s *server) bulkPage(w http.ResponseWriter, r *http.Request) {
	if s.refuseIfReadOnly(w, r) {
		return
	}

	a, ok := bulkActions[r.PathValue("action")]
	if !ok {
		s.notFound(w, r)
		return
	}

	sel, ok := s.bulkSelection(w, r)
	if !ok {
		return
	}

	n, err := a.changes(r.Context(), s.client, sel)
	if errors.Is(err, taskmill.ErrInvalidArgument) {
		s.refuse(w, r, http.StatusBadRequest, "Invalid filter", reason(err), link{"/tasks", "Clear the filters", "clear"})
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}

	f := sel.filter
	since, before := sel.bounds()
	var states, period []string
	for _, st := range f.States {
		states = append(states, string(st))
	}
	if !since.IsZero() || !before.IsZero() {
		_, full := rangeWords(since, before, time.Now())
		period = []string{full}
	}
	var rows []filterRow
	for _, row := range []filterRow{
		{Title: "State", Values: states},
		{Title: "Queue", Values: f.Queues},
		{Title: "Kind", Values: f.Kinds, Mono: true},
		{Title: "FIFO group", Values: f.GroupKeys, Mono: true, Group: true},
		{Title: sel.order.Time, Values: period, Since: since, Before: before},
	} {
		if len(row.Values) > 0 {
			rows = append(rows, row)
		}
	}

	// The form carries where a run that stopped early continues, and what
	// it did so far.
	action := sel.query()
	if q := r.URL.Query(); q.Get("cursor") != "" {
		action.Set("cursor", q.Get("cursor"))
		for _, key := range []string{"count", "conflicts"} {
			action.Set(key, strconv.FormatInt(queryNumber(q, key), 10))
		}
	}

	s.render(w, r, http.StatusOK, "bulk.html", page{Title: a.Verb + " tasks", Nav: "tasks", Static: true, Dead: s.deadCount(r), Data: bulkData{
		bulkAction: a, Filters: rows, N: n.N, Tasks: tasks(n),
		Path: s.path(a.path + "?" + action.Encode()), Back: s.path(listPath(sel.query())),
	}})
}

// confirmation is what the page that asks before an action on one task,
// queue, or schedule shows, as bulkPage asks before an action on many. The
// action's button is a link to it: without the script it is a page, and
// with it, the dialog shows it over the page of the button. The address of
// an action that does not ask, such as a resume, is not found, also on a
// read-only dashboard.
type confirmation struct {
	Question string // what the dialog's title asks
	Explain  string // what the action does
	Verb     string // what its button says
	Icon     string
	Danger   bool
	Path     string // where its form sends the action
	Back     link   // the page of the action's button
}

// confirm answers with the page that asks c, in the section nav. It asks
// only: the action is its form's.
func (s *server) confirm(w http.ResponseWriter, r *http.Request, nav string, c confirmation, back string) {
	c.Back = backTo(back)
	s.render(w, r, http.StatusOK, "confirm.html", page{
		Title: strings.TrimSuffix(c.Question, "?"), Nav: nav, Static: true, Dead: s.deadCount(r), Data: c,
	})
}

// askTask asks before an action on one task. It reads the task: a cancel
// does not do the same to a running task.
func (s *server) askTask(w http.ResponseWriter, r *http.Request) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		s.notFound(w, r)
		return
	}

	n, action := strconv.FormatInt(id, 10), r.PathValue("action")
	var c confirmation
	switch action {
	case "retry":
		c = confirmation{Question: "Retry task #" + n + "?", Explain: "It runs again with a fresh set of attempts.", Verb: "Retry", Icon: "retry"}
	case "cancel":
		c = confirmation{Question: "Cancel task #" + n + "?", Explain: "It will not run.", Verb: "Cancel task", Icon: "cancel"}
	case "delete":
		c = confirmation{Question: "Delete task #" + n + "?", Explain: "This cannot be undone.", Verb: "Delete", Icon: "trash", Danger: true}
	default:
		s.notFound(w, r)
		return
	}

	if s.refuseIfReadOnly(w, r) {
		return
	}

	info, err := s.client.Get(r.Context(), id)
	if errors.Is(err, taskmill.ErrNotFound) {
		s.taskNotFound(w, r, id)
		return
	}
	if err != nil {
		s.fail(w, r, err)
		return
	}

	c.Path = "/tasks/" + n + "/" + action
	switch {
	case action == "cancel" && info.State == taskmill.StateRunning:
		c.Explain = "Its handler's context is canceled, and the task becomes canceled when the handler returns."
	case action == "delete":
		c.Path += query("queue", info.Queue, "state", string(info.State))
	}
	s.confirm(w, r, "tasks", c, "/tasks/"+n)
}

// askQueue asks before a queue is paused; a queue resumes without asking.
// The query names the queue and the period of the overview, as for
// queueAction.
func (s *server) askQueue(w http.ResponseWriter, r *http.Request) {
	if r.PathValue("action") != "pause" {
		s.notFound(w, r)
		return
	}
	if s.refuseIfReadOnly(w, r) {
		return
	}

	q := r.URL.Query()
	name, period := q.Get("name"), periodOf(q.Get("range")).Name
	if name == "" {
		s.refuse(w, r, http.StatusBadRequest, "Invalid request", "The address names no queue.", backTo(overviewOf(q)))
		return
	}
	s.confirm(w, r, "overview", confirmation{
		Question: "Pause queue " + visible(name) + "?", Explain: "Running tasks finish, and no new ones start until you resume it.",
		Verb: "Pause queue", Icon: "pause", Path: "/queues/pause" + query("name", name, "range", period),
	}, overviewOf(q))
}

// askSchedule asks before a schedule runs now, or is paused; a schedule
// resumes without asking. The query names the schedule, which it reads: a
// schedule that is not there gets the answer of its action.
func (s *server) askSchedule(w http.ResponseWriter, r *http.Request) {
	name := r.URL.Query().Get("name")
	var c confirmation
	switch r.PathValue("action") {
	case "run":
		c = confirmation{Question: "Run " + visible(name) + " now?", Explain: "Its regular timetable stays as it is.", Verb: "Run now", Icon: "bolt"}
	case "pause":
		c = confirmation{Question: "Pause " + visible(name) + "?", Explain: "Runs missed while paused collapse into one when you resume it.", Verb: "Pause schedule", Icon: "pause"}
	default:
		s.notFound(w, r)
		return
	}

	if s.refuseIfReadOnly(w, r) {
		return
	}
	if name == "" {
		s.refuse(w, r, http.StatusBadRequest, "Invalid request", "The address names no schedule.", backTo("/schedules"))
		return
	}

	schedules, err := s.client.Schedules(r.Context())
	if err != nil {
		s.fail(w, r, err)
		return
	}
	if !slices.ContainsFunc(schedules, func(info taskmill.ScheduleInfo) bool { return info.Name == name }) {
		s.actionFailed(w, r, taskmill.ErrNotFound, "/schedules")
		return
	}

	c.Path = "/schedules/" + r.PathValue("action") + query("name", name)
	s.confirm(w, r, "schedules", c, "/schedules")
}

// notices are the messages shown after an action, by the code in the
// redirect's "done" parameter. Only these fixed texts are shown, so a link
// cannot make the dashboard display text of its choosing.
var notices = map[string]string{
	"retry":           "Task retried. It runs again with a fresh set of attempts.",
	"cancel":          "Task canceled. A running task stops when its handler returns.",
	"delete":          "Task deleted.",
	"queue-pause":     "Queue paused. Running tasks finish; no new ones start.",
	"queue-resume":    "Queue resumed.",
	"schedule-pause":  "Schedule paused.",
	"schedule-resume": "Schedule resumed.",
	"schedule-run":    "The schedule runs within a second.",
	"retry-all":       "{tasks} retried. They run again with fresh attempts.",
	"retry-more":      "{tasks} retried so far; more remain.",
	"retry-skipped":   "{tasks} retried; other work held {skipped}. Try again for those.",
	"retry-conflicts": "{tasks} retried; {conflicts} not, because another task holds the same dedupe key.",
	"cancel-all":      "{tasks} canceled. Running tasks stop when their handlers return.",
	"cancel-more":     "{tasks} canceled so far; more remain.",
	"cancel-skipped":  "{tasks} canceled; other work held {skipped}. Try again for those.",
	"delete-all":      "{tasks} deleted.",
	"delete-more":     "{tasks} deleted so far; more remain.",
	"delete-skipped":  "{tasks} deleted; other work held {skipped}. Try again for those.",
}

// notice returns the notice that a query asks for, with the numbers of
// tasks in its "count", "skipped", and "conflicts" parameters for a bulk
// action.
func notice(q url.Values) string {
	text := notices[q.Get("done")]
	if !strings.Contains(text, "{tasks}") {
		return text
	}

	n, err := strconv.ParseInt(q.Get("count"), 10, 64)
	if err != nil || n < 0 {
		return ""
	}

	text = strings.Replace(text, "{tasks}", tasks(taskmill.TaskCount{N: n}), 1)
	for _, key := range []string{"skipped", "conflicts"} {
		text = strings.Replace(text, "{"+key+"}", tasks(taskmill.TaskCount{N: queryNumber(q, key)}), 1)
	}
	return text
}

// queryNumber reads a count of tasks from the query; 0 if it is not one.
func queryNumber(q url.Values, key string) int64 {
	n, err := strconv.ParseInt(q.Get(key), 10, 64)
	if err != nil || n < 0 {
		return 0
	}
	return n
}

// plus adds two counts of tasks, at most up to the largest int64: a count
// that a link carries may be any number.
func plus(a, b int64) int64 {
	return a + min(b, math.MaxInt64-a)
}

func (s *server) taskAction(w http.ResponseWriter, r *http.Request) {
	if s.refuseIfReadOnly(w, r) {
		return
	}

	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		s.notFound(w, r)
		return
	}

	verb, target := r.PathValue("action"), "/tasks/"+strconv.FormatInt(id, 10)
	var do func(context.Context, int64) error
	switch verb {
	case "retry":
		do = s.client.Retry
	case "cancel":
		do = s.client.Cancel
	case "delete":
		// The task's page is gone: the action leads to the list of its queue
		// and state, which the page that asked put in the query.
		q := r.URL.Query()
		do, target = s.client.Delete, "/tasks"+query("queue", q.Get("queue"), "state", q.Get("state"))
	default:
		s.notFound(w, r)
		return
	}

	a := Action{Name: verb + " task", TaskID: id}
	if s.stopped(w, r, a, target) {
		return
	}
	s.finishAction(w, r, do(r.Context(), id), target, verb, a.Name, strconv.FormatInt(id, 10))
}

// queueAction pauses or resumes the queue that the query names. A name is
// any text, and a path cannot carry every name: a browser resolves a segment
// of dots away, escaped or not. So the name travels as the filters of a bulk
// action do. The query also names the period of the overview's charts, and
// the action leads back to the overview of that period: the charts stay as
// the reader set them.
func (s *server) queueAction(w http.ResponseWriter, r *http.Request) {
	if s.refuseIfReadOnly(w, r) {
		return
	}

	verb := r.PathValue("action")
	var do func(context.Context, string) error
	switch verb {
	case "pause":
		do = s.client.PauseQueue
	case "resume":
		do = s.client.ResumeQueue
	default:
		s.notFound(w, r)
		return
	}

	q := r.URL.Query()
	a, target := Action{Name: verb + " queue", Queue: q.Get("name")}, overviewOf(q)
	if s.stopped(w, r, a, target) {
		return
	}
	s.finishAction(w, r, do(r.Context(), a.Queue), target, "queue-"+verb, a.Name, a.Queue)
}

// overviewOf returns the address of the overview of the period that the
// query's "range" names: its plain address for the first period, or for a
// name that is no period's.
func overviewOf(q url.Values) string {
	if p := periodOf(q.Get("range")); p != chartPeriods[0] {
		return "/?range=" + p.Name
	}
	return "/"
}

// scheduleAction pauses, resumes, or runs the schedule that the query names,
// as queueAction names its queue.
func (s *server) scheduleAction(w http.ResponseWriter, r *http.Request) {
	if s.refuseIfReadOnly(w, r) {
		return
	}

	verb := r.PathValue("action")
	var do func(context.Context, string) error
	switch verb {
	case "pause":
		do = s.client.PauseSchedule
	case "resume":
		do = s.client.ResumeSchedule
	case "run":
		do = s.client.RunSchedule
	default:
		s.notFound(w, r)
		return
	}

	a := Action{Name: verb + " schedule", Schedule: r.URL.Query().Get("name")}
	if s.stopped(w, r, a, "/schedules") {
		return
	}
	s.finishAction(w, r, do(r.Context(), a.Schedule), "/schedules", "schedule-"+verb, a.Name, a.Schedule)
}

// finishAction logs an action that succeeded and redirects to target with
// the code of its notice, done, or explains why the action did not apply.
// The target may have a query of its own.
func (s *server) finishAction(w http.ResponseWriter, r *http.Request, err error, target, done, action, name string) {
	if err != nil {
		s.actionFailed(w, r, err, target)
		return
	}

	s.logger.LogAttrs(r.Context(), slog.LevelInfo, "dashboard action",
		slog.String(logKeyAction, action), slog.String(logKeyTarget, name))

	sep := "?"
	if strings.Contains(target, "?") {
		sep = "&"
	}
	http.Redirect(w, r, s.path(target+sep+"done="+done), http.StatusSeeOther) //nolint:gosec // a path of the dashboard, whose query the request adds to only through url.Values
}

// actionFailed explains why an action did not apply: the error says it, as
// for a retry that another task's dedupe key refuses. An action with a value
// that is not valid, such as an unknown state or an empty name, is a bad
// request, as the same value is on a page. An action that does not fit the
// task or the schedule as it is now is not possible.
func (s *server) actionFailed(w http.ResponseWriter, r *http.Request, err error, back string) {
	switch {
	case errors.Is(err, taskmill.ErrNotFound):
		if strings.HasPrefix(back, "/tasks/") {
			back = "/tasks" // the task's own page is gone too
		}
		s.status(w, r, http.StatusNotFound, "Not found", statusPage{
			Glyph: "search",
			Text:  "What the action was for no longer exists. It may have been deleted meanwhile.", Actions: []link{backTo(back)},
		})
	case errors.Is(err, taskmill.ErrInvalidArgument):
		s.refuse(w, r, http.StatusBadRequest, "Invalid request", reason(err), backTo(back))
	case errors.Is(err, taskmill.ErrInvalidState), errors.Is(err, taskmill.ErrConflict):
		s.refuse(w, r, http.StatusConflict, "Not possible", reason(err), backTo(back))
	default:
		s.failWith(w, r, err, "", back)
	}
}

// bulkAction retries, cancels, or deletes every task of the selection in
// the query: the tasks that its filters select, in its range. It works for
// half the time left before the request's deadline, so that it answers in
// time. If more tasks remain, it leads back to its page, whose form
// continues where it stopped. If it left tasks that other work held, it
// leads back to its page, which offers to try those again. Otherwise it
// leads to the task list, and says how many tasks a retry left because
// other tasks hold their dedupe keys: trying again does not help those.
// Only its page carries where a run continues, with the counts of the
// requests before, which BulkResult lets it add up: the task list always
// shows every task of the selection.
func (s *server) bulkAction(w http.ResponseWriter, r *http.Request) {
	if s.refuseIfReadOnly(w, r) {
		return
	}

	name := r.PathValue("action")
	a, ok := bulkActions[name]
	if !ok {
		s.notFound(w, r)
		return
	}

	sel, ok := s.bulkSelection(w, r)
	if !ok || s.stopped(w, r, Action{Name: name + " tasks", Filter: sel.filter}, listPath(sel.query())) {
		return
	}

	end, _ := r.Context().Deadline() // the deadline handler sets one
	ctx, cancel := context.WithDeadlineCause(r.Context(), time.Now().Add(time.Until(end)/2), errBudget)
	defer cancel()

	carried := r.URL.Query()
	p := &taskmill.BulkParams{Filter: sel.filter, Cursor: carried.Get("cursor")}
	res, err := a.do(s.client, ctx, p)
	more := err != nil && errors.Is(context.Cause(ctx), errBudget)
	if err == nil || more || res.Changed > 0 {
		s.logger.LogAttrs(r.Context(), slog.LevelInfo, "dashboard action",
			slog.String(logKeyAction, name+" tasks"), slog.String(logKeyTarget, sel.query().Encode()),
			slog.Int64(logKeyTasks, res.Changed), slog.Int64(logKeySkip, res.Skipped))
	}
	if err != nil && !more {
		s.actionFailed(w, r, err, listPath(sel.query()))
		return
	}

	// A run that continues adds the counts of the requests before. A run
	// that tries skipped tasks again starts over, and carries none.
	if p.Cursor != "" {
		res.Changed = plus(res.Changed, queryNumber(carried, "count"))
		res.Conflicts = plus(res.Conflicts, queryNumber(carried, "conflicts"))
	}

	q := sel.query()
	q.Set("count", strconv.FormatInt(res.Changed, 10))
	target := "/tasks?"
	switch {
	case more:
		target = a.path + "?"
		q.Set("done", name+"-more")
		q.Set("cursor", res.Next)
		q.Set("conflicts", strconv.FormatInt(res.Conflicts, 10))
	case res.Skipped > 0:
		target = a.path + "?"
		q.Set("done", name+"-skipped")
		q.Set("skipped", strconv.FormatInt(res.Skipped, 10))
	case res.Conflicts > 0:
		q.Set("done", name+"-conflicts")
		q.Set("conflicts", strconv.FormatInt(res.Conflicts, 10))
	default:
		q.Set("done", name+"-all")
	}

	http.Redirect(w, r, s.path(target+q.Encode()), http.StatusSeeOther) //nolint:gosec // the request adds only a query to a fixed path
}

// refuseIfReadOnly refuses an action of a read-only dashboard, and says so.
func (s *server) refuseIfReadOnly(w http.ResponseWriter, r *http.Request) bool {
	if !s.readOnly {
		return false
	}
	s.status(w, r, http.StatusForbidden, "Read-only dashboard", statusPage{
		Glyph:   "lock",
		Text:    "This dashboard shows the tasks, and does not change them.",
		Actions: []link{{"/", "Back to the overview", "back"}},
	})
	return true
}

// stopped runs the application's hook, if there is one, before the action
// a, and reports whether it keeps the action from running. Then it has
// answered the request: with the message of a refusal, or, if the hook
// failed, only that the action did not run. The error of a hook that failed
// may hold what the reader must not see, so only the server log has it.
func (s *server) stopped(w http.ResponseWriter, r *http.Request, a Action, back string) bool {
	if s.beforeAction == nil {
		return false
	}

	ctx := r.Context()
	err := s.beforeAction(ctx, a)
	if err == nil {
		return false
	}

	if refused, ok := errors.AsType[*refusedError](err); ok {
		s.refuse(w, r, http.StatusForbidden, "Action refused", refused.message, backTo(back))
		return true
	}

	if errors.Is(ctx.Err(), context.Canceled) {
		return true // the client went away, as in failWith
	}
	s.logger.LogAttrs(ctx, slog.LevelWarn, "dashboard request failed",
		slog.String(logKeyPath, r.URL.Path), slog.Any(logKeyError, fmt.Errorf("BeforeAction: %w", err)))
	s.status(w, r, http.StatusInternalServerError, "The action did not run", statusPage{
		Glyph: "alert", Text: "The application checks each action first, and the check failed. The server log has the details.",
		Actions: []link{backTo(back)}, Retry: true,
	})
	return true
}
