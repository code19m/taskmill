package ui_test

import (
	"context"
	"errors"
	"fmt"
	"html"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/code19m/taskmill"
	"github.com/code19m/taskmill/ui"
)

func TestActions(t *testing.T) {
	t.Parallel()
	client := setup(t)
	ctx := t.Context()
	res, err := client.Enqueue(ctx, greet{Name: "x"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	logs := &actionLog{}
	h := handler(t, client, &ui.Config{Logger: slog.New(logs)})
	id := strconv.FormatInt(res.ID, 10)

	for _, route := range postRoutes(t) {
		if rec := post(t, h, route, "cross-site"); rec.Code != http.StatusForbidden {
			t.Errorf("POST %s from another site: %d", route, rec.Code)
		}
	}

	if rec := post(t, h, "/tasks/"+id+"/cancel", "same-origin"); rec.Code != http.StatusSeeOther {
		t.Fatalf("cancel: %d %s", rec.Code, rec.Body)
	}
	if info, _ := client.Get(ctx, res.ID); info.State != taskmill.StateCanceled {
		t.Fatalf("task is %s after cancel", info.State)
	}

	if rec := post(t, h, "/tasks/"+id+"/cancel", "same-origin"); rec.Code != http.StatusConflict {
		t.Fatalf("second cancel: %d", rec.Code)
	}

	if rec := post(t, h, "/tasks/"+id+"/retry", "same-origin"); rec.Code != http.StatusSeeOther {
		t.Fatalf("retry: %d", rec.Code)
	}

	if rec := post(t, h, "/queues/pause?name=default", "same-origin"); rec.Code != http.StatusSeeOther {
		t.Fatalf("pause: %d", rec.Code)
	}

	if rec := post(t, h, "/tasks/"+id+"/delete", "same-origin"); rec.Code != http.StatusSeeOther {
		t.Fatalf("delete: %d", rec.Code)
	}
	if _, err := client.Get(context.WithoutCancel(ctx), res.ID); err == nil {
		t.Fatal("deleted task still exists")
	}

	want := []string{"cancel task " + id, "retry task " + id, "pause queue default", "delete task " + id}
	if !slices.Equal(logs.actions, want) {
		t.Fatalf("logged actions %v, want %v", logs.actions, want)
	}
}

func TestActionNotices(t *testing.T) {
	t.Parallel()
	client := setup(t)
	h := handler(t, client, nil)
	rec := post(t, h, "/queues/pause?name=default", "same-origin")
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/?done=queue-pause" {
		t.Fatalf("pause: %d to %q", rec.Code, rec.Header().Get("Location"))
	}

	if _, body, _ := get(t, h, "/?done=queue-pause"); !strings.Contains(body, "Queue paused.") {
		t.Fatal("no notice after pausing")
	}

	// Only fixed notices are shown, never text from the address.
	for _, path := range []string{"/?done=%3Cb%3Ehi", "/?done=retry-all&count=%3Cb%3E"} {
		if _, body, _ := get(t, h, path); strings.Contains(body, "data-toast") {
			t.Fatalf("%s: a notice was shown", path)
		}
	}
}

// Pause and Resume on the overview lead back to the overview with the period
// of the charts that the reader chose: each form carries the period of its
// page, and the server takes only a period that it knows. The first period
// is the overview's plain address. An action that is refused leads back
// there too.
func TestQueueActionsKeepThePeriodOfTheCharts(t *testing.T) {
	t.Parallel()
	client := setup(t)
	if err := keepQueue(t.Context(), client, "mail"); err != nil {
		t.Fatal(err)
	}

	h := handler(t, client, &ui.Config{Prefix: "/admin"})
	for _, c := range []struct{ page, back string }{
		{"/admin/?range=24h", "/admin/?range=24h"},
		{"/admin/?range=6h", "/admin/?range=6h"},
		{"/admin/", "/admin/"},
		{"/admin/?range=1h", "/admin/"},
		{"/admin/?range=7y", "/admin/"},
	} {
		for _, step := range [][2]string{{"Pause", "queue-pause"}, {"Resume", "queue-resume"}} {
			sep := "?"
			if strings.Contains(c.back, "?") {
				sep = "&"
			}
			rec := post(t, h, rowForms(t, h, c.page, "mail")[step[0]], "same-origin")
			if got, want := rec.Header().Get("Location"), c.back+sep+"done="+step[1]; rec.Code != http.StatusSeeOther || got != want {
				t.Errorf("%s on %s: status %d to %q, want 303 to %q", step[0], c.page, rec.Code, got, want)
			}
		}
	}

	// What the address of an action says is not trusted: only a period's name
	// reaches the address that the action leads to.
	for _, period := range []string{"24h%26done%3Dretry", "%2F%2Fexample.com", "24h%0d%0aSet-Cookie:x"} {
		rec := post(t, h, "/admin/queues/pause?name=mail&range="+period, "same-origin")
		if got := rec.Header().Get("Location"); rec.Code != http.StatusSeeOther || got != "/admin/?done=queue-pause" {
			t.Errorf("Pause with the period %q: status %d to %q, want 303 to the overview's plain address", period, rec.Code, got)
		}
	}

	rec := post(t, h, "/admin/queues/pause?range=24h", "same-origin") // no queue
	if body := rec.Body.String(); rec.Code != http.StatusBadRequest || !strings.Contains(body, `<a class="btn primary" href="/admin/?range=24h">`) {
		t.Errorf("Pause without a queue on the 24h overview: status %d, want 400 and the way back to that overview\n%s", rec.Code, body)
	}
}

// A queue or a schedule may have any name, and the buttons of its row must
// act on it whatever the name holds: a colon, which starts an address with a
// scheme; dots, which a browser resolves out of a path; the characters that
// end a path or an attribute; or a line break. The test sends each form as
// the page renders it, to the address that a browser makes of its action.
func TestActionsWorkForAnyName(t *testing.T) {
	t.Parallel()
	client := setup(t)
	names := []string{"emails:high", ".", "..", "a/b?c#d%2Fe", `x"><script>`, "two\nlines"}
	schedules := make([]taskmill.Schedule, len(names))
	for i, name := range names {
		if err := keepQueue(t.Context(), client, name); err != nil {
			t.Fatal(err)
		}
		schedules[i] = taskmill.Schedule{Name: name, Cron: "@daily", Args: greet{}}
	}

	storeSchedules(t, client, schedules)
	h := handler(t, client, &ui.Config{Prefix: "/admin"})
	due := func(sc taskmill.ScheduleInfo) bool { return !sc.NextRunAt.After(time.Now()) }
	paused := func(sc taskmill.ScheduleInfo) bool { return sc.Paused }

	for _, name := range names {
		send(t, h, rowForms(t, h, "/admin/", name)["Pause"], http.StatusSeeOther)
		if got := pausedQueues(t, client); !slices.Equal(got, []string{name}) {
			t.Fatalf("after Pause on the queue %q, the queues %q are paused", name, got)
		}
		send(t, h, rowForms(t, h, "/admin/", name)["Resume"], http.StatusSeeOther)
		if got := pausedQueues(t, client); len(got) != 0 {
			t.Fatalf("after Resume on the queue %q, the queues %q are paused", name, got)
		}

		before := rowForms(t, h, "/admin/schedules", name)
		send(t, h, before["Run now"], http.StatusSeeOther)
		if got := schedulesThat(t, client, due); !slices.Contains(got, name) {
			t.Fatalf("after Run now on the schedule %q, the schedules %q are due", name, got)
		}
		send(t, h, before["Pause"], http.StatusSeeOther)
		if got := schedulesThat(t, client, paused); !slices.Equal(got, []string{name}) {
			t.Fatalf("after Pause on the schedule %q, the schedules %q are paused", name, got)
		}
		send(t, h, before["Run now"], http.StatusConflict) // a paused schedule does not run
		send(t, h, rowForms(t, h, "/admin/schedules", name)["Resume"], http.StatusSeeOther)
		if got := schedulesThat(t, client, paused); len(got) != 0 {
			t.Fatalf("after Resume on the schedule %q, the schedules %q are paused", name, got)
		}
	}
}

// An action that cannot be undone, or that does more than its button says,
// asks first, with or without the script: its button is a link to the page
// that asks, which changes nothing, and whose form sends the action. With
// the script, the dialog shows that page, under the question that it
// names. Resume asks nothing. A deleted task's page is gone, so the delete
// leads to the list of the task's queue and state.
func TestActionsAskFirst(t *testing.T) {
	t.Parallel()
	client, pool, schema := setupDB(t)
	storeSchedules(t, client, []taskmill.Schedule{{Name: "nightly", Cron: "@daily", Args: greet{}}})
	if err := keepQueue(t.Context(), client, "mail"); err != nil {
		t.Fatal(err)
	}
	res, err := client.EnqueueMany(t.Context(), []taskmill.EnqueueParams{
		{Args: greet{}, Options: &taskmill.EnqueueOptions{Queue: "mail"}},
		{Args: greet{}, Options: &taskmill.EnqueueOptions{Queue: "mail"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	dead, running := strconv.FormatInt(res[0].ID, 10), strconv.FormatInt(res[1].ID, 10)
	if _, err := pool.Exec(t.Context(), `UPDATE `+schema+`.tasks SET state = 'dead', finalized_at = now() WHERE id = $1`, res[0].ID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(t.Context(), `UPDATE `+schema+`.tasks SET state = 'running', attempt = 1, attempted_at = now(),
	    attempted_by = 'w', lease_expires_at = now() + interval '1 minute' WHERE id = $1`, res[1].ID); err != nil {
		t.Fatal(err)
	}

	h := handler(t, client, nil)
	for _, c := range []struct {
		page, button, question, explain, sends string
	}{
		{"/tasks/" + dead, "Retry", "Retry task #" + dead + "?", "It runs again with a fresh set of attempts.", "/tasks/" + dead + "/retry"},
		{"/tasks/" + dead, "Delete", "Delete task #" + dead + "?", "This cannot be undone.", "/tasks/" + dead + "/delete?queue=mail&state=dead"},
		{"/tasks/" + running, "Cancel", "Cancel task #" + running + "?", "Its handler&#39;s context is canceled", "/tasks/" + running + "/cancel"},
		{"/?range=6h", "Pause", "Pause queue mail?", "Running tasks finish", "/queues/pause?name=mail&range=6h"},
		{"/schedules", "Run now", "Run nightly now?", "Its regular timetable stays as it is.", "/schedules/run?name=nightly"},
		{"/schedules", "Pause", "Pause nightly?", "Runs missed while paused collapse", "/schedules/pause?name=nightly"},
	} {
		_, page, _ := get(t, h, c.page)
		link := regexp.MustCompile(`<a class="btn[^"]*" href="([^"]*)" data-dialog><svg.*?</svg>` + c.button + `</a>`).FindStringSubmatch(page)
		if link == nil {
			t.Errorf("%s: %s is no link to the page that asks first\n%s", c.page, c.button, page)
			continue
		}

		code, asks, _ := get(t, h, html.UnescapeString(link[1]))
		form := askingForm.FindStringSubmatch(asks)
		if code != http.StatusOK || form == nil || html.UnescapeString(form[1]) != c.sends ||
			!strings.Contains(asks, `data-dialog-title="`+html.EscapeString(c.question)+`"`) || !strings.Contains(asks, "<p>"+c.explain) {
			t.Errorf("%s, %s: status %d, want a page that asks %q, says %q, and sends %s\n%s", c.page, link[1], code, c.question, c.explain, c.sends, asks)
		}
	}

	// Asking changed nothing.
	if info, err := client.Get(t.Context(), res[0].ID); err != nil || info.State != taskmill.StateDead {
		t.Fatalf("after the pages that ask, the dead task is %v, %v", info, err)
	}
	if paused := pausedQueues(t, client); len(paused) != 0 {
		t.Fatalf("after the page that asks, the queues %q are paused", paused)
	}

	rec := post(t, h, "/tasks/"+dead+"/delete?queue=mail&state=dead", "same-origin")
	if got := rec.Header().Get("Location"); rec.Code != http.StatusSeeOther || got != "/tasks?queue=mail&state=dead&done=delete" {
		t.Errorf("delete: status %d to %q, want 303 to the list of the task's queue and state", rec.Code, got)
	}

	for _, page := range []string{"/tasks/" + running + "/archive", "/queues/resume?name=mail", "/schedules/resume?name=nightly", "/tasks/x/delete"} {
		if code, _, _ := get(t, h, page); code != http.StatusNotFound {
			t.Errorf("%s: status %d, want 404: no action there asks first", page, code)
		}
	}
	if code, _, _ := get(t, h, "/tasks/"+dead+"/delete"); code != http.StatusNotFound {
		t.Errorf("the page that asks before deleting a deleted task: status %d, want 404", code)
	}
	if code, _, _ := get(t, h, "/schedules/run?name=gone"); code != http.StatusNotFound {
		t.Errorf("the page that asks before running a schedule that is not there: status %d, want 404", code)
	}
}

// An action with a value that is not valid is a bad request, as a page with
// the same value is, and so is the page that asks before an action on no
// queue or schedule. Only an action that does not fit the task as it is now
// is a conflict.
func TestActionsRefuseValuesThatAreNotValid(t *testing.T) {
	t.Parallel()
	h := handler(t, setup(t), nil)
	for _, target := range []string{
		"/tasks/bulk/retry?state=bogus", "/tasks/bulk/retry?state=dead&cursor=zzz",
		"/queues/pause", "/queues/resume?name=%ff", "/schedules/run?name=",
	} {
		rec := post(t, h, target, "same-origin")
		if body := rec.Body.String(); rec.Code != http.StatusBadRequest || !strings.Contains(body, "<h1>Invalid request</h1>") {
			t.Errorf("POST %s: status %d, want 400 and a page that says so\n%s", target, rec.Code, body)
		}
	}
	for _, page := range []string{"/queues/pause", "/schedules/run", "/schedules/pause?name="} {
		if code, body, _ := get(t, h, page); code != http.StatusBadRequest || !strings.Contains(body, "<h1>Invalid request</h1>") {
			t.Errorf("GET %s: status %d, want 400 and a page that says so\n%s", page, code, body)
		}
	}
}

// postRoutes returns a path for each POST route of the dashboard. It reads
// the routes from where New registers them, so it never misses a new one.
func postRoutes(t *testing.T) []string {
	t.Helper()
	src, err := os.ReadFile("ui.go")
	if err != nil {
		t.Fatal(err)
	}

	wildcard := regexp.MustCompile(`\{[^}]*\}`)
	var paths []string
	for _, m := range regexp.MustCompile(`mux\.Handle(?:Func)?\("POST (/[^"]*)"`).FindAllStringSubmatch(string(src), -1) {
		paths = append(paths, wildcard.ReplaceAllString(m[1], "1"))
	}

	if len(paths) == 0 {
		t.Fatal("ui.go registers no POST route in the form that this test reads")
	}
	return paths
}

func TestReadOnly(t *testing.T) {
	t.Parallel()
	client := setup(t)
	storeSchedules(t, client, []taskmill.Schedule{{Name: "nightly", Cron: "@daily", Args: greet{}}})
	res, err := client.Enqueue(t.Context(), greet{Name: "x"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := keepQueue(t.Context(), client, "default"); err != nil {
		t.Fatal(err)
	}

	h := handler(t, client, &ui.Config{ReadOnly: true})
	id := strconv.FormatInt(res.ID, 10)

	// The pages that offer actions offer none, and say why. An action is a
	// form, or a link to the page that asks before it.
	operate := handler(t, client, nil)
	offers := func(body string) bool {
		return strings.Contains(body, `method="post"`) || strings.Contains(body, " data-dialog>")
	}
	for _, page := range []string{"/", "/schedules", "/tasks/" + id} {
		if _, body, _ := get(t, operate, page); !offers(body) {
			t.Fatalf("%s offers no action that a read-only dashboard could hide\n%s", page, body)
		}
		if _, body, _ := get(t, h, page); offers(body) || !strings.Contains(body, "read-only") {
			t.Errorf("read-only %s offers an action, or does not say that it is read-only\n%s", page, body)
		}
	}

	for _, page := range []string{"/tasks/" + id + "/delete", "/queues/pause?name=default", "/schedules/run?name=nightly"} {
		if code, _, _ := get(t, h, page); code != http.StatusForbidden {
			t.Errorf("read-only %s, the page that asks before an action: %d", page, code)
		}
	}
	for _, page := range []string{"/tasks/" + id + "/archive", "/queues/resume?name=default", "/schedules/resume?name=nightly"} {
		if code, _, _ := get(t, h, page); code != http.StatusNotFound {
			t.Errorf("read-only %s, where no action asks first: %d, want 404", page, code)
		}
	}

	if _, body, _ := get(t, h, "/tasks?queue=default"); strings.Contains(body, "/tasks/bulk/") {
		t.Errorf("read-only task list offers bulk actions:\n%s", body)
	}

	if code, _, _ := get(t, h, "/tasks/bulk/cancel?queue=default"); code != http.StatusForbidden {
		t.Errorf("read-only bulk cancel page: %d", code)
	}

	// Every action is a POST, and each is refused.
	for _, route := range postRoutes(t) {
		if rec := post(t, h, route, "same-origin"); rec.Code != http.StatusForbidden {
			t.Errorf("read-only POST %s: %d", route, rec.Code)
		}
	}
}

// The application's hook gets every action before it runs, with what the
// action is on, and the context of the request, which ends with its time.
// Here it refuses each action, and none reaches the database.
func TestBeforeActionGetsEveryAction(t *testing.T) {
	t.Parallel()
	client, _, _, _, trips := setupCounting(t)
	type userKey struct{}
	var got []ui.Action
	dashboard := handler(t, client, &ui.Config{BeforeAction: func(ctx context.Context, a ui.Action) error {
		if _, limited := ctx.Deadline(); !limited || ctx.Value(userKey{}) != "ann" {
			t.Errorf("%s: the context has the user %v, and a deadline: %t", a.Name, ctx.Value(userKey{}), limited)
		}
		got = append(got, a)
		return ui.Refuse("Not today.")
	}})
	h := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dashboard.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), userKey{}, "ann")))
	})

	actions := map[string]ui.Action{
		"/tasks/7/retry":                        {Name: "retry task", TaskID: 7},
		"/tasks/7/cancel":                       {Name: "cancel task", TaskID: 7},
		"/tasks/7/delete?queue=mail&state=dead": {Name: "delete task", TaskID: 7},
		"/tasks/bulk/retry?state=dead&since=2026-03-14T14:00Z&before=2026-03-14T14:40Z": {Name: "retry tasks", Filter: taskmill.TaskFilter{
			States:        []taskmill.State{taskmill.StateDead},
			FinishedSince: time.Date(2026, 3, 14, 14, 0, 0, 0, time.UTC), FinishedBefore: time.Date(2026, 3, 14, 14, 40, 0, 0, time.UTC),
		}},
		"/tasks/bulk/cancel?queue=mail&queue=default&kind=greet&group=a": {Name: "cancel tasks", Filter: taskmill.TaskFilter{
			Queues: []string{"mail", "default"}, Kinds: []string{"greet"}, GroupKeys: []string{"a"},
		}},
		"/tasks/bulk/delete?kind=greet&since=2026-03-14T14:00Z": {Name: "delete tasks", Filter: taskmill.TaskFilter{
			Kinds: []string{"greet"}, CreatedSince: time.Date(2026, 3, 14, 14, 0, 0, 0, time.UTC),
		}},
		"/queues/pause?name=mail&range=6h": {Name: "pause queue", Queue: "mail"},
		"/queues/resume?name=mail":         {Name: "resume queue", Queue: "mail"},
		"/schedules/pause?name=nightly":    {Name: "pause schedule", Schedule: "nightly"},
		"/schedules/resume?name=nightly":   {Name: "resume schedule", Schedule: "nightly"},
		"/schedules/run?name=nightly":      {Name: "run schedule", Schedule: "nightly"},
	}
	before := trips.n.Load()
	for target, want := range actions {
		got = nil
		if rec := post(t, h, target, "same-origin"); rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "<p>Not today.</p>") {
			t.Errorf("POST %s: status %d, want 403 and the hook's message\n%s", target, rec.Code, rec.Body)
		}
		if !reflect.DeepEqual(got, []ui.Action{want}) {
			t.Errorf("POST %s: the hook got %+v, want %+v", target, got, want)
		}
	}
	if n := trips.n.Load() - before; n != 0 {
		t.Errorf("the refused actions made %d round trips to the database, want none", n)
	}

	// A new route of an action needs a case here: it must run the hook too.
	for _, route := range postRoutes(t) {
		if !slices.ContainsFunc(slices.Collect(maps.Keys(actions)), func(target string) bool {
			target, _, _ = strings.Cut(target, "?")
			match, _ := path.Match(strings.ReplaceAll(route, "1", "*"), target)
			return match
		}) {
			t.Errorf("no action of this test is a POST %s", route)
		}
	}
}

// The hook gets no request that the dashboard refuses by itself: one from
// another site, one to a read-only dashboard, one that is no action, or one
// that would act on every task. Nor does it get the pages that ask before an
// action, which change nothing.
func TestBeforeActionGetsNoOtherRequest(t *testing.T) {
	t.Parallel()
	client := setup(t)
	hook := func(_ context.Context, a ui.Action) error {
		t.Errorf("the hook got %+v", a)
		return nil
	}
	h := handler(t, client, &ui.Config{BeforeAction: hook})
	const pause = "/queues/pause?name=mail"
	if rec := post(t, h, pause, "cross-site"); rec.Code != http.StatusForbidden {
		t.Errorf("an action from another site: status %d, want 403", rec.Code)
	}
	if rec := post(t, handler(t, client, &ui.Config{BeforeAction: hook, ReadOnly: true}), pause, "same-origin"); rec.Code != http.StatusForbidden {
		t.Errorf("an action on a read-only dashboard: status %d, want 403", rec.Code)
	}
	for target, want := range map[string]int{
		"/tasks/7/archive": http.StatusNotFound, "/tasks/x/retry": http.StatusNotFound, "/tasks/bulk/archive?state=dead": http.StatusNotFound,
		"/queues/archive?name=mail": http.StatusNotFound, "/schedules/archive?name=nightly": http.StatusNotFound,
		"/tasks/bulk/delete": http.StatusBadRequest, "/tasks/bulk/delete?state=dead&since=yesterday": http.StatusBadRequest,
	} {
		if rec := post(t, h, target, "same-origin"); rec.Code != want {
			t.Errorf("POST %s: status %d, want %d", target, rec.Code, want)
		}
	}
	for _, target := range []string{pause, "/tasks/bulk/delete?state=dead"} {
		if code, _, _ := get(t, h, target); code != http.StatusOK {
			t.Errorf("GET %s: status %d, want 200", target, code)
		}
	}
}

// An action that the hook stops does not run, and its page says so: with the
// message of a refusal, as text, or, if the hook failed, without its error,
// which only the log has. The page leads back to where the action was sent
// from. An action that the hook lets through runs.
func TestBeforeActionStopsTheAction(t *testing.T) {
	t.Parallel()
	client, _, schema := setupDB(t)
	res, err := client.Enqueue(t.Context(), greet{Name: "x"}, nil)
	if err != nil {
		t.Fatal(err)
	}

	var log strings.Builder
	var answer error // of the hook
	h := handler(t, client, &ui.Config{
		Logger:       slog.New(slog.NewTextHandler(&log, nil)),
		BeforeAction: func(context.Context, ui.Action) error { return answer },
	})
	page := "/tasks/" + strconv.FormatInt(res.ID, 10)
	back := []string{"primary " + page + " Back to the task"}
	for _, c := range []struct {
		what   string
		answer error
		want   wantStatus
	}{
		{"a refusal", ui.Refuse("Only <b>on-call</b> may cancel."), wantStatus{
			http.StatusForbidden, "Action refused", "<p>Only &lt;b&gt;on-call&lt;/b&gt; may cancel.</p>", back, false,
		}},
		{"a refusal in another error", fmt.Errorf("taskmill: check the user: %w", ui.Refuse("Ask on-call.")), wantStatus{
			http.StatusForbidden, "Action refused", "<p>Ask on-call.</p>", back, false,
		}},
		{"a refusal without a message", ui.Refuse(""), wantStatus{
			http.StatusForbidden, "Action refused", "<p>The application refused this action.</p>", back, false,
		}},
		{"a hook that failed", errors.New("dial tcp 127.0.0.1:5432: connection refused"), wantStatus{
			http.StatusInternalServerError, "The action did not run",
			"<p>The application checks each action first, and the check failed. The server log has the details.</p>", back, true,
		}},
	} {
		answer = c.answer
		checkStatusPage(t, c.what, post(t, h, page+"/cancel", "same-origin"), c.want, schema)
	}

	// A client that went away gets no answer, as anywhere.
	gone, cancel := context.WithCancel(t.Context())
	cancel()
	answer = gone.Err()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(gone, http.MethodPost, page+"/cancel", nil))
	if rec.Body.Len() != 0 {
		t.Errorf("a client that went away got an answer of %d bytes, want none", rec.Body.Len())
	}

	if info, err := client.Get(t.Context(), res.ID); err != nil || info.State != taskmill.StateAvailable {
		t.Errorf("after actions that the hook stopped, the task is %v, %v; want it as it was", info, err)
	}
	if got, want := log.String(), `level=WARN msg="dashboard request failed" path=`+page+`/cancel error="BeforeAction: dial tcp 127.0.0.1:5432: connection refused"`; strings.Count(got, "\n") != 1 || !strings.Contains(got, want) {
		t.Errorf("the log has\n%s\nwant one line, of the hook that failed: %s", got, want)
	}

	answer = nil
	send(t, h, page+"/cancel", http.StatusSeeOther)
	if info, err := client.Get(t.Context(), res.ID); err != nil || info.State != taskmill.StateCanceled {
		t.Errorf("after an action that the hook let through, the task is %v, %v; want it canceled", info, err)
	}
}

// actionLog records what the dashboard logs: every message, and each action
// with its target.
type actionLog struct {
	mu       sync.Mutex
	messages []string
	actions  []string
}

func (*actionLog) Enabled(context.Context, slog.Level) bool { return true }

func (l *actionLog) Handle(_ context.Context, r slog.Record) error {
	var action, target string
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case "action":
			action = a.Value.String()
		case "target":
			target = a.Value.String()
		}
		return true
	})
	l.mu.Lock()
	defer l.mu.Unlock()
	l.messages = append(l.messages, r.Message)
	if r.Message == "dashboard action" {
		l.actions = append(l.actions, action+" "+target)
	}

	return nil
}

func (l *actionLog) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *actionLog) WithGroup(string) slog.Handler { return l }

func TestBulkActions(t *testing.T) {
	t.Parallel()
	client, pool, schema := setupDB(t)
	ctx := t.Context()
	var ids []int64
	for range 4 {
		res, err := client.Enqueue(ctx, greet{Name: "x"}, &taskmill.EnqueueOptions{Queue: "mail"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, res.ID)
	}

	if err := client.Cancel(ctx, ids[0]); err != nil {
		t.Fatal(err)
	}

	if _, err := pool.Exec(ctx, `UPDATE `+schema+`.tasks SET state = 'running', attempt = 1, lease_token = 1,
	    lease_expires_at = now() + interval '1 hour', attempted_at = now(), attempted_by = 'w' WHERE id = $1`, ids[3]); err != nil {
		t.Fatal(err)
	}

	logs := &actionLog{}
	h := handler(t, client, &ui.Config{Logger: slog.New(logs)})

	// An action's page counts the tasks once, and confirms with or without
	// the script.
	code, body, _ := get(t, h, "/tasks/bulk/cancel?queue=mail")
	if code != http.StatusOK || !strings.Contains(body, "Cancel 3 tasks</button>") || strings.Contains(body, ` data-live>`) ||
		!strings.Contains(body, `<form class="bulk-actions" method="post" action="/tasks/bulk/cancel?queue=mail">`) {
		t.Fatalf("cancel page: %d\n%s", code, body)
	}

	// With the script, the dialog asks what the page asks, under this title.
	if want := `data-dialog-title="Cancel 3 tasks?"`; !strings.Contains(body, want) {
		t.Fatalf("cancel page: want %s in\n%s", want, body)
	}

	if rec := post(t, h, "/tasks/bulk/cancel?queue=mail", "cross-site"); rec.Code != http.StatusForbidden {
		t.Fatalf("cross-site bulk cancel: %d", rec.Code)
	}

	rec := post(t, h, "/tasks/bulk/cancel?queue=mail", "same-origin")
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/tasks?count=3&done=cancel-all&queue=mail" {
		t.Fatalf("bulk cancel: %d to %q", rec.Code, rec.Header().Get("Location"))
	}
	if _, body, _ := get(t, h, rec.Header().Get("Location")); !strings.Contains(body, "3 tasks canceled.") {
		t.Fatal("no notice after the bulk cancel")
	}

	// The running task was asked to stop: canceling it again is not offered.
	if _, body, _ := get(t, h, "/tasks/bulk/cancel?queue=mail"); !strings.Contains(body, "No task matches.") || strings.Contains(body, `method="post"`) ||
		!strings.Contains(body, `data-dialog-title="Cancel tasks"`) {
		t.Fatalf("cancel page offers the running task again, or asks about no task:\n%s", body)
	}

	if rec := post(t, h, "/tasks/bulk/delete?state=canceled", "same-origin"); rec.Code != http.StatusSeeOther {
		t.Fatalf("bulk delete: %d", rec.Code)
	}

	if code, _, _ := get(t, h, "/tasks/bulk/delete"); code != http.StatusBadRequest {
		t.Fatalf("bulk delete page without filters: %d", code)
	}

	// The dialog shows why an action failed, under the title of that page.
	if rec := post(t, h, "/tasks/bulk/delete", "same-origin"); rec.Code != http.StatusBadRequest ||
		!strings.Contains(rec.Body.String(), `data-dialog-title="Choose filters first"`) {
		t.Fatalf("bulk delete without filters: %d\n%s", rec.Code, rec.Body)
	}

	if code, _, _ := get(t, h, "/tasks/bulk/archive?queue=mail"); code != http.StatusNotFound {
		t.Fatalf("unknown bulk action: %d", code)
	}

	want := []string{"cancel tasks queue=mail", "delete tasks state=canceled"}
	if !slices.Equal(logs.actions, want) {
		t.Fatalf("logged actions %v, want %v", logs.actions, want)
	}
}

// The task list offers the bulk actions that the selected states allow,
// without counting the tasks, on the tasks of its range: of finish times, or
// of creation times. A range alone is no filter. Each is a link to the page
// that asks, marked for the script, which asks in its dialog.
func TestTaskListOffersBulkActions(t *testing.T) {
	t.Parallel()
	h := handler(t, setup(t), nil)
	for path, want := range map[string][]string{
		"/tasks":                            nil,
		"/tasks?queue=mail":                 {"/tasks/bulk/retry?queue=mail", "/tasks/bulk/cancel?queue=mail", "/tasks/bulk/delete?queue=mail"},
		"/tasks?queue=mail&state=available": {"/tasks/bulk/cancel?", "/tasks/bulk/delete?"},
		"/tasks?state=dead":                 {"/tasks/bulk/retry?state=dead", "/tasks/bulk/delete?state=dead"},
		"/tasks?state=running&kind=greet":   {"/tasks/bulk/cancel?kind=greet&amp;state=running"},
		// With a range of finish times.
		"/tasks?state=dead&since=2021-03-04T11:00Z": {
			"/tasks/bulk/retry?since=2021-03-04T11%3A00%3A00Z&amp;state=dead", "/tasks/bulk/delete?since=2021-03-04T11%3A00%3A00Z&amp;state=dead",
		},
		"/tasks?state=canceled&queue=mail&before=2021-03-04T11:00Z": {"/tasks/bulk/retry?before=2021-03-04T11%3A00%3A00Z&amp;queue=mail&amp;state=canceled", "/tasks/bulk/delete?"},
		// With a range of creation times.
		"/tasks?queue=mail&since=2021-03-04T11:00Z":                                         {"/tasks/bulk/retry?", "/tasks/bulk/cancel?", "/tasks/bulk/delete?queue=mail&amp;since=2021-03-04T11%3A00%3A00Z"},
		"/tasks?queue=mail&state=available&since=2021-03-04T11:00Z&before=2021-03-05T00:00": {"/tasks/bulk/cancel?", "/tasks/bulk/delete?"},
		"/tasks?state=dead&state=running&before=2021-03-04T11:00Z":                          {"/tasks/bulk/retry?", "/tasks/bulk/cancel?", "/tasks/bulk/delete?"},
		// A range alone is no filter.
		"/tasks?since=2021-03-04T11:00Z": nil,
	} {
		_, body, _ := get(t, h, path)
		if got := strings.Count(body, `href="/tasks/bulk/`); got != len(want) {
			t.Errorf("%s offers %d bulk actions, want %d", path, got, len(want))
		}
		if got := len(regexp.MustCompile(`href="/tasks/bulk/[^"]*" data-dialog>`).FindAllString(body, -1)); got != len(want) {
			t.Errorf("%s marks %d bulk actions for the dialog, want %d", path, got, len(want))
		}
		for _, link := range want {
			if !strings.Contains(body, `href="`+link) {
				t.Errorf("%s does not offer %s", path, link)
			}
		}
	}
}

// A bulk action that runs out of time says how far it got, and leads back to
// its page to go on.
func TestBulkActionStopsInTime(t *testing.T) {
	t.Parallel()
	picks := &pickHook{}
	client, _, _ := setupTraced(t, picks)

	// Three batches of tasks.
	params := make([]taskmill.EnqueueParams, 3000)
	for i := range params {
		params[i] = taskmill.EnqueueParams{Args: greet{Name: "x"}, Options: &taskmill.EnqueueOptions{GroupKey: strconv.Itoa(i % 10)}}
	}

	if _, err := client.EnqueueMany(t.Context(), params); err != nil {
		t.Fatal(err)
	}

	var steps []ui.Action
	h := handler(t, client, &ui.Config{BeforeAction: func(_ context.Context, a ui.Action) error {
		steps = append(steps, a)
		return nil
	}})
	hops := slowBulk(t, h, picks, "/tasks/bulk/cancel?queue=default")

	// Each request is an action to the application's hook.
	step := ui.Action{Name: "cancel tasks", Filter: taskmill.TaskFilter{Queues: []string{"default"}}}
	if want := slices.Repeat([]ui.Action{step}, len(hops)); !reflect.DeepEqual(steps, want) {
		t.Errorf("in %d requests, the hook got %+v, want %+v each time", len(hops), steps, step)
	}

	// Each page on the way counts the tasks so far.
	so := 0
	for _, hop := range hops[:len(hops)-1] {
		n, _ := strconv.Atoi(hop.to.Query().Get("count"))
		if n <= so || !strings.Contains(hop.page, html.EscapeString(number(n)+" tasks canceled so far; more remain.")) {
			t.Fatalf("after %d tasks, the page at %q:\n%s", so, hop.to, hop.page)
		}
		so = n
	}

	// The task list shows every task again, and the count of every request.
	last := hops[len(hops)-1]
	if q := last.to.Query(); len(hops) < 2 || last.to.Path != "/tasks" || q.Get("done") != "cancel-all" || q.Has("cursor") ||
		!strings.Contains(last.page, "3,000 tasks canceled.") {
		t.Fatalf("went to %q after %d requests; want the task list, and 3,000 tasks canceled in two or more:\n%s", last.to, len(hops), last.page)
	}
}

// A bulk retry that runs out of time in the request that meets a task left
// for its dedupe key still says so at the end.
func TestBulkRetryCountsConflictsAcrossRequests(t *testing.T) {
	t.Parallel()
	picks := &pickHook{}
	client, _, _ := setupTraced(t, picks)
	ctx := t.Context()

	// The oldest canceled task gave its key away, and another task holds it.
	keyed := &taskmill.EnqueueOptions{DedupeKey: "order-42"}
	refused, err := client.Enqueue(ctx, greet{Name: "a"}, keyed)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Cancel(ctx, refused.ID); err != nil {
		t.Fatal(err)
	}
	if res, err := client.Enqueue(ctx, greet{Name: "b"}, keyed); err != nil || res.Duplicate {
		t.Fatalf("enqueue of the key's new holder: %+v, %v", res, err)
	}

	// Three batches of canceled tasks after it.
	params := make([]taskmill.EnqueueParams, 3000)
	for i := range params {
		params[i] = taskmill.EnqueueParams{Args: greet{Name: "x"}, Options: &taskmill.EnqueueOptions{Queue: "fill"}}
	}
	if _, err := client.EnqueueMany(ctx, params); err != nil {
		t.Fatal(err)
	}
	if res, err := client.CancelMatching(ctx, &taskmill.BulkParams{Filter: taskmill.TaskFilter{Queues: []string{"fill"}}}); err != nil || res.Changed != 3000 {
		t.Fatalf("cancel: %+v, %v", res, err)
	}

	hops := slowBulk(t, handler(t, client, nil), picks, "/tasks/bulk/retry?state=canceled")
	last := hops[len(hops)-1]
	if q := last.to.Query(); len(hops) < 2 || q.Get("done") != "retry-conflicts" || q.Get("count") != "3000" || q.Get("conflicts") != "1" ||
		!strings.Contains(last.page, "3,000 tasks retried; 1 task not, because another task holds the same dedupe key.") {
		t.Fatalf("went to %q after %d requests; want 3,000 retried and 1 conflict in two or more:\n%s", last.to, len(hops), last.page)
	}
}

// bulkHop is where one request of a bulk action led, and the page there.
type bulkHop struct {
	to   *url.URL
	page string
}

// slowBulk sends a bulk action, and goes on from its page as a user does,
// with each request out of time in its second batch, until the action ends.
// It returns where each request led.
func slowBulk(t *testing.T, h http.Handler, picks *pickHook, target string) []bulkHop {
	t.Helper()
	defer picks.at.Store(nil)
	form := regexp.MustCompile(`<form class="bulk-actions" method="post" action="([^"]*)">`)
	var hops []bulkHop
	for range 200 {
		// A request has 400 ms, so the action works for 200 ms of it. Its
		// second batch starts only after those: the action then ends that
		// batch, and stops short of the third.
		const deadline = 400 * time.Millisecond
		ctx, cancel := context.WithTimeout(t.Context(), deadline)
		began, batch := time.Now(), 0
		hold := func() {
			if batch++; batch == 2 {
				time.Sleep(time.Until(began.Add(deadline/2 + 20*time.Millisecond)))
			}
		}
		picks.at.Store(&hold)
		req := httptest.NewRequestWithContext(ctx, http.MethodPost, target, nil)
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		cancel()

		to, _ := url.Parse(rec.Header().Get("Location"))
		_, page, _ := get(t, h, to.String())
		hops = append(hops, bulkHop{to, page})
		if !strings.HasSuffix(to.Query().Get("done"), "-more") {
			return hops
		}

		// Its page goes on where it stopped.
		match := form.FindStringSubmatch(page)
		if rec.Code != http.StatusSeeOther || to.Path != strings.SplitN(target, "?", 2)[0] || match == nil || !strings.Contains(match[1], "cursor=") {
			t.Fatalf("%d to %q, whose page:\n%s", rec.Code, to, page)
		}
		target = html.UnescapeString(match[1])
	}
	t.Fatal("the action did not end")
	return nil
}

// number formats n as the interface does.
func number(n int) string {
	s := strconv.Itoa(n)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + "," + s[i:]
	}
	return s
}

// pickHook calls a function each time a batch of a bulk action on its pool
// picks its tasks.
type pickHook struct{ at atomic.Pointer[func()] }

func (h *pickHook) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if f := h.at.Load(); f != nil && strings.Contains(d.SQL, "WITH candidates AS") {
		(*f)()
	}
	return ctx
}

func (*pickHook) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// countedStates records the states that each count of tasks on its pool
// reads.
type countedStates struct {
	mu     sync.Mutex
	counts [][]string
}

func (c *countedStates) TraceBatchStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceBatchStartData) context.Context {
	for _, q := range d.Batch.QueuedQueries {
		if !strings.Contains(q.SQL, "unflagged") {
			continue
		}
		if states, ok := q.Arguments[3].([]string); ok { // $4, after the queues, kinds, and groups
			c.mu.Lock()
			c.counts = append(c.counts, slices.Sorted(slices.Values(states)))
			c.mu.Unlock()
		}
	}
	return ctx
}

func (*countedStates) TraceBatchQuery(context.Context, *pgx.Conn, pgx.TraceBatchQueryData) {}
func (*countedStates) TraceBatchEnd(context.Context, *pgx.Conn, pgx.TraceBatchEndData)     {}
func (*countedStates) TraceQueryStart(ctx context.Context, _ *pgx.Conn, _ pgx.TraceQueryStartData) context.Context {
	return ctx
}
func (*countedStates) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

// take returns the counts recorded since the last take.
func (c *countedStates) take() [][]string {
	c.mu.Lock()
	defer c.mu.Unlock()
	counts := c.counts
	c.counts = nil
	return counts
}

// The page that asks before a bulk action counts only the states that the
// action changes, of those that the filter selects: the others can hold many
// more tasks, such as every completed task of a kind before a retry, which
// the count would read for nothing. A filter with none of those states counts
// nothing.
func TestBulkPagesCountOnlyWhatTheActionChanges(t *testing.T) {
	t.Parallel()
	counts := &countedStates{}
	client, _, _ := setupTraced(t, counts)
	h := handler(t, client, nil)
	for _, tc := range []struct {
		target string
		want   []string // the states of the one count, sorted; nil for no count
	}{
		{"/tasks/bulk/retry?kind=greet", []string{"canceled", "dead"}},
		{"/tasks/bulk/cancel?queue=default", []string{"available", "pending", "retryable", "running", "scheduled"}},
		{"/tasks/bulk/delete?state=running&state=completed&state=dead", []string{"completed", "dead"}},
		{"/tasks/bulk/retry?state=running", nil},
	} {
		code, body, _ := get(t, h, tc.target)
		got := counts.take()
		if code != http.StatusOK || len(got) != min(len(tc.want), 1) || len(got) == 1 && !slices.Equal(got[0], tc.want) {
			t.Errorf("%s (%d): counted %q, want %q", tc.target, code, got, tc.want)
		}
		if tc.want == nil && !strings.Contains(body, "No task matches.") {
			t.Errorf("%s: the page does not say that no task matches", tc.target)
		}
	}
}

// A bulk action on a list with a range counts and changes exactly the tasks
// of that range, and leads back to the same list: here, the retry of what
// died in an incident leaves the tasks that died before it. Its page names
// the range, in UTC and by its instants for the script, and refuses one that
// is not a range, as its form does.
func TestBulkActionActsOnTheRangeOfTheList(t *testing.T) {
	t.Parallel()
	client, pool, schema := setupDB(t)
	ctx := t.Context()
	var ids []int64
	for range 4 {
		res, err := client.Enqueue(ctx, greet{Name: "x"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, res.ID)
	}

	// Tasks 1 and 2 died in the incident, from 14:00 to 14:40 UTC, task 0
	// before it, and task 3 waits.
	if _, err := pool.Exec(ctx, `UPDATE `+schema+`.tasks SET state = 'dead', finalized_at = v.at
	    FROM (VALUES ($1::bigint, '2026-03-14T13:00Z'::timestamptz), ($2, '2026-03-14T14:05Z'), ($3, '2026-03-14T14:39Z')) AS v(id, at)
	    WHERE tasks.id = v.id`, ids[0], ids[1], ids[2]); err != nil {
		t.Fatal(err)
	}

	logs := &actionLog{}
	h := handler(t, client, &ui.Config{Logger: slog.New(logs)})
	incident := "since=2026-03-14T14%3A00%3A00Z&before=2026-03-14T14%3A40%3A00Z"
	code, body, _ := get(t, h, "/tasks/bulk/retry?state=dead&"+incident)
	if code != http.StatusOK || !strings.Contains(body, "Retry 2 tasks</button>") ||
		!strings.Contains(body, `<dt>Finished</dt><dd data-range-since="2026-03-14T14:00:00Z" data-range-before="2026-03-14T14:40:00Z">14 Mar 2026 14:00 UTC to 14 Mar 2026 14:40 UTC</dd>`) ||
		!strings.Contains(body, `action="/tasks/bulk/retry?before=2026-03-14T14%3A40%3A00Z&amp;since=2026-03-14T14%3A00%3A00Z&amp;state=dead"`) ||
		!strings.Contains(body, `href="/tasks?before=2026-03-14T14%3A40%3A00Z&amp;since=2026-03-14T14%3A00%3A00Z&amp;state=dead"`) {
		t.Fatalf("retry page of a range: %d\n%s", code, body)
	}

	rec := post(t, h, "/tasks/bulk/retry?state=dead&"+incident, "same-origin")
	want := "/tasks?before=2026-03-14T14%3A40%3A00Z&count=2&done=retry-all&since=2026-03-14T14%3A00%3A00Z&state=dead"
	if rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != want {
		t.Fatalf("retry of a range: %d to %q, want %q", rec.Code, rec.Header().Get("Location"), want)
	}
	for i, state := range []taskmill.State{taskmill.StateDead, taskmill.StateAvailable, taskmill.StateAvailable, taskmill.StateAvailable} {
		if info, err := client.Get(ctx, ids[i]); err != nil || info.State != state {
			t.Fatalf("task %d after the retry: %v, %v; want %s", i, info, err, state)
		}
	}

	// A range of creation times, on a list of any other states.
	code, body, _ = get(t, h, "/tasks/bulk/cancel?queue=default&before=2000-01-01T00:00Z")
	if code != http.StatusOK || !strings.Contains(body, "No task matches.") || !strings.Contains(body, `<dt>Created</dt><dd data-range-since="" data-range-before="2000-01-01T00:00:00Z">Before 1 Jan 2000 00:00 UTC</dd>`) {
		t.Fatalf("cancel page of a range that holds no task: %d\n%s", code, body)
	}

	for _, target := range []string{"/tasks/bulk/retry?state=dead&since=yesterday", "/tasks/bulk/retry?state=dead&since=2026-03-14T15:00Z&before=2026-03-14T14:00Z"} {
		if code, _, _ := get(t, h, target); code != http.StatusBadRequest {
			t.Errorf("GET %s: %d, want 400", target, code)
		}
		if rec := post(t, h, target, "same-origin"); rec.Code != http.StatusBadRequest {
			t.Errorf("POST %s: %d, want 400", target, rec.Code)
		}
	}

	if want := []string{"retry tasks before=2026-03-14T14%3A40%3A00Z&since=2026-03-14T14%3A00%3A00Z&state=dead"}; !slices.Equal(logs.actions, want) {
		t.Fatalf("logged actions %v, want %v", logs.actions, want)
	}
}

// A bulk action that left tasks that other work held says so, and leads back
// to its page to try again.
func TestBulkActionTellsWhatItLeft(t *testing.T) {
	t.Parallel()
	client, pool, schema := setupDB(t)
	var ids []int64
	for range 3 {
		res, err := client.Enqueue(t.Context(), greet{Name: "x"}, nil)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, res.ID)
	}

	tx, err := pool.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(t.Context(), `SELECT FROM `+schema+`.tasks WHERE id = $1 FOR UPDATE`, ids[1]); err != nil {
		t.Fatal(err)
	}

	h := handler(t, client, nil)
	rec := post(t, h, "/tasks/bulk/cancel?queue=default", "same-origin")
	if loc := rec.Header().Get("Location"); loc != "/tasks/bulk/cancel?count=2&done=cancel-skipped&queue=default&skipped=1" {
		t.Fatalf("bulk cancel with a held task: %d to %q", rec.Code, loc)
	}

	_, body, _ := get(t, h, rec.Header().Get("Location"))
	if !strings.Contains(body, "2 tasks canceled; other work held 1 task. Try again for those.") || !strings.Contains(body, "Cancel 1 task</button>") {
		t.Fatalf("the page after a cancel that left a task:\n%s", body)
	}
}

// A retry that another task's dedupe key refuses says which task holds the
// key, on the page of a refused action. A bulk retry says how many tasks it
// left for that reason, and leads to the task list: trying again does not
// help them.
func TestRetryRefusedByADedupeKey(t *testing.T) {
	t.Parallel()
	client := setup(t)
	ctx := t.Context()
	opts := &taskmill.EnqueueOptions{DedupeKey: "order-42"}
	first, err := client.Enqueue(ctx, greet{Name: "x"}, opts)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.Cancel(ctx, first.ID); err != nil {
		t.Fatal(err)
	}

	second, err := client.Enqueue(ctx, greet{Name: "x"}, opts)
	if err != nil || second.Duplicate {
		t.Fatalf("enqueue after the cancel: %+v, %v", second, err)
	}

	h := handler(t, client, nil)
	id, holder := strconv.FormatInt(first.ID, 10), strconv.FormatInt(second.ID, 10)

	rec := post(t, h, "/tasks/"+id+"/retry", "same-origin")
	if body := rec.Body.String(); rec.Code != http.StatusConflict ||
		!strings.Contains(body, "Cannot retry task "+id+": task "+holder+" holds its dedupe key.") ||
		!strings.Contains(body, `href="/tasks/`+id+`"`) {
		t.Fatalf("refused retry: %d\n%s", rec.Code, body)
	}

	if info, _ := client.Get(ctx, first.ID); info.State != taskmill.StateCanceled {
		t.Fatalf("task is %s after the refused retry", info.State)
	}

	rec = post(t, h, "/tasks/bulk/retry?state=canceled", "same-origin")
	if loc := rec.Header().Get("Location"); loc != "/tasks?conflicts=1&count=0&done=retry-conflicts&state=canceled" {
		t.Fatalf("bulk retry of a task whose key is taken: %d to %q", rec.Code, loc)
	}

	_, body, _ := get(t, h, rec.Header().Get("Location"))
	if !strings.Contains(body, "0 tasks retried; 1 task not, because another task holds the same dedupe key.") {
		t.Fatalf("the page after a retry that left a task:\n%s", body)
	}
}
