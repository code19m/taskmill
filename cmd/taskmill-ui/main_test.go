package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/code19m/taskmill"
	"github.com/code19m/taskmill/internal/testdb"
)

func env(vars map[string]string) func(string) string {
	return func(k string) string { return vars[k] }
}

func TestLoadConfig(t *testing.T) {
	t.Parallel()
	if _, err := loadConfig(env(nil)); err == nil {
		t.Fatal("no database URL was accepted")
	}

	c, err := loadConfig(env(map[string]string{"TASKMILL_DATABASE_URL": "postgres://db"}))
	if err != nil || c.addr != "localhost:8080" || c.auth != nil || c.readOnly || c.embedded || c.prefix != "" || len(c.frameAncestors) != 0 {
		t.Fatalf("defaults: got %+v, %v", c, err)
	}

	c, err = loadConfig(env(map[string]string{
		"TASKMILL_DATABASE_URL": "postgres://db", "TASKMILL_UI_ADDR": ":9000",
		"TASKMILL_UI_PASSWORD": "s3cret", "TASKMILL_UI_READ_ONLY": "true",
		"TASKMILL_UI_PREFIX":          "/admin/jobs",
		"TASKMILL_UI_FRAME_ANCESTORS": "https://admin.example.com, 'self'  https://ops.example.com",
	}))
	if err != nil || c.addr != ":9000" || !c.readOnly || c.auth == nil || c.auth.Username != "admin" || c.prefix != "/admin/jobs" {
		t.Fatalf("got %+v, %v", c, err)
	}
	if want := []string{"https://admin.example.com", "'self'", "https://ops.example.com"}; !slices.Equal(c.frameAncestors, want) {
		t.Fatalf("frame ancestors: got %q, want %q", c.frameAncestors, want)
	}

	for _, name := range []string{"TASKMILL_UI_READ_ONLY", "TASKMILL_UI_EMBEDDED"} {
		if _, err := loadConfig(env(map[string]string{"TASKMILL_DATABASE_URL": "postgres://db", name: "maybe"})); err == nil || !strings.Contains(err.Error(), name) {
			t.Errorf("%s=maybe: got %v, want an error that names the variable", name, err)
		}
	}
}

func TestHandlerServesItsSettings(t *testing.T) {
	t.Parallel()
	pool := testdb.Pool(t)
	schema := testdb.Schema(t, pool)
	if err := taskmill.Migrate(t.Context(), pool, &taskmill.MigrateConfig{Schema: schema}); err != nil {
		t.Fatal(err)
	}
	client, err := taskmill.NewClient(t.Context(), pool, &taskmill.ClientConfig{Schema: schema})
	if err != nil {
		t.Fatal(err)
	}

	cfg, err := loadConfig(env(map[string]string{
		"TASKMILL_DATABASE_URL":       "postgres://db",
		"TASKMILL_UI_PREFIX":          "/admin/jobs",
		"TASKMILL_UI_FRAME_ANCESTORS": "https://admin.example.com",
		"TASKMILL_UI_EMBEDDED":        "true",
	}))
	if err != nil {
		t.Fatal(err)
	}
	h, err := handler(pool, client, cfg, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatal(err)
	}

	// A proxy forwards the path unchanged; the page's links keep the prefix.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/admin/jobs/", nil))
	body, _ := io.ReadAll(rec.Body)
	if rec.Code != http.StatusOK || !strings.Contains(string(body), `href="/admin/jobs/tasks"`) {
		t.Fatalf("got %d; links under the prefix: %v", rec.Code, strings.Contains(string(body), `href="/admin/jobs/tasks"`))
	}
	if csp := rec.Header().Get("Content-Security-Policy"); !strings.Contains(csp, "frame-ancestors https://admin.example.com") {
		t.Fatalf("content security policy %q does not let the admin app frame the dashboard", csp)
	}
	if strings.Contains(string(body), `class="logo"`) {
		t.Error("the page of an embedded dashboard has the logo")
	}

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/tasks", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("a path outside the prefix: got %d, want 404", rec.Code)
	}

	// The dashboard refuses settings that would serve it wrongly, or that
	// nobody could log in with.
	for name, value := range map[string]string{
		"TASKMILL_UI_PREFIX":          "admin/jobs",
		"TASKMILL_UI_FRAME_ANCESTORS": "https://admin.example.com;script-src *",
		"TASKMILL_UI_USERNAME":        "ops:team",
	} {
		cfg, err := loadConfig(env(map[string]string{"TASKMILL_DATABASE_URL": "postgres://db", "TASKMILL_UI_PASSWORD": "s3cret", name: value}))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := handler(pool, client, cfg, slog.New(slog.DiscardHandler)); !errors.Is(err, taskmill.ErrInvalidArgument) {
			t.Errorf("%s=%q: got %v, want ErrInvalidArgument", name, value, err)
		}
	}
}

// start runs the command on a fresh schema, with a password, JSON logs, and
// vars over those settings. It returns the address the command listens on,
// its log, and a function that stops it and fails the test unless it stops
// well; the command also stops when the test ends.
func start(t *testing.T, vars map[string]string) (addr string, logs *jsonLog, stop func()) {
	t.Helper()
	pool := testdb.Pool(t)
	schema := testdb.Schema(t, pool)
	if err := taskmill.Migrate(t.Context(), pool, &taskmill.MigrateConfig{Schema: schema}); err != nil {
		t.Fatal(err)
	}

	settings := map[string]string{
		"TASKMILL_DATABASE_URL":  testdb.URL(t),
		"TASKMILL_SCHEMA":        schema,
		"TASKMILL_UI_ADDR":       "127.0.0.1:0",
		"TASKMILL_UI_PASSWORD":   "s3cret",
		"TASKMILL_UI_LOG_FORMAT": "json",
	}
	maps.Copy(settings, vars)

	logs = &jsonLog{}
	ctx, cancel := context.WithCancel(context.Background()) // t.Context ends before the cleanup
	stopped := make(chan error, 1)
	go func() { stopped <- run(ctx, env(settings), logs) }()

	stop = sync.OnceFunc(func() {
		cancel()
		select {
		case err := <-stopped:
			if err != nil {
				t.Errorf("run: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Error("run did not stop")
		}
	})
	t.Cleanup(stop)

	addr, _ = logs.wait(t, "taskmill-ui listening")["addr"].(string)
	return addr, logs, stop
}

func TestRunAnswersProbesAndLogsJSON(t *testing.T) {
	// /readyz then asks the database again at once, not a second later.
	shorten(t, &readyReuse, time.Second, 50*time.Millisecond)
	db := newProxy(t) // taskmill-ui reaches the database through it, and the test cuts it
	addr, logs, stop := start(t, map[string]string{"TASKMILL_DATABASE_URL": db.url, "TASKMILL_UI_PREFIX": "/admin/jobs"})
	base := "http://" + addr

	// The probes need no login, and are at the root whatever the prefix.
	waitStatus(t, base+"/admin/jobs/", http.StatusUnauthorized)
	waitStatus(t, base+"/livez", http.StatusOK)
	waitStatus(t, base+"/readyz", http.StatusOK)

	// Without the database, the pod is not ready, but it is alive: a restart
	// would not bring the database back.
	db.cut(true)
	if body := waitStatus(t, base+"/readyz", http.StatusServiceUnavailable); strings.Contains(body, db.addr) {
		t.Errorf("/readyz tells anyone where the database is: %q", body)
	}
	waitStatus(t, base+"/livez", http.StatusOK)
	if line := logs.wait(t, "taskmill-ui not ready"); line["level"] != "WARN" || line["error"] == nil {
		t.Errorf("got %v, want a warning with the error", line)
	}

	db.cut(false)
	waitStatus(t, base+"/readyz", http.StatusOK)
	logs.wait(t, "taskmill-ui ready again")

	stop()
	if bad := logs.notJSON(); len(bad) > 0 {
		t.Errorf("lines that are not JSON: %q", bad)
	}
}

// A client needs no login to announce a request body and never send it. The
// server must not wait for that body for good: a request has 10 seconds to
// arrive, and here a fifth of one.
func TestRunGivesUpOnARequestBodyThatNeverComes(t *testing.T) {
	shorten(t, &readTimeout, 10*time.Second, 200*time.Millisecond)
	addr, _, _ := start(t, nil)

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := io.WriteString(conn, "POST /tasks/1/delete HTTP/1.1\r\nHost: taskmill\r\nContent-Length: 1000\r\n\r\n"); err != nil {
		t.Fatal(err)
	}

	// The server answers once it gives up on the body, and closes the
	// connection. The test waits far longer than the server may.
	if err := conn.SetReadDeadline(time.Now().Add(15 * time.Second)); err != nil {
		t.Fatal(err)
	}
	answer, err := io.ReadAll(conn)
	if err != nil {
		t.Fatalf("the server kept the connection: %v", err)
	}
	if !bytes.HasPrefix(answer, []byte("HTTP/1.1 401 ")) {
		t.Fatalf("got %q, want the answer to a request without a login", answer)
	}
}

func TestRunLogsWhyItStoppedInItsFormat(t *testing.T) {
	t.Parallel()
	var out bytes.Buffer
	err := run(t.Context(), env(map[string]string{"TASKMILL_UI_LOG_FORMAT": "json"}), &out)
	var line map[string]any
	if err == nil || json.Unmarshal(out.Bytes(), &line) != nil || line["msg"] != "taskmill-ui stopped" || line["level"] != "ERROR" {
		t.Fatalf("no database URL: got %v, logged %q", err, out.String())
	}

	out.Reset()
	err = run(t.Context(), env(map[string]string{"TASKMILL_UI_LOG_FORMAT": "yaml"}), &out)
	if err == nil || !strings.HasPrefix(out.String(), "time=") || !strings.Contains(out.String(), "TASKMILL_UI_LOG_FORMAT") {
		t.Fatalf("an unknown format: got %v, logged %q", err, out.String())
	}
}

// pgx's error for a connection string that it cannot parse quotes the string,
// and masks only what it takes for the password. A URL that it parses the
// wrong way puts the rest of the password into a connection error, as the
// host, the database, or a parameter. No part of the password may reach the
// log. No case reaches a database: the command stops before it connects.
func TestRunKeepsTheDatabasePasswordOutOfTheLog(t *testing.T) {
	t.Parallel()
	for name, connString := range map[string]string{
		"an escaped space, not parsed":          `host=db.internal user=app password=Sup3r\ Secret dbname=shop sslmode=bogus`,
		"a space, not parsed":                   `host=db.internal user=app password=Sup3r Secret dbname=shop sslmode=bogus`,
		"an @, not parsed":                      `postgres://app:Sup3r@Secret@db.internal:5432/shop?sslmode=bogus`,
		"an @, parsed into the host":            `postgres://app:Sup3r@Secret@db.internal:5432/shop`,
		"a /, parsed into the database":         `postgres://app:/Sup3r.Secret@db.internal:5432/shop`,
		"an @ and a ?, parsed into a parameter": `postgres://app:Sup3r@Secret?x@db.internal:5432/shop?sslmode=disable`,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			var out bytes.Buffer
			err := run(t.Context(), env(map[string]string{"TASKMILL_DATABASE_URL": connString}), &out)
			if err == nil {
				t.Fatal("the command accepted the connection string")
			}

			logged := out.String()
			if strings.Contains(logged, "Sup3r") || strings.Contains(logged, "Secret") {
				t.Errorf("the log holds a part of the password: %s", logged)
			}
			if !strings.Contains(logged, "TASKMILL_DATABASE_URL") {
				t.Errorf("the log does not name the setting: %s", logged)
			}
		})
	}
}

// shorten sets one of the command's fixed times to d until the test and its
// server have ended. It first checks that the time is what
// docs/reference/taskmill-ui.md says, so that a short time in a test cannot
// hide a changed one. A test that shortens a time must not run in parallel:
// the parallel tests start only after it has put the time back.
func shorten(t *testing.T, fixed *time.Duration, documented, d time.Duration) {
	t.Helper()
	if *fixed != documented {
		t.Errorf("the time is %s, want %s, as docs/reference/taskmill-ui.md says", *fixed, documented)
	}

	t.Cleanup(func() { *fixed = documented })
	*fixed = d
}

// waitStatus gets url until it answers with the status want, and returns the
// body of that answer.
func waitStatus(t *testing.T, url string, want int) string {
	t.Helper()
	var got int
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatal(err)
		}

		if got = resp.StatusCode; got == want {
			return string(body)
		}
	}

	t.Fatalf("%s: got %d, want %d", url, got, want)
	return ""
}

// jsonLog keeps the lines logged to it, each of which must be a JSON object.
type jsonLog struct {
	mu    sync.Mutex
	lines []map[string]any
	bad   []string
}

func (l *jsonLog) Write(p []byte) (int, error) {
	var line map[string]any
	err := json.Unmarshal(p, &line)
	l.mu.Lock()
	defer l.mu.Unlock()
	if err != nil {
		l.bad = append(l.bad, string(p))
	} else {
		l.lines = append(l.lines, line)
	}
	return len(p), nil
}

// wait returns the first line with the message msg, once it is logged.
func (l *jsonLog) wait(t *testing.T, msg string) map[string]any {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
		if line := l.find(msg); line != nil {
			return line
		}
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	t.Fatalf("no line %q was logged; the lines: %v", msg, l.lines)
	return nil
}

func (l *jsonLog) find(msg string) map[string]any {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		if line["msg"] == msg {
			return line
		}
	}
	return nil
}

func (l *jsonLog) notJSON() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.bad
}

// proxy forwards connections to the test database, and can cut them all, as
// a database that goes away does.
type proxy struct {
	addr string // where it listens
	url  string // the test database's URL, through the proxy

	mu    sync.Mutex
	down  bool
	conns []net.Conn
}

func newProxy(t *testing.T) *proxy {
	t.Helper()
	u, err := url.Parse(testdb.URL(t))
	if err != nil || u.Host == "" {
		t.Fatalf("%s is not a URL with a host: %v", testdb.EnvURL, err)
	}
	target := u.Host

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	u.Host = ln.Addr().String()
	p := &proxy{addr: u.Host, url: u.String()}

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go p.forward(c, target)
		}
	}()

	t.Cleanup(func() {
		_ = ln.Close()
		p.cut(true)
	})
	return p
}

// cut closes every connection and refuses new ones, or accepts them again.
func (p *proxy) cut(down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.down = down
	if down {
		for _, c := range p.conns {
			_ = c.Close()
		}
		p.conns = nil
	}
}

func (p *proxy) forward(client net.Conn, target string) {
	server, err := (&net.Dialer{Timeout: 5 * time.Second}).DialContext(context.Background(), "tcp", target)
	p.mu.Lock()
	if err != nil || p.down {
		p.mu.Unlock()
		_ = client.Close()
		if server != nil {
			_ = server.Close()
		}
		return
	}
	p.conns = append(p.conns, client, server)
	p.mu.Unlock()

	go func() {
		_, _ = io.Copy(server, client)
		_ = server.Close()
	}()
	_, _ = io.Copy(client, server)
	_ = client.Close()
}
