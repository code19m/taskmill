package ui_test

import (
	"context"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/code19m/taskmill"
	"github.com/code19m/taskmill/ui"
)

func requireAdmin(next http.Handler) http.Handler { return next } // your authentication

func onCall(context.Context) bool { return false } // who the request is from, by your authentication

func writeAudit(context.Context, ui.Action) error { return nil } // your audit log

// This example mounts the dashboard under /taskmill, behind the
// application's own authentication.
func ExampleNew() {
	var client *taskmill.Client // from taskmill.NewClient
	dashboard, err := ui.New(client, &ui.Config{Prefix: "/taskmill"})
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("/taskmill/", requireAdmin(dashboard))
	server := &http.Server{Addr: "localhost:8080", Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(server.ListenAndServe())
}

// This example serves the dashboard on its own, with a password, and lets the
// company's admin panel show it in a frame.
func ExampleNew_dashboard() {
	var client *taskmill.Client // from taskmill.NewClient
	handler, err := ui.New(client, &ui.Config{
		BasicAuth:      &ui.BasicAuth{Username: "ops", Password: "a long random password"},
		FrameAncestors: []string{"https://admin.example.com"},
	})
	if err != nil {
		log.Fatal(err)
	}

	server := &http.Server{Addr: ":8443", Handler: handler, ReadHeaderTimeout: 10 * time.Second}
	log.Fatal(server.ListenAndServeTLS("cert.pem", "key.pem"))
}

// This example lets only the engineer on call delete tasks, and writes every
// other action to an audit log first. An action that the log does not take
// does not run.
func ExampleRefuse() {
	var client *taskmill.Client // from taskmill.NewClient
	dashboard, err := ui.New(client, &ui.Config{
		Prefix: "/taskmill",
		BeforeAction: func(ctx context.Context, a ui.Action) error {
			if strings.HasPrefix(a.Name, "delete") && !onCall(ctx) {
				return ui.Refuse("Only the engineer on call can delete tasks.")
			}
			return writeAudit(ctx, a)
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	http.Handle("/taskmill/", requireAdmin(dashboard))
}
