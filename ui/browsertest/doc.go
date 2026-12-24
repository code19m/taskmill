// Package browsertest runs the dashboard's script, the modules in
// ui/static, in Chrome, on the pages that the dashboard serves from a test
// database: how the modules load, how a live update changes a page, how a
// page learns that the session ended, the navigation and the back and
// forward buttons, a filter's menu, the dialog that confirms an action, the
// tooltip, the words that the script shares with the server, and the
// dashboard inside another app's page. Its tests are all it holds.
//
// It is a module of its own, so that the core's dependencies do not change
// (docs/design/dependencies.md). Run the tests with `make test-browser`,
// which finds Chrome.
package browsertest
