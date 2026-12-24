package browsertest

import (
	"testing"

	"github.com/chromedp/chromedp"

	"github.com/code19m/taskmill/ui"
)

// adminPage is a page of an application around the dashboard, which every
// site serves at /admin. It learns that the session ended as
// docs/reference/dashboard-pages.md shows.
const adminPage = `<!doctype html>
<title>Admin</title>
<iframe src="/tasks?theme=dark"></iframe>
<script>
const frame = document.querySelector("iframe");
frame.addEventListener("load", () => {
  const live = frame.contentDocument.querySelector("[data-live-toggle]");
  if (!live) return;
  new MutationObserver(() => {
    if (live.dataset.state === "signed-out") document.title = "Sign in again";
  }).observe(live, { attributeFilter: ["data-state"] });
});
</script>`

// The page around an embedded dashboard has the logo and the theme switch,
// and the dashboard neither. The page chooses the theme in the address of
// the frame, and changes it while the frame is open. It learns that the
// session ended, also while the live updates are paused: right away, if the
// device comes back online. Once it signed in again, the frame loads anew,
// as it was.
func TestPageAroundTheDashboard(t *testing.T) {
	s := newSiteWith(t, &ui.Config{Embedded: true, FrameAncestors: []string{"'self'"}})
	p := s.open(t, "/admin")
	const (
		window   = `document.querySelector("iframe").contentWindow`
		document = window + `.document`
		state    = document + `.querySelector("[data-live-toggle]")?.dataset.state`
		theme    = document + `.documentElement.dataset.theme`
	)
	p.waitFor(state+` === "live"`, "the dashboard starting in its frame")
	if !eval[bool](p, theme+` === "dark" && !`+document+`.querySelector(".logo, [data-theme-option]")`) {
		t.Error("the frame is not dark, as its address says, or the dashboard has its logo or its theme switch")
	}
	p.run(window + `.TaskmillTheme.set("light")`)
	if got := eval[string](p, theme); got != "light" {
		t.Errorf("after the page chose the light theme, the frame is %s", got)
	}

	p.run(document + `.querySelector("[data-live-toggle]").click()`)
	p.waitFor(state+` === "paused"`, "the live updates pausing")
	s.signedOut.Store(true)
	p.run(window + `.dispatchEvent(new Event("online"))`)
	p.waitFor(`document.title === "Sign in again"`, "the page learning that the session ended")

	s.signedOut.Store(false)
	p.run(window + `.location.reload()`)
	p.waitFor(state+` === "paused" && `+theme+` === "light"`, "the dashboard as it was")
}

// On a phone, the header of an embedded dashboard is one row: the menu, and
// the Live button beside it, also when the button says that the session
// ended. The menu scrolls in its place then, and the page not at all.
func TestEmbeddedHeaderIsOneRowOnAPhone(t *testing.T) {
	s := newSiteWith(t, &ui.Config{Embedded: true})
	p := s.open(t, "/tasks/999999")
	p.do(chromedp.EmulateViewport(375, 667))
	p.waitFor(started, "the script starting")
	check := func(when string) {
		t.Helper()
		if !eval[bool](p, `(() => {
			const [menu, tools] = [".nav", ".appbar-tools"].map((part) => document.querySelector(part).getBoundingClientRect());
			return menu.right <= tools.left && menu.top < tools.bottom && tools.top < menu.bottom && tools.right <= innerWidth
				&& document.documentElement.scrollWidth === innerWidth;
		})()`) {
			t.Errorf("%s, the menu and the Live button are not side by side, or the page scrolls sideways", when)
		}
	}
	check("with a dot for Live")

	s.signedOut.Store(true)
	p.later()
	p.waitFor(`document.querySelector("[data-live-toggle]").dataset.state === "signed-out"`, "the page saying that the session ended")
	check("with the words Signed out")
}
