# How the dashboard is built

The dashboard is the package `ui`: pages that the server renders, and a
script that shows them in place and keeps them live. This page says what
the pages and the script may use, and why.

## The pages

- **Server-rendered** with `html/template`, `embed`, and `net/http`. The
  charts and the dial are SVG, drawn on the server.
- **The server renders every page, and the script only shows it in place.**
  For a link, the back button, or an action, the script fetches the page
  that the server would send to a browser, and swaps its content in. So
  there is one renderer and no second API, and whatever the script cannot
  show, such as a login page, the browser loads as a full page. We rejected
  a client-side framework: it needs a JSON API, a second set of templates,
  and a build step, for a dashboard of five pages.
- **Two ways to run it:** mounted on an application's own router, behind
  the application's own authentication, or on its own with basic
  authentication, through the `taskmill-ui` command.
- **Made for a busy database.** It reads through the operations API and the
  maintainer's statistics. Its queries over tasks, groups, and activity stop
  after 5 seconds, and its other reads are of small tables or single rows. A
  list of a queue and no FIFO group reads only that queue's tasks, by
  [creation or finish time](schema-creation-order.md#the-dashboards-lists-of-a-queue).

## The script

- **Scripts of our own,** under a strict content security policy:
  `theme.js`, which applies the chosen theme before the page paints, and
  the dashboard's script, the native ES modules that `app.js` imports. They
  keep pages live, apply filters as they change, confirm actions in
  dialogs, show a chart's values under the pointer and a tooltip without a
  wait, and show times in the reader's time zone. Every page also works
  without them. Nothing needs a JavaScript build step or third-party code.
- **The script is native ES modules: about a dozen files of up to about
  300 lines.** We rejected one file: about 1,850 lines in one scope, with
  about 30 shared variables, were hard to change safely. A module adds no
  listener as it loads. `app.js` starts every module, so one file shows the
  order in which the listeners of an event run. It adds the listener that
  follows links last, so that a listener before it can take a click by
  preventing its default. Two pairs import each other, as their code calls
  both ways: `navigation.js` with `live.js`, and with `menus.js`. That is
  safe, as each calls the other only once every module has loaded.
- **The modules load from a folder named after their version,**
  `/static/{version}/`, where the version is a hash of every static file.
  So an import such as `./morph.js` stays in its version without
  rewriting, and the browser may cache each file for a year. The page
  preloads every module, so the browser fetches them at the same time, not
  each after the module that imports it. A page from another version gets
  the current files, which the browser must check again, and loads anew at
  its first live update; a rare rollout across three versions may mix the
  modules of two newer ones until then, which beats a 404 without script.
  We rejected an import map: it needs an inline script, which the content
  security policy refuses.
- **A page whose script does not start works as a page without script.**
  `theme.js` shows the controls that need the script before the page
  paints. Once the page has loaded, it hides them again if the script did
  not start. That happens when a module does not load, as when a server of
  0.15 answers 404 for it during a rolling deploy, or when the modules of
  two versions do not fit together. The next page that the browser loads,
  such as the page of a link, tries again. In a frame that is sandboxed
  without `allow-same-origin`, the script never starts: the page has no
  origin there, so the browser fetches the modules with CORS, which the
  dashboard does not allow. We rejected loading the page again by itself:
  a page that answers a form, such as that of a failed action, would send
  the action again.
- **The modules cost a little more to load, once for each version:** about
  7 KB more to download, after gzip, as each file is compressed alone, and
  12 scripts to fetch in place of one. Over HTTP/1.1, with six connections
  to a host, they add one or two round trips before the script starts. The
  page paints without waiting for them. A browser with script turned off
  fetches none of them, not even the preloads.

## Live updates

- **A live update gets 304 Not Modified while only the time moved on.**
  The script counts the relative times of the page on screen, such as "4s
  ago", from the page's time of rendering. So the page's ETag leaves out
  that time and those words, and keeps the instants that they count from.
  A tooltip, which the script does not count, says a time to the minute.
  We rejected a second rendering at a fixed time, for the ETag: it costs
  a rendering at every update, and words that depend on the time but that
  the script does not count would stay on screen unchanged.
- **A page that does not update itself asks once a minute whether the
  session has ended.** Such a page asks before an action, or its reader
  paused the updates or is busy with it. Without the question, it would
  look fine until the next click fails, and an application around it could
  not sign in again before that click. The request goes to the page's own
  address: what refuses the page to an ended session refuses the question
  too. A header says what it asks, and the dashboard answers 204 No Content
  without a read of the database. We rejected a route of its own, which a
  proxy or a login may treat in another way than the pages, and a fetch of
  the whole page, which reads the database for nothing.
- **The header `X-Taskmill-Live` says what a page asks for by itself:**
  `update` for a live update, and `session` for that question. A page that
  the reader asks for has `1`, though the script fetches it too. So a login
  that ends idle sessions can count what the reader does, and nothing else.

## Times and ranges

- **A time is an instant, and each side words it in the zone it knows.**
  The server knows no reader's time zone, so it words a time in UTC, and
  puts the instant beside the words. The script words it again in the zone
  of the device, with the same words, before the page shows. A range of
  time is in the address as two instants: a preset is a link to a fixed
  instant, which the server computes when it renders the page, so presets
  need no script and no zone. We rejected a time zone in a cookie or in
  the address: a link would then show other tasks to another reader.
- **A list has one range, of the time that orders it:** of finish times on
  a list in finish order, and of creation times on every other list. So
  the address of a range stays valid when the reader changes the states. We
  rejected two ranges in the address: the reader would set a time that the
  list does not show in order, and a list has indexes for one of them.
- **A custom range is picked in a calendar of the dashboard's own,** which
  the script draws, with a date and a time to type for each bound. The
  browser's `datetime-local` fields look different in every browser, none
  of them picks a range, and none shows which days a range holds. The
  calendar is one month of buttons and about 3 KB of script, with no
  dependency. Without the script, the browser's fields stand in, in UTC.
- **To is the last minute of a range, and the address holds the minute
  after it,** as `before`. A reader who picks 18 to 19 November sees
  00:00 and 23:59 in the fields and gets all of the 19th. We rejected
  showing the next midnight, "20 November 00:00": it is exact, but it names
  a day that the reader did not pick. `since` and `before` stay as they
  are, so ranges that follow each other share a bound, with no gap.
- **A schedule's timetable in words comes from the scheduler's own parser,**
  `internal/cron`, and from the values that each field matches, never from
  the expression's text. So the words cannot read an expression in another
  way than the scheduler does. The page shows no words where they would not
  be exact and short. We rejected words for every expression: "every 7
  minutes" for `*/7` is wrong at each full hour, and a wrong sentence is
  worse than none.

## In the page of another application

- **The application says that the dashboard is embedded,** with
  `Config.Embedded`, and the server leaves the logo and the theme switch
  out of the page. We rejected a script that looks for a frame around the
  page: not every page that frames the dashboard has a logo and a theme
  switch of its own.
- **The address chooses the theme once.** The browser stores the choice,
  and `theme.js` takes it out of the address. So a page that loads anew, as
  after a deploy, keeps the theme that came later. Where the browser blocks
  storage, the theme stays in the address, the one place that has it.
- **The state of the Live button says that the session ended,** to the
  reader and to the page around the dashboard, which reads its `data-state`.
  We rejected a message to the window around it: a second way to say one
  thing, with a format to keep for good.

## See also

- [The dashboard](../guides/dashboard.md): the user's view, and how to run it
- [The API's shape](api-shape.md): why `ui.New` returns a handler, and what the hook before an action gets
- [CONTRIBUTING.md](../../CONTRIBUTING.md#work-on-the-dashboard): how to run and test a change to the dashboard

**Next:** [The API's shape](api-shape.md)
