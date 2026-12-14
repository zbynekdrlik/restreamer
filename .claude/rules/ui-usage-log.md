---
paths:
  - "leptos-ui/src/**"
  - "e2e/ui-usage.spec.ts"
  - "crates/rs-api/src/ui_usage*.rs"
  - "crates/rs-core/src/ui_usage*.rs"
  - "crates/rs-core/src/db/ui_usage*.rs"
---

# Dashboard usage log (#457): every control is recorded, so every control is named

`leptos-ui/src/usage.rs` records every click / change / submit generically and
`GET /api/v1/ui-usage/summary?days=N` answers per page + control + kind: count,
distinct days, first / last use, `live` (a delivering event when the batch arrived).

## Adding or changing a control

- **Every `<button>/<input>/<select>/<textarea>/<a>/<A>/<form>` needs its own
  `data-testid`** (`<A attr:data-testid="...">` for the router link). It is the
  control's name in the summary, so keep it stable and descriptive; a rename splits
  the history.
- **A non-native element with `on:click/on:change/on:input/on:submit`** (a clickable
  strip, a modal backdrop, a pickable row) needs `data-testid` AND
  `data-usage="control"`; `usage.rs` counts events only on native controls and on
  marked ones.
- **A modal body whose handler only stops propagation** carries `data-usage="stop"`,
  so a click inside the modal is not counted for the backdrop around it.
- The guard is `crates/rs-api/src/ui_usage_control_ids_tests.rs` (a workspace test
  that scans `leptos-ui/src` and lists `file:line` of every gap) plus the DOM walk
  in `e2e/ui-usage.spec.ts`. Fix the element, never the scanner's rule.

## Gotchas

- **Playwright `selectOption` fires `change` without a `click`**, and its events are
  not `isTrusted`. Expected event lists in the spec reflect that.
- **web-sys 0.3.x has no `Navigator::webdriver()` binding**: it is read with
  `js_sys::Reflect::get(&navigator, "webdriver")`.
- **A page view is owed until a person used the page** (any click, change, submit or
  key press) and the page can be seen: the operator window and the stream-pp kiosk
  load visible and focused at every Restreamer start, CI restarts included.
- **Every Playwright run is excluded** (`navigator.webdriver`); a positive spec
  overrides it with `asAPerson`. The opt-out for other tools is the
  `restreamer_no_usage` localStorage key.
- leptos-ui unit tests run in CI's frontend job (`cargo test --lib` in
  `leptos-ui/`); before #457 nothing ran them.
