"""prod/<event> — things customers do in Better Stack's production apps, read-only.

Each event type is a named query in prod_events/<event>.rb: Ruby run through the read-only
production Rails console (the rails-prod-console-read-only skill's `prod-console`), whose last
expression is the recent rows of that event, newest or not, as an array of hashes:

  key      unique per row, required (e.g. a server id)
  summary  one line, required
  at       when it happened (ISO 8601), optional
  body, url, org and anything else  optional; extra keys land in the event's data

A row whose key wasn't in the previous poll is a new event (kind = the event's name). The query
should return a window of recent rows (e.g. the last day), wide enough to cover a few polls; the
daemon remembers the keys it has seen, so a row that stays in the window fires once.

Its header names the app (`# app: betterstack|telemetry|uptime`) and the help line
(`# help: ...`). All subscribed events of one app are read in one console call (one Rails boot,
~10 s), so the source polls every few minutes, not every minute. The console refuses anything
that writes, and its rules apply to the whole file, comments included (no backticks, no names of
non-database services).

Adding an event = adding a query file here; check it with
`prod-console --json - < agent_events/sources/prod_events/<event>.rb` first.
"""
from __future__ import annotations

import json
import os
import re
import subprocess
import time

from .base import EventList, PollResult, Source, SourceError, TopicError

QUERY_DIR = os.path.join(os.path.dirname(__file__), "prod_events")
NAME_RE = re.compile(r"^[a-z0-9][a-z0-9-]*$")
CONSOLE_ENV = "AGENT_EVENTS_PROD_CONSOLE"
DEFAULT_CONSOLE = "~/.claude/skills/rails-prod-console-read-only/prod-console"
TIMEOUT = 150  # a console call boots Rails (~10 s); its queries have 50 s each
# Keys remembered per event, so a row that stays in its window never fires twice.
MAX_SEEN = 5000


def console() -> str:
    path = os.path.expanduser(os.environ.get(CONSOLE_ENV) or DEFAULT_CONSOLE)
    if not os.access(path, os.X_OK):
        raise SourceError(f"no read-only prod console at {path}: install the rails-prod-console-read-only "
                          f"skill, or set {CONSOLE_ENV} in ~/.agent-events/env")
    return path


def query_path(name: str) -> str:
    return os.path.join(QUERY_DIR, f"{name}.rb")


def available() -> list[str]:
    try:
        return sorted(f[:-3] for f in os.listdir(QUERY_DIR) if f.endswith(".rb"))
    except OSError:
        return []


def header(name: str) -> dict:
    """The `# key: value` lines at the top of a query file."""
    out = {}
    with open(query_path(name)) as f:
        for line in f:
            m = re.match(r"^#\s*(\w+):\s*(.*)$", line)
            if not m:
                break
            out[m.group(1)] = m.group(2).strip()
    return out


def script(names: list[str]) -> str:
    """One Ruby program reading every named event: {name => rows | {"error" => message}}."""
    parts = ["__events = {}"]
    for name in names:
        with open(query_path(name)) as f:
            code = f.read()
        parts.append(f"__events[{json.dumps(name)}] = begin\n  (lambda do\n{code}\n  end).call\n"
                     f"rescue StandardError => e\n  {{ 'error' => \"#{{e.class}}: #{{e.message}}\" }}\nend")
    parts.append("__events")
    return "\n".join(parts) + "\n"


def run(app: str, names: list[str]) -> dict:
    try:
        proc = subprocess.run([console(), "--app", app, "--json", "-"], input=script(names),
                              capture_output=True, text=True, timeout=TIMEOUT)
    except subprocess.TimeoutExpired:
        raise SourceError(f"prod console ({app}) gave no answer in {TIMEOUT} s") from None
    if proc.returncode != 0:
        err = " ".join(line for line in proc.stderr.strip().splitlines() if "warning" not in line.lower())
        what = {3: "its SSH cert needs Simon to renew it", 4: "it refused the query as a write",
                5: "Tailscale, the host or the console didn't answer"}.get(proc.returncode, f"exit {proc.returncode}")
        raise SourceError(f"prod console ({app}) failed, {what}: {err[-400:]}")
    try:
        data = json.loads(proc.stdout)
    except ValueError:
        raise SourceError(f"prod console ({app}) printed no JSON: {proc.stdout[-300:]!r}") from None
    if not isinstance(data, dict):
        raise SourceError(f"prod console ({app}) answered {type(data).__name__}, expected an object")
    return data


def rows_of(name: str, value) -> list:
    if isinstance(value, dict) and "error" in value:
        raise SourceError(f"prod/{name} query failed: {value['error']}")
    if not isinstance(value, list) or not all(isinstance(r, dict) and r.get("key") and r.get("summary") for r in value):
        raise SourceError(f"prod/{name} query must return an array of hashes with key and summary")
    return value


def snapshot(name: str, rows: list, old: dict | None) -> dict:
    seen = list((old or {}).get("seen") or [])
    known = set(seen)
    for r in sorted(rows, key=lambda r: str(r.get("at") or "")):
        if str(r["key"]) not in known:
            seen.append(str(r["key"]))
            known.add(str(r["key"]))
    return {"name": name, "seen": seen[-MAX_SEEN:], "rows": len(rows), "checked": time.time()}


def diff(name: str, old: dict, rows: list) -> EventList:
    ev = EventList(f"prod/{name}")
    known = set(old.get("seen") or [])
    for r in sorted(rows, key=lambda r: str(r.get("at") or "")):
        key = str(r["key"])
        if key in known:
            continue
        data = {k: v for k, v in r.items() if k not in ("key", "summary", "body", "url", "at")}
        ev.add(name, str(r["summary"]), body=str(r.get("body") or ""), url=str(r.get("url") or ""),
               dedupe=f"{name}:{key}", at=r.get("at"), key=key, **data)
    return ev


class Prod(Source):
    type = "prod"
    interval = 180.0
    # One console call reads every subscribed event of an app (one Rails boot on a prod web host).
    batch = 50
    min_spacing = 60.0
    help = ("Things customers do in production, read-only through the prod console: one named query "
            "per event in agent_events/sources/prod_events/ (e.g. prod/cloud-servers)")

    @property
    def examples(self):
        return [f"prod/{n}" for n in available()] or ["prod/<event>"]

    def normalize(self, parts):
        if len(parts) != 1 or not NAME_RE.match(parts[0].lower()):
            raise TopicError(f"expected prod/<event>; events: {', '.join(available()) or 'none'}")
        name = parts[0].lower()
        if not os.path.exists(query_path(name)):
            raise TopicError(f"no prod event {name!r}; events: {', '.join(available()) or 'none'} "
                             f"(add a query in {QUERY_DIR})")
        return [name]

    def poll(self, key, state):
        result = self.poll_batch([key], [state])[0]
        if isinstance(result, Exception):
            raise result
        return result

    def poll_batch(self, keys, states):
        names = [k[0] for k in keys]
        by_app: dict[str, list[str]] = {}
        for name in names:
            by_app.setdefault(header(name).get("app", "betterstack"), []).append(name)
        results: dict[str, object] = {}
        for app, group in by_app.items():
            try:
                data = run(app, group)
            except Exception as e:
                for name in group:
                    results[name] = e
                continue
            for name in group:
                results[name] = data.get(name)
        out = []
        for name, state in zip(names, states):
            value = results.get(name)
            if isinstance(value, Exception):
                out.append(value)
                continue
            try:
                rows = rows_of(name, value)
            except SourceError as e:
                out.append(e)
                continue
            events = diff(name, state, rows) if state else []
            new = snapshot(name, rows, state)
            out.append(PollResult(new, events, f"{len(rows)} recent: {header(name).get('help', '')}"))
        return out
