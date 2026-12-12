"""A network that drops packets (2026-12-11): requests get no answer, they don't fail. Polls must give up
in time, the rest of the source must not queue behind them, and nothing may look like a hung poller.
That night the watchdog found "polling stopped" 68 times while hardly any poll was running."""
from __future__ import annotations

import http.server
import json
import os
import stat
import threading
import time
import unittest
import urllib.parse
import urllib.request
from unittest import mock

from helpers import DaemonTest

from agent_events import daemon
from agent_events.sources import base, github, slack
from agent_events.sources.base import SourceDown, SourceError


class Api(http.server.ThreadingHTTPServer):
    """A docs admin API on localhost whose network can be cut: `silent` answers nothing,
    `trickle` sends a byte at a time, so no single read ever times out."""
    daemon_threads = True

    def __init__(self):
        super().__init__(("127.0.0.1", 0), ApiHandler)
        self.mode = "up"
        self.published = None
        self.hits = []
        self.closing = threading.Event()
        threading.Thread(target=self.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()

    @property
    def url(self):
        return f"http://127.0.0.1:{self.server_port}"

    def close(self):
        self.closing.set()
        self.shutdown()
        self.server_close()

    def handle_error(self, request, client_address):
        pass


class ApiHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        api = self.server
        api.hits.append((api.mode, self.path))
        if api.mode == "silent":
            api.closing.wait(30)
            return
        ref = urllib.parse.unquote(self.path.rsplit("/", 1)[-1].split("=")[-1])
        version = {"version_id": f"v-{ref}", "article_canonical_id": f"article-{ref}", "published_at": api.published}
        body = json.dumps({"versions": [version], "unpublished_versions": []}).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if api.mode == "trickle":
            for b in body:
                if api.closing.wait(0.1):
                    return
                self.wfile.write(bytes([b]))
                self.wfile.flush()
            return
        self.wfile.write(body)


class OutageTests(DaemonTest):
    KEYS = [f"b{i:02d}" for i in range(40)]

    def setUp(self):
        super().setUp()
        self.api = Api()
        self.addCleanup(self.api.close)
        os.environ["DOCS_ADMIN_API_URL"] = self.api.url
        os.environ["DOCS_ADMIN_API_KEY"] = "test"
        os.environ["AGENT_EVENTS_POLL_DOCS"] = "0.5"
        os.environ["AGENT_EVENTS_ALERT_CMD"] = "cat > /dev/null"
        self.logged = []
        self.log_patch.stop()
        self.log_patch = mock.patch.object(daemon, "log", self.logged.append)
        self.log_patch.start()
        from agent_events.sources import SOURCES
        # A request's deadline 0.5 s (30 s in production), a hung poll 2 s (15 min), a pause 1 s (20 s).
        for target, name, value in ((base, "REQUEST_TIMEOUT", 0.5), (daemon, "POLL_STALL", 2.0),
                                    (daemon, "WATCHDOG_EVERY", 0.2), (daemon, "DOWN_PAUSE", 1.0),
                                    (SOURCES["docs"], "min_spacing", 0.001)):
            p = mock.patch.object(target, name, value, create=True)
            p.start()
            self.addCleanup(p.stop)
        real = urllib.request.urlopen  # so the same test runs on code with its own timeout=30
        p = mock.patch("urllib.request.urlopen", lambda req, timeout=None: real(req, timeout=min(timeout, 0.5)))
        p.start()
        self.addCleanup(p.stop)
        for k in self.KEYS:
            self.assertTrue(self.req(op="subscribe", agent="ag", topic=f"docs/{k}")["ok"])

    def stalls(self):
        return [m.split("\n")[0] for m in self.logged if m.startswith("watchdog: polling stopped")]

    def outage(self, mode, seconds):
        self.api.mode = mode
        started = len(self.api.hits)
        threading.Thread(target=self.daemon.watchdog, daemon=True).start()
        time.sleep(seconds)
        self.assertEqual(self.stalls(), [])  # nothing hung: every poll gave up in time
        return len(self.api.hits) - started

    def test_no_answer(self):
        sent = self.outage("silent", 6)
        # Polls fail within the deadline, and say why...
        errors = [t["error"] for t in self.daemon.store.targets().values() if t["error"]]
        self.assertTrue(errors and all("no answer" in e or "timed out" in e for e in errors), errors)
        # ...and the 40 don't each wait for their own: a few probe the network, at most 4 at a time.
        self.assertLess(sent, 24)
        self.assertGreater(sent, 4)  # it kept trying
        # Other sources poll on meanwhile.
        self.fake.things["a"] = {"version": 0, "events": []}
        self.req(op="subscribe", agent="ag", topic="fake/a")
        self.fake.change("a", ("", "during the outage"))
        self.assertTrue(self.wait_for(lambda: any(e["summary"] == "during the outage"
                                                  for e in self.daemon.store.pending("ag")), timeout=3))
        # The network is back: every key polls again and nothing that happened meanwhile is lost.
        self.api.published = "2026-12-11T20:00:00Z"
        self.api.mode = "up"
        self.assertTrue(self.wait_for(lambda: len({e["topic"].split("/")[1] for e in self.daemon.store.pending("ag")
                                                   if e["topic"].startswith("docs/")}) == len(self.KEYS), timeout=15))
        self.assertEqual(self.stalls(), [])

    def test_no_answer_does_not_back_off(self):
        state = {"version": 0}
        for e, wait in ((SourceDown("no answer"), 10), (SourceError("broken"), 80)):
            self.daemon._failed("docs/x", {"fails": 2}, state, e, 10)
            self.assertAlmostEqual(self.daemon.store.target("docs/x")["next_poll"] - time.time(), wait, delta=2)

    def test_an_answer_that_trickles_in(self):
        self.outage("trickle", 4)
        errors = [t["error"] for t in self.daemon.store.targets().values() if t["error"]]
        self.assertTrue(errors and all("no full answer" in e for e in errors), errors)


class ReplacedPollerTests(DaemonTest):
    """Replacing the poller cancels what its workers hadn't started; those keys must poll at once."""

    def test_cancelled_polls_are_due_again(self):
        release = threading.Event()
        self.addCleanup(release.set)
        logged = []
        self.log_patch.stop()
        self.log_patch = mock.patch.object(daemon, "log", logged.append)
        self.log_patch.start()
        os.environ["AGENT_EVENTS_ALERT_CMD"] = "cat > /dev/null"
        names = [f"t{i:02d}" for i in range(20)]
        for t in names:
            self.fake.things[t] = {"version": 0, "events": []}
            self.req(op="subscribe", agent="ag", topic=f"fake/{t}")
        real, hung = self.fake.poll, set(names[:4])

        def poll(key, state):
            if key[0] in hung and not release.is_set():
                release.wait()  # these four really hang, and hold every worker
            return real(key, state)
        with mock.patch.object(self.fake, "poll", poll), mock.patch.object(daemon, "POLL_STALL", 2.0), \
                mock.patch.object(daemon, "WATCHDOG_EVERY", 0.2), mock.patch.object(daemon, "KEY_WAIT", 0.2):
            self.daemon.store.schedule([f"fake/{t}" for t in names], 0)
            self.assertTrue(self.wait_for(lambda: hung <= {k.split("/")[1] for k in self.daemon.inflight}, timeout=3))
            time.sleep(1.2)  # the rest queue behind them
            for t in names[4:]:
                self.fake.change(t, ("", f"{t} changed"))
            threading.Thread(target=self.daemon.watchdog, daemon=True).start()
            self.assertTrue(self.wait_for(lambda: any("polling stopped" in m for m in logged), timeout=5))
            stall = next(m for m in logged if "polling stopped" in m).split("\n")[0]
            self.assertIn("4 poll(s) running", stall)  # the hung ones, not the 16 waiting for a worker
            # All 16 poll as soon as there is a new poller, not a POLL_STALL later.
            self.assertTrue(self.wait_for(lambda: len(self.daemon.store.pending("ag")) == 16, timeout=1.8))
            time.sleep(1)
            self.assertEqual(sum("polling stopped" in m for m in logged), 1)  # one stall, one reset


class GitHubOutageTests(unittest.TestCase):
    def gh(self, script):
        path = os.path.join(self.tmp, "gh")
        with open(path, "w") as f:
            f.write("#!/bin/bash\n" + script)
        os.chmod(path, os.stat(path).st_mode | stat.S_IXUSR)
        return mock.patch.dict(os.environ, AGENT_EVENTS_GH=path)

    def setUp(self):
        import shutil
        import tempfile
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)

    def test_gh_gets_no_answer(self):
        # gh runs behind a wrapper: its child keeps the pipes open after the wrapper is killed.
        with self.gh("sleep 5\n"), mock.patch.object(base, "REQUEST_TIMEOUT", 0.3):
            t = time.monotonic()
            with self.assertRaises(SourceDown) as e:
                github.graphql("query {x}")
            self.assertLess(time.monotonic() - t, 2)
            self.assertIn("no answer in 0.3 s", str(e.exception))
            self.assertNotIn("query {x}", str(e.exception))
            with self.assertRaises(SourceDown):  # not "": the poll retries and gets the real one
                github.app_slug("o", "r", "1")

    def test_gh_cannot_connect(self):
        for err in ("error connecting to api.github.com\ncheck your internet connection",
                    'Post "https://api.github.com/graphql": dial tcp 140.82.121.6:443: connect: network is unreachable',
                    'Post "https://api.github.com/graphql": net/http: TLS handshake timeout',
                    'Post "https://api.github.com/graphql": unexpected EOF'):
            with self.gh(f"echo '{err}' >&2; exit 1\n"), self.assertRaises(SourceDown):
                github.graphql("query {x}")

    def test_an_answer_from_github_is_not_an_outage(self):
        with self.gh("echo 'gh: Not Found (HTTP 404)' >&2; exit 1\n"), self.assertRaises(SourceError) as e:
            github.graphql("query {x}")
        self.assertNotIsInstance(e.exception, SourceDown)


class SlackLookupTests(unittest.TestCase):
    def test_a_name_lookup_gives_up_the_poll(self):
        # A thread by ten unknown people must not wait for ten lookups, one deadline each.
        with mock.patch.object(slack, "call", side_effect=SourceDown("no answer")) as call, \
                mock.patch.dict(slack._users, clear=True), mock.patch.dict(slack._failed, clear=True):
            with self.assertRaises(SourceDown):
                slack.render(" ".join(f"<@U{i}>" for i in range(10)))
            self.assertEqual(call.call_count, 1)
            self.assertEqual(slack._failed, {})  # looked up again on the retry


if __name__ == "__main__":
    unittest.main()
