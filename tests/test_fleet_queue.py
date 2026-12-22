#!/usr/bin/env python3
"""fleet-queue: the real sender, service, board and ledger against a fake ntfy and a fake Forgejo."""
import contextlib
import io
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import unittest
import urllib.parse
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from importlib.machinery import SourceFileLoader

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(os.path.dirname(HERE), "bin")
sys.path.insert(0, HERE)
import test_ledger as tl  # noqa: E402

Q = os.path.join(ROOT, "fleet-queue")
KEY = "test passphrase, not a real one"
SOURCE = "cmsg_" + "T" * 24
QUEUE_SITE = {"projects": ["beta", "epsilon", "alpha", "zeta"], "readable": ["beta", "alpha"], "write_only": ["zeta"],
              "hosts": ["a", "b", "c"], "key_only": ["d"], "repos": ["o/beta"], "git_hosts": ["a", "b"],
              "projects_prefix": {"beta": "B", "epsilon": "E", "alpha": "A", "zeta": "Z"}, "main": "epsilon"}
# The module reads its queue once, at import: give it the test site (or the one beside it) before loading it.
os.environ.setdefault("LEDGER_SITE", os.path.join(ROOT, "ledger-site.json"))
os.environ.setdefault("FLEET_QUEUE_SITE", json.dumps(QUEUE_SITE))
fq = SourceFileLoader("fleet_queue", Q).load_module()


class Ntfy(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *a):
        pass

    def line(self, row):  # like ntfy: one chunk a line
        raw = json.dumps(row).encode() + b"\n"
        self.wfile.write(b"%x\r\n%s\r\n" % (len(raw), raw))

    def do_POST(self):
        body = self.rfile.read(int(self.headers["Content-Length"])).decode()
        if self.server.refuse_post:
            self.send_error(429)
            return
        rows = self.server.rows
        rows.append({"id": "m%d" % len(rows), "time": int(time.time()), "event": "message", "topic": self.path[1:], "message": body})
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"{}")

    def do_GET(self):
        if self.server.refuse:
            self.server.refused += 1
            self.send_error(429)
            return
        url = urllib.parse.urlparse(self.path)
        q = urllib.parse.parse_qs(url.query)
        self.send_response(200)
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()
        self.close_connection = True
        topic, at, kick = url.path.split("/")[1], 0, self.server.kick
        try:
            self.line({"event": "open", "time": int(time.time())})
            if self.server.cuts and "poll" not in q:  # the connection breaks in the middle of a chunk
                self.server.cuts -= 1
                self.wfile.write(b"ff\r\n{")
                return
            while True:
                for r in self.server.rows[at:]:
                    if r["topic"] == topic and r["time"] >= int(q["since"][0]):
                        self.line(r)
                at = len(self.server.rows)
                if "poll" in q:
                    self.wfile.write(b"0\r\n\r\n")
                    return
                self.line({"event": "keepalive", "time": int(time.time())})
                time.sleep(0.2)
                if self.server.kick != kick:
                    self.wfile.write(b"0\r\n\r\n")
                    return
        except OSError:
            pass


class QueueTest(tl.LedgerTest):
    """Reuses the fake board; the inherited ledger tests are not run again (load_tests below)."""

    def setUp(self):
        super().setUp()
        self.ntfy = ThreadingHTTPServer(("127.0.0.1", 0), Ntfy)
        self.ntfy.daemon_threads = True
        self.ntfy.rows, self.ntfy.cuts, self.ntfy.refuse, self.ntfy.refused, self.ntfy.kick = [], 0, False, 0, 0
        self.ntfy.refuse_post = False
        threading.Thread(target=self.ntfy.serve_forever, daemon=True).start()
        self.qstate = os.path.join(self.tmp, "q")
        for p in fq.PROJECTS:
            for name in ("status/todo", "type/story", "type/defect", "prio/p2", "from/epsilon"):
                self.server.state.label(p, name)
        self.env = self._env(extra={
            "FLEET_QUEUE_URL": "http://127.0.0.1:%d" % self.ntfy.server_address[1], "FLEET_QUEUE_KEY": KEY, "FLEET_QUEUE_STATE": self.qstate,
            "FLEET_QUEUE_SITE": json.dumps(QUEUE_SITE),
            "FLEET_QUEUE_BIN": ROOT, "FLEET_QUEUE_HOSTS": "a b c", "FLEET_SELF_FILE": self.self_file("a"),
            "FLEET_QUEUE_REPOS": "o/beta", "FLEET_QUEUE_GIT": os.path.join(self.tmp, "hub"), "FLEET_QUEUE_GIT_HOSTS": "a b", "FLEET_QUEUE_GIT_EVERY": "1", "FLEET_QUEUE_GIT_WAIT": "8"})
        self.hub, self.clone = os.path.join(self.tmp, "hub", "o", "beta.git"), os.path.join(self.tmp, "clone")
        self.git("init", "-q", "--bare", self.hub)
        self.git("init", "-q", self.clone)
        self.git("-C", self.clone, "remote", "add", "origin", self.hub)
        self.line = fq.Line(KEY)
        self.procs = []

    def git(self, *args, **kw):
        who = ("-c", "user.name=t", "-c", "user.email=t@t")
        return subprocess.run(["git", *who, *args], check=True, capture_output=True, text=True, timeout=30, **kw).stdout

    def branches(self, way):
        return self.git("-C", self.hub, "for-each-ref", "--format=%(refname:short)", "refs/heads/fleet-queue/" + way).split()

    def self_file(self, name):
        path = os.path.join(self.tmp, "self-" + name)
        with open(path, "w") as fh:
            fh.write(name + "\n")
        return path

    def tearDown(self):
        for p in self.procs:
            p.kill()
            p.wait()
        self.ntfy.shutdown()
        super().tearDown()

    def serve(self, **extra):
        p = subprocess.Popen([sys.executable, Q, "serve"], env=dict(self.env, **extra), stdout=subprocess.DEVNULL)
        self.procs.append(p)
        return p

    def send(self, *args, wait="20", **extra):
        return subprocess.run([sys.executable, Q, *args, "--wait", wait], cwd=self.clone, env=dict(self.env, **extra), capture_output=True, text=True, timeout=60)

    def wait_for(self, fn, secs=15):
        end = time.time() + secs
        while time.time() < end:
            if fn():
                return True
            time.sleep(0.1)
        return False

    def raw(self, **fields):
        e = {"id": "a" * 32, "dir": "up", "type": "ticket", "at": str(int(time.time())), "from": "cloud", "project": "beta",
             "kind": "story", "title": "t", "text": "x"}
        e.update(fields)
        fq_url, fq.URL = fq.URL, self.env["FLEET_QUEUE_URL"]
        try:
            raw = json.dumps({k: v for k, v in e.items() if v is not None}).encode()  # as another program would write it, escapes and all
            fq.publish(self.line.up, self.line.box.encrypt(zlib.compress(raw)))
        finally:
            fq.URL = fq_url

    def answers(self):
        return [self.line.open(r["message"]) for r in list(self.ntfy.rows) if r["topic"] == self.line.down]

    def queue_state(self, n=""):
        try:
            with open(os.path.join(self.qstate + n, "state.json")) as fh:
                return json.load(fh)
        except OSError:
            return {}

    def test_a_cut_stream_loses_nothing_on_either_side(self):
        self.ntfy.cuts = 1
        self.raw(id="e" * 32, title="sent while nobody listened")
        for r in self.ntfy.rows:
            r["time"] -= 60
        p = self.serve()  # its first stream breaks after `open`, before the entry
        self.assertTrue(self.wait_for(lambda: self.issues("beta"), 30))
        self.assertIsNone(p.poll())
        self.ntfy.cuts = 1  # now the sender's
        r = self.send("send", "ticket", "--project", "beta", "--kind", "story", "--title", "two", "--text", "x")
        self.assertEqual((r.returncode, r.stdout.strip()), (0, "beta#2"), r.stderr)

    def test_a_host_without_ntfy_does_not_say_it_serves(self):
        self.ntfy.refuse = True
        self.serve()
        self.assertTrue(self.wait_for(lambda: self.queue_state()))  # its rounds ran
        time.sleep(1)
        self.assertFalse(os.path.exists(os.path.join(self.qstate, "alive")))

    def test_an_update_of_the_file_ends_the_old_code(self):
        for name, host in (("fleet-queue", "a"), ("board", "a"), ("site.json", "a"), ("fleet-queue", "b")):  # b is a standby and never streams
            tag = name + host
            home = os.path.join(self.tmp, "bin-" + tag)
            os.mkdir(home)
            for f in ("fleet-queue", "board", "ledger"):
                shutil.copy(os.path.join(ROOT, f), home)
            site = shutil.copy(self.env["LEDGER_SITE"], os.path.join(home, "site.json"))
            p = subprocess.Popen([sys.executable, os.path.join(home, "fleet-queue"), "serve"], stdout=subprocess.DEVNULL, stderr=subprocess.PIPE,
                                 text=True, env=dict(self.env, LEDGER_SITE=site, FLEET_QUEUE_BIN=home, FLEET_QUEUE_STATE=self.qstate + tag, FLEET_QUEUE_STANDBY_WAIT="1",
                                          FLEET_SELF_FILE=self.self_file(host), FLEET_QUEUE_SSH="false"))
            self.procs.append(p)
            self.assertTrue(self.wait_for(lambda: self.queue_state(tag)))
            self.assertIsNone(p.poll())
            os.utime(os.path.join(home, name), (1, 1))
            self.ntfy.kick += 1  # its stream ends, and the next turn sees the update
            self.assertIn("a new version is installed", p.communicate(timeout=20)[1])

    def test_the_cloud_needs_nothing_but_the_one_file(self):
        self.serve()
        home = os.path.join(self.tmp, "cloud")
        os.mkdir(home)
        tool = shutil.copy(Q, home)
        env = {"PATH": os.environ["PATH"], "HOME": home, "FLEET_QUEUE_URL": self.env["FLEET_QUEUE_URL"], "FLEET_QUEUE_KEY": KEY,
               "FLEET_QUEUE_SITE": json.dumps(QUEUE_SITE)}
        run = lambda *a: subprocess.run([sys.executable, tool, *a], env=env, capture_output=True, text=True, timeout=60)
        r = run("send", "ticket", "--project", "beta", "--kind", "story", "--title", "t", "--text", "x")
        self.assertEqual((r.returncode, r.stdout.strip()), (0, "beta#1"), r.stderr)
        self.assertIn("beta#1", run("read").stdout)
        self.assertEqual(run("check").returncode, 0)

    def test_alpha_is_read_and_the_zeta_only_takes(self):
        self.serve()
        for p in ("alpha", "zeta"):
            r = self.send("send", "ticket", "--project", p, "--kind", "defect", "--title", "seen in the cloud", "--text", "x")
            self.assertEqual(r.stdout.strip(), p + "#1", r.stderr)
            r = self.send("send", "result", "--ticket", p + "#1", "--commit", "b" * 40, "--suite", "s", "--passed", "1", "--failed", "0", "--text", "x")
            self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("alpha#1", self.send("read", "--ticket", "alpha").stdout)
        self.assertIn("seen in the cloud", self.send("read", "--ticket", "alpha#1").stdout)
        for args in (["read", "--ticket", "zeta"], ["read", "--ticket", "zeta#1"], ["send", "comment", "--ticket", "zeta#1", "--text", "x"]):
            self.assertIn("bad ticket", self.send(*args).stderr)
        self.raw(id="9" * 32, type="read", ticket="zeta#1", project=None, kind=None, title=None, text=None)  # and not by a sender of its own
        self.assertTrue(self.wait_for(lambda: any(a["id"] == "9" * 32 and a["ok"] == "no" for a in self.answers())))

    def test_a_refusing_ntfy_is_asked_once(self):
        self.ntfy.refuse = True
        r = self.send("send", "ticket", "--project", "beta", "--kind", "story", "--title", "t", "--text", "x")
        self.assertEqual((r.returncode, self.ntfy.refused), (3, 1), r.stderr)
        self.assertIn("NOT known to be filed", r.stderr)

    # -- the second route ---------------------------------------------------------

    TICKET = ("send", "ticket", "--project", "beta", "--kind", "story", "--title", "over GitHub", "--text", "x")

    def test_when_ntfy_refuses_the_entry_and_its_answer_go_over_github_once(self):
        for post in (True, False):  # refused at once, and taken but never answered
            self.ntfy.refuse, self.ntfy.refuse_post = True, post
            eid = ("a" if post else "b") * 32
            r = self.send(*self.TICKET, "--id", eid)  # nobody serves: the letter waits
            if post:
                p, seen = None, self.git("-C", self.hub, "log", "--format=%B", self.branches("up")[0])
                self.assertEqual((r.returncode, "NOT known to be filed" in r.stderr), (3, True), r.stderr)
                self.assertEqual(self.line.open(seen.strip())["title"], "over GitHub")
                self.assertNotIn("GitHub", seen)
                p = self.serve()
            want = "beta#1" if post else "beta#2"
            r = self.send(*self.TICKET, "--id", eid)  # asked again with the same id
            self.assertEqual((r.returncode, r.stdout.strip()), (0, want), r.stderr)
            self.assertTrue(self.wait_for(lambda: not self.branches("up")))
        self.assertIsNone(p.poll())
        self.assertEqual(len(self.issues("beta")), 2)
        r = self.send("read", "--ticket", "beta#1")
        self.assertEqual((r.returncode, "over GitHub" in r.stdout), (0, True), r.stderr)
        self.assertTrue(self.wait_for(lambda: os.path.exists(os.path.join(self.qstate, "alive-git"))))
        self.assertFalse(os.path.exists(os.path.join(self.qstate, "alive")))  # ntfy is dead: the next machine may try there

    def sealed_commit(self, **fields):
        e = {"id": "a" * 32, "dir": "up", "type": "ticket", "at": str(int(time.time())), "from": "cloud", "project": "beta", "kind": "story",
             "title": "t", "text": "x", **fields}
        tree = self.git("-C", self.clone, "mktree", input="").strip()
        return self.git("-C", self.clone, "commit-tree", tree, input=self.line.seal(e).decode()).strip()

    def test_what_is_not_ours_on_github_is_left_alone(self):
        tree = self.git("-C", self.hub, "mktree", input="").strip()
        for name, text in (("fleet-queue/up/%s.1" % ("c" * 32), "a stranger's words"), ("fleet-queue/up/other", "x"), ("main", "x")):
            c = self.git("-C", self.hub, "commit-tree", tree, input=text).strip()
            self.git("-C", self.hub, "update-ref", "refs/heads/" + name, c)
        poison = subprocess.run(["git", "-C", self.hub, "-c", "user.name=t", "-c", "user.email=t", "commit-tree", tree], input=b"\xff\xfe", capture_output=True)
        self.git("-C", self.hub, "update-ref", "refs/heads/fleet-queue/up/%s.2" % ("0" * 32), poison.stdout.decode().strip())
        self.git("-C", self.clone, "push", "-q", "origin", self.sealed_commit(id="f" * 32) + ":refs/heads/fleet-queue/up/%s.3" % ("f" * 32))
        self.git("-C", self.clone, "push", "-q", "origin", self.sealed_commit(id=["x"]) + ":refs/heads/fleet-queue/up/%s.4" % ("0" * 32))  # our key, a broken id
        for n in range(60):  # sixty more names of the stranger's commit do not crowd out a good one
            self.git("-C", self.hub, "update-ref", "refs/heads/fleet-queue/up/%032x.5" % n, "refs/heads/fleet-queue/up/%s.1" % ("c" * 32))
        self.git("init", "-q", "--bare", os.path.join(self.qstate, "git"))
        open(os.path.join(self.qstate, "git", "shallow.lock"), "w").close()  # left by a git that was killed
        p = self.serve(FLEET_QUEUE_REPOS="o/gone o/beta")  # the first repo does not exist
        self.assertTrue(self.wait_for(lambda: os.path.exists(os.path.join(self.qstate, "alive-git"))))
        self.assertTrue(self.wait_for(lambda: len(self.issues("beta")) == 1))  # in the first round, not after the names
        self.assertTrue(self.wait_for(lambda: len(self.branches("up")) == 64))
        self.assertIsNone(p.poll())
        self.assertEqual(self.branches("down"), ["fleet-queue/down/" + "f" * 32])
        self.assertTrue(self.git("-C", self.hub, "rev-parse", "main"))
        self.git("-C", self.clone, "remote", "set-url", "origin", os.path.join(self.tmp, "hub", "o", "elsewhere.git"))
        self.ntfy.refuse_post = True
        r = self.send(*self.TICKET)
        self.assertEqual((r.returncode, "origin is none of" in r.stderr), (3, True), r.stderr)

    def test_a_git_that_cannot_start_a_folder_ends_no_service(self):
        broken = os.path.join(self.tmp, "nogit")
        os.mkdir(broken)
        flag, real = os.path.join(broken, "fail"), shutil.which("git")
        with open(os.path.join(broken, "git"), "w") as fh:
            fh.write('#!/bin/sh\ncase "$*" in *" init "*) echo x >> %s.seen; [ -e %s ] && exit 1;; esac\nexec %s "$@"\n' % (flag, flag, real))
        os.chmod(os.path.join(broken, "git"), 0o755)
        open(flag, "w").close()
        self.ntfy.refuse = self.ntfy.refuse_post = True
        self.send(*self.TICKET, "--id", "e" * 32)
        p = self.serve(PATH=broken + ":" + os.environ["PATH"], FLEET_QUEUE_GIT_EVERY="1")
        seen = lambda: len(open(flag + ".seen").readlines()) if os.path.exists(flag + ".seen") else 0
        self.assertTrue(self.wait_for(lambda: seen() >= 3))
        self.assertIsNone(p.poll())
        self.assertFalse(os.path.exists(os.path.join(self.qstate, "alive-git")))
        os.remove(flag)
        self.assertTrue(self.wait_for(lambda: len(self.issues("beta")) == 1))
        self.assertIsNone(p.poll())

    def test_one_machine_at_a_time_reads_github_and_old_answers_go(self):
        ssh, flag = os.path.join(self.tmp, "ssh"), os.path.join(self.tmp, "up")
        with open(ssh, "w") as fh:
            fh.write('#!/bin/sh\ncase "$*" in *alive-git*) [ -e %s ] && date +%%s;; *) exit 255;; esac\n' % flag)
        os.chmod(ssh, 0o755)
        open(flag, "w").close()
        self.ntfy.refuse = self.ntfy.refuse_post = True
        self.send(*self.TICKET, "--id", "d" * 32)
        tree = self.git("-C", self.hub, "mktree", input="").strip()
        self.git("-C", self.hub, "update-ref", "refs/heads/fleet-queue/down/" + "e" * 32, self.git("-C", self.hub, "commit-tree", tree, input="x").strip())
        os.makedirs(self.qstate, exist_ok=True)
        with open(os.path.join(self.qstate, "state.json"), "w") as fh:
            json.dump({"down": {"fleet-queue/down/" + "e" * 32: [self.hub, int(time.time()) - 90000]}}, fh)
        second = {"FLEET_SELF_FILE": self.self_file("b"), "FLEET_QUEUE_SSH": ssh, "FLEET_QUEUE_STANDBY_WAIT": "1"}
        p = self.serve(**second)
        time.sleep(3)
        self.assertEqual((self.issues("beta"), len(self.branches("up"))), ([], 1))
        p.kill()
        os.remove(flag)
        self.serve(**second)
        self.assertTrue(self.wait_for(lambda: self.issues("beta") and not self.branches("up")))
        self.assertTrue(self.wait_for(lambda: self.branches("down") == ["fleet-queue/down/" + "d" * 32]), self.branches("down"))

    def test_a_standby_finishes_what_it_took_from_github(self):
        self.ntfy.refuse = self.ntfy.refuse_post = True
        self.send(*self.TICKET, "--id", "d" * 32)
        ssh = os.path.join(self.tmp, "ssh")
        with open(ssh, "w") as fh:  # the first machine still serves ntfy, but not GitHub
            fh.write('#!/bin/sh\ncase "$*" in *alive-git*) exit 255;; *) date +%s;; esac\n')
        os.chmod(ssh, 0o755)
        second = {"FLEET_SELF_FILE": self.self_file("b"), "FLEET_QUEUE_SSH": ssh, "FLEET_QUEUE_STANDBY_WAIT": "1"}
        flaky = os.path.join(self.tmp, "flaky")  # the board tools fail until the file `well` is there
        os.mkdir(flaky)
        with open(os.path.join(ROOT, "board")) as real, open(os.path.join(flaky, "board"), "w") as fh:
            fh.write('#!/usr/bin/env python3\nimport os, sys\nif __name__ == "__main__" and not os.path.exists("%s/well"):\n    sys.exit(1)\n' % flaky + real.read())
        os.chmod(fh.name, 0o755)
        self.serve(**second, FLEET_QUEUE_BIN=flaky)
        self.assertTrue(self.wait_for(lambda: "d" * 32 in self.queue_state().get("waiting", {})), self.queue_state())
        self.assertEqual(self.issues("beta"), [])
        open(os.path.join(flaky, "well"), "w").close()
        self.assertTrue(self.wait_for(lambda: self.issues("beta") and not self.branches("up")))

    def test_an_entry_that_breaks_a_tool_stops_no_other(self):
        real, fq.STATE = fq.STATE, self.qstate + "x"
        filed, out = [], fq.file_entry
        fq.file_entry = lambda board, e: 1 / 0 if e["title"] == "bad" else filed.append(e["title"]) or "beta#1"
        try:
            s = fq.Server(self.line, None)
            s.answer = lambda *a: None
            for n, title in enumerate(("bad", "good")):
                e = {"id": "%032x" % n, "dir": "up", "type": "ticket", "at": str(int(time.time())), "from": "x", "project": "beta",
                     "kind": "story", "title": title, "text": "x"}
                s.take({"event": "message", "id": str(n), "time": int(time.time()), "message": self.line.seal(e).decode()})
        finally:
            fq.STATE, fq.file_entry = real, out
        self.assertEqual((filed, list(s.s["waiting"])), (["good"], ["%032x" % 0]))

    def test_a_ticket_far_back_is_still_found(self):
        now, asked = int(time.time()), []
        stamp = lambda t: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))
        def get(project, path):
            page = int(path.split("page=")[1])
            asked.append(page)
            return [{"number": 1000 - 50 * page - n, "created_at": stamp(now - 60 * page), "body": "queue-id: " + "f" * 32 if page == 3 else ""}
                    for n in range(50)]
        board = fq.Board.__new__(fq.Board)
        board.get = get
        self.assertEqual(board.filed({"id": "f" * 32, "project": "beta", "at": str(now - 200)}), "beta#850")
        del asked[:]
        self.assertIsNone(board.filed({"id": "a" * 32, "project": "beta", "at": str(now + 480)}))
        self.assertEqual(asked, [1, 2, 3])  # and no further than the entry is old

    # -- the whole way --------------------------------------------------------

    def test_the_owners_open_asks_are_read_and_proof_is_only_offered(self):
        self.serve()
        self.send("send", "ask", "--project", "beta", "--source", SOURCE, "--asked", "2026-01-02T03:04:05Z",
                  "--text", "water the plants")
        self.send("send", "ticket", "--project", "beta", "--kind", "story", "--title", "other work", "--text", "x")
        r = self.send("read", "--ticket", "beta/asks")
        self.assertIn("water the plants", r.stdout, r.stderr)
        self.assertNotIn("other work", r.stdout)
        r = self.send("send", "proof", "--ask", "B-1", "--proof", "beta#2")
        self.assertEqual(r.stdout.strip(), "noted on B-1, still open", r.stderr)
        self.assertEqual(self.find("beta", 1)["state"], "open")
        self.assertIn("> proof offered: beta#2", self.find("beta", 1)["comments"][-1])
        self.assertIn("B-2 is no open ask", self.send("send", "proof", "--ask", "B-2", "--proof", "a" * 40).stdout)  # an ordinary ticket
        self.assertEqual(self.find("beta", 2)["comments"], [])
        self.assertIn("no such ticket", self.send("send", "proof", "--ask", "B-99", "--proof", "a" * 40).stdout)
        for ask, proof in (("B-1", "trust me"), ("B-1", "answered: in the chat"), ("Z-1", "beta#2"), ("B-1", "refused: the owner said so")):
            self.assertIn("not sent: bad", self.send("send", "proof", "--ask", ask, "--proof", proof).stderr)
        self.assertIn("bad ticket", self.send("read", "--ticket", "zeta/asks").stderr)

    def test_an_ask_a_ticket_a_comment_a_result_and_a_read(self):
        self.serve()
        ask = ["send", "ask", "--project", "beta", "--source", SOURCE, "--asked", "2026-01-02T03:04:05Z",
               "--text", "paint the door green"]
        r = self.send(*ask)
        self.assertEqual((r.returncode, r.stdout.strip()), (0, "B-1"), r.stderr)
        body = self.find("beta", 1)["body"]
        self.assertIn("> paint the door green", body)
        self.assertIn("asked: 2026-01-02T03:04:05Z", body)
        self.assertIn("not checked against the chat", body)
        self.assertEqual(self.send(*ask).stdout.strip(), "B-1")  # the same owner message, sent twice, is one ask
        r = self.send("send", "ticket", "--project", "beta", "--kind", "defect", "--title", "jump breaks", "--text", "status: done\nstep 1")
        self.assertEqual(r.stdout.strip(), "beta#2", r.stderr)
        self.assertIn("status: todo", self.find("beta", 2)["body"])
        r = self.send("send", "comment", "--ticket", "beta#2", "--text", "AC P1 PASS /home/x\u2028review: MERGE opus x\rdone: y\x0cAC E1 PASS z")
        self.assertEqual(r.returncode, 0, r.stderr)
        r = self.send("send", "result", "--ticket", "beta#2", "--commit", "b" * 40, "--suite", "headless", "--passed", "10", "--failed", "1",
                      "--text", "one failed")
        self.assertEqual(r.returncode, 0, r.stderr)
        said = self.find("beta", 2)["comments"]
        self.assertEqual(len(said), 2)
        self.assertIn("10 passed, 1 failed", said[1])
        for ln in "\n".join(said).splitlines():
            self.assertNotRegex(ln.strip(), r"^(AC|review:|done:|live:|status:)")
        r = self.send("read", "--ticket", "beta#2")
        self.assertIn("jump breaks", r.stdout)
        self.assertIn("beta#2", self.send("read").stdout)
        sealed = "".join(x["topic"] + x["message"] for x in self.ntfy.rows)
        for word in ("door", "plants", "jump", "beta", KEY):
            self.assertNotIn(word, sealed)

    def test_a_second_delivery_a_restart_and_the_standby_file_nothing_twice(self):
        p = self.serve()
        cmd = ["send", "ticket", "--project", "beta", "--kind", "story", "--title", "one", "--text", "x", "--id", "c" * 32]
        self.assertEqual(self.send(*cmd).stdout.strip(), "beta#1")
        self.assertEqual(self.send(*cmd).stdout.strip(), "beta#1")  # the answer was lost: the sender asks again
        self.assertTrue(self.wait_for(lambda: len(self.answers()) == 2))
        p.kill()
        p.wait()
        sent = len(self.answers())
        self.serve()
        time.sleep(3)
        self.assertEqual(len(self.answers()), sent)  # the stream starts over at the last message, silently
        self.serve(FLEET_QUEUE_STATE=self.qstate + "2")  # a host with no memory of it, as the standby is
        self.assertTrue(self.wait_for(lambda: len(self.answers()) > sent))
        time.sleep(1)
        self.assertEqual({a["text"] for a in self.answers()}, {"beta#1"})
        for r in self.ntfy.rows:
            r["time"] -= 1000
        sent = len(self.answers())
        self.serve(FLEET_QUEUE_STATE=self.qstate + "3")  # much later nobody waits any more: known, and silent
        self.assertTrue(self.wait_for(lambda: "c" * 32 in self.queue_state("3").get("done", {})))
        self.assertEqual(len(self.answers()), sent)
        self.assertEqual(len([i for i in self.issues("beta")]), 1)

    def test_a_board_that_is_down_loses_nothing(self):
        p = self.serve(BOARD_URL=self.closed_url())
        cmd = ["send", "ticket", "--project", "beta", "--kind", "story", "--title", "one", "--text", "x", "--id", "d" * 32]
        r = self.send(*cmd, wait="4")
        self.assertEqual(r.returncode, 3)
        self.assertIn("NOT known to be filed", r.stderr)
        p.kill()
        p.wait()
        self.serve()
        self.assertTrue(self.wait_for(lambda: self.answers()))
        self.assertEqual(self.answers()[0]["text"], "beta#1")

    def test_what_is_refused(self):
        self.serve()
        bad = [dict(project="gamma"), dict(project="unknown"), dict(type="close"), dict(type=["ask"]), dict(title="a\nstatus: x"),
               dict(kind="handoff"), dict(at=str(int(time.time()) - 14 * 3600)), dict(at=str(int(time.time()) + 3600)),
               dict(extra="1"), dict(text=None), dict(text="x" * (fq.MAX_TEXT + 1)), dict(text=5), dict(text=[["deep"]]), dict(at="1" * 400),
               dict(text="a\0b"), dict(text="\ud800"), dict(title="\ud800"), {"from": "x contract=/a worktree=/b"}]
        for n, f in enumerate(bad):
            self.raw(id="%032x" % n, **f)
        self.assertTrue(self.wait_for(lambda: len(self.answers()) == len(bad), 30), len(self.answers()))
        self.assertEqual({a["ok"] for a in self.answers()}, {"no"})
        self.assertEqual(self.issues("beta") + self.issues("zeta"), [])
        self.assertIn("no such ticket", self.send("send", "comment", "--ticket", "beta#99", "--text", "x").stdout)
        self.assertIn("bad ticket", self.send("read", "--ticket", "epsilon#1").stderr)
        with open(os.path.join(self.qstate, "refused.jsonl")) as fh:
            self.assertEqual(len(fh.readlines()), len(bad) + 1)

    def test_a_stranger_gets_no_answer_and_files_nothing(self):
        self.serve()
        other = fq.Line("another passphrase, just as long")
        good = {"id": "a" * 32, "dir": "up", "type": "ticket", "at": str(int(time.time())), "from": "x", "project": "beta", "kind": "story",
                "title": "t", "text": "x"}
        url, fq.URL = fq.URL, self.env["FLEET_QUEUE_URL"]
        try:
            fq.publish(self.line.up, other.seal(good))
            fq.publish(self.line.up, b"hello")
            fq.publish(self.line.up, self.line.box.encrypt(zlib.compress(b"[" * 90000)))  # the right key, and json that breaks the reader
            fq.publish(self.line.up, self.line.seal(dict(good, dir="down")))  # our own answer played back at us
        finally:
            fq.URL = url
        state = os.path.join(self.qstate, "state.json")
        self.assertEqual(self.send("send", "ticket", "--project", "beta", "--kind", "story", "--title", "t", "--text", "x").stdout.strip(), "beta#1")
        self.assertEqual(len(self.issues("beta")), 1)
        self.assertEqual(len(self.answers()), 1)
        with open(state) as fh:
            self.assertEqual(json.load(fh)["foreign"], 4)

    def test_a_later_machine_is_quiet_while_one_before_it_serves_and_takes_over_when_none_does(self):
        ssh = os.path.join(self.tmp, "ssh")
        flag = os.path.join(self.tmp, "up")
        with open(ssh, "w") as fh:
            fh.write('#!/bin/sh\ncase "$*" in *" b "*) [ -e %s ] && date +%%s;; *) exit 255;; esac\n' % flag)
        os.chmod(ssh, 0o755)
        open(flag, "w").close()
        self.raw()
        third = {"FLEET_SELF_FILE": self.self_file("c"), "FLEET_QUEUE_SSH": ssh}
        p = self.serve(**third)
        time.sleep(3)
        self.assertEqual(self.issues("beta"), [])
        p.kill()
        os.remove(flag)
        self.serve(**third)
        self.assertTrue(self.wait_for(lambda: self.issues("beta")))
        self.assertTrue(self.wait_for(lambda: os.path.exists(os.path.join(self.qstate, "alive"))))
        r = subprocess.run([sys.executable, Q, "serve"], env=dict(self.env, FLEET_SELF_FILE=self.self_file("z")), capture_output=True, text=True)
        self.assertIn("not one of the collecting", r.stderr)

    def test_a_machine_that_cannot_reach_the_board_does_not_say_it_serves(self):
        self.serve(BOARD_URL=self.closed_url())
        self.assertTrue(self.wait_for(lambda: os.path.exists(os.path.join(self.qstate, "state.json"))))
        time.sleep(2)
        self.assertFalse(os.path.exists(os.path.join(self.qstate, "alive")))

    # -- the site file ----------------------------------------------------------

    def load_queue(self, tool, env):
        code = ("import json; from importlib.machinery import SourceFileLoader as L; "
                "m = L('fq', %r).load_module(); print(json.dumps([list(m.PROJECTS), m.MAIN, m.PREFIX], sort_keys=True))" % tool)
        return subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True, timeout=60)

    def test_the_queue_part_comes_from_the_site_file(self):
        site = os.path.join(self.tmp, "site.json")
        with open(site, "w") as fh:
            json.dump({"queue": {"projects": ["beta"], "projects_prefix": {"beta": "B"}, "main": "beta"}}, fh)
        env = dict(self.env, LEDGER_SITE=site)
        env.pop("FLEET_QUEUE_SITE")
        r = self.load_queue(Q, env)
        self.assertEqual(json.loads(r.stdout), [["beta"], "beta", {"beta": "B"}], r.stderr)

    def test_the_queue_part_comes_from_the_file_beside_the_script(self):
        home = os.path.join(self.tmp, "cloud-home")
        os.mkdir(home)
        tool = os.path.join(home, "fleet-queue")
        shutil.copy(Q, tool)
        with open(os.path.join(home, "queue-site.json"), "w") as fh:
            json.dump({"projects": ["alpha"], "projects_prefix": {"alpha": "A"}, "main": "alpha"}, fh)
        env = dict(self.env, HOME=home)
        env.pop("FLEET_QUEUE_SITE")
        env.pop("LEDGER_SITE")
        r = self.load_queue(tool, env)
        self.assertEqual(json.loads(r.stdout), [["alpha"], "alpha", {"alpha": "A"}], r.stderr)

    def test_a_project_the_site_does_not_carry_is_refused(self):
        r = self.send("send", "ticket", "--project", "alpha", "--kind", "story", "--title", "t", "--text", "x",
                      FLEET_QUEUE_SITE=json.dumps(dict(QUEUE_SITE, projects=["beta"])))
        self.assertIn("bad project", r.stderr)

    def test_a_slip_in_the_site_opens_no_write_only_project(self):
        self.server.state.add_issue("zeta", "private words", "status: todo", [])
        for site in (dict(QUEUE_SITE, readable=[], projects=["zeta", "beta"]), dict(QUEUE_SITE, readable=["zeta"], projects=["zeta", "beta"])):
            p = self.serve(FLEET_QUEUE_SITE=json.dumps(site), FLEET_QUEUE_STATE=self.qstate + str(len(self.procs)))
            for args in ((), ("--ticket", "zeta"), ("--ticket", "zeta#1"), ("--ticket", "zeta/asks")):
                r = self.send("read", *args, FLEET_QUEUE_SITE=json.dumps(QUEUE_SITE if not args else site))  # an empty one comes from an honest sender
                self.assertNotIn("private words", r.stdout + r.stderr)
                self.assertIn("bad ticket" if args else "may be read", r.stdout + r.stderr)
            p.kill()
            p.wait()

    def test_without_a_site_it_says_what_is_missing(self):
        r = self.send("read", FLEET_QUEUE_SITE="{}")
        self.assertIn("put queue-site.json beside", r.stderr)

    SKILL = os.path.join(ROOT, "rules", "fleet-rulebook.skill.md")

    @unittest.skipUnless(os.path.exists(SKILL), "not part of the plugin")
    def test_the_steps_the_skill_gives_a_cloud_session_work(self):
        self.serve()
        work, out = os.path.join(self.tmp, "w"), os.path.join(self.tmp, "cloud-tmp")
        os.makedirs(os.path.join(work, "artifacts", "rules"))
        os.mkdir(out)
        shutil.copy(Q, os.path.join(work, "artifacts", "rules"))
        with open(os.path.join(work, "artifacts", "rules", "queue-site.json"), "w") as fh:
            json.dump(QUEUE_SITE, fh)
        self.git("init", "-q", "-b", "artifacts/rules", work)
        self.git("-C", work, "add", "-A")
        self.git("-C", work, "commit", "-qm", "rules")
        self.git("-C", work, "push", "-q", self.hub, "artifacts/rules")
        with open(self.SKILL) as fh:
            lines = [l for l in fh if "/tmp/" in l]
        steps = lines[0] + next(l for l in lines if "send ticket" in l)
        env = {k: v for k, v in self.env.items() if k not in ("FLEET_QUEUE_SITE", "LEDGER_SITE")}
        r = subprocess.run(["bash", "-c", steps.replace("/tmp/", out + "/")], cwd=self.clone, env=dict(env, HOME=out), capture_output=True, text=True, timeout=60)
        self.assertEqual(r.stdout.strip(), "beta#1", r.stderr)

    def test_a_proof_delivered_twice_files_one_note(self):
        self.serve()
        self.send("send", "ask", "--project", "beta", "--source", SOURCE, "--asked", "2026-01-02T03:04:05Z",
                  "--text", "water the plants")
        self.send("send", "proof", "--ask", "B-1", "--proof", "a" * 40)
        self.assertTrue(self.wait_for(lambda: len(self.find("beta", 1)["comments"]) == 1))
        self.serve(FLEET_QUEUE_STATE=self.qstate + "2")  # a second server state knows nothing of the first
        self.assertTrue(self.wait_for(lambda: len(self.queue_state("2").get("done", {})) == 2))
        time.sleep(1)
        self.assertEqual(len(self.find("beta", 1)["comments"]), 1)
        self.assertIn("proof offered", self.find("beta", 1)["comments"][0])

    def test_a_list_of_fifty_says_it_is_cut(self):
        for n in range(50):
            self.server.state.add_issue("beta", "t%d" % n, "status: todo", [])
        self.serve()
        r = self.send("read", "--ticket", "beta")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout.strip().splitlines()[-1], "[only the first 50]")

    # -- limits and the key -----------------------------------------------------

    def test_answers_stop_at_the_daily_limit(self):
        os.makedirs(self.qstate)
        with open(os.path.join(self.qstate, "state.json"), "w") as fh:
            json.dump({"day": time.strftime("%Y-%m-%d", time.gmtime()), "sent": fq.PER_DAY - 1}, fh)
        self.serve()
        self.raw(id="1" * 32)
        self.raw(id="2" * 32)
        self.assertTrue(self.wait_for(lambda: len(self.issues("beta")) == 2))
        time.sleep(1)
        self.assertEqual(len(self.answers()), 1)  # both are filed, one is answered

    def test_a_long_text_is_not_sent_and_a_long_ticket_is_cut(self):
        noise = os.urandom(6000).hex()
        r = self.send("send", "ticket", "--project", "beta", "--kind", "story", "--title", "t", "--text", noise)
        self.assertIn("not sent: too long", r.stderr)
        self.assertEqual(self.ntfy.rows, [])
        self.server.state.add_issue("beta", "big", "status: todo\n" + os.urandom(6000).hex(), [])
        t = self.find("beta", 1)
        t["comments"], t["authors"] = [os.urandom(600).hex() for _ in range(4)], ["lead-beta"] * 4
        self.serve()
        r = self.send("read", "--ticket", "beta#1")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("[cut]", r.stdout)

    def test_the_passphrase_travels_sealed_and_lands_on_every_machine(self):
        ssh = os.path.join(self.tmp, "ssh")
        with open(ssh, "w") as fh:  # each "machine" is a home folder of its own; b is off while the flag is there
            fh.write('#!/bin/bash\nfor s; do :; done; h="${@: -2:1}"; echo "$*" >> %s/args\n[ $h = b ] && [ -e %s/off ] && exit 255\n'
                     'HOME=%s/home-$h exec bash -c "$s"\n' % ((self.tmp,) * 3))
        os.chmod(ssh, 0o755)
        homes = {n: os.path.join(self.tmp, "home-" + n) for n in "abcd"}
        for h in homes.values():
            os.makedirs(os.path.join(h, "bin"))
            os.symlink(Q, os.path.join(h, "bin", "fleet-queue"))
        env = dict(self.env, HOME=homes["a"], FLEET_QUEUE_SSH=ssh, FLEET_QUEUE_KEY_ONLY="d")
        env.pop("FLEET_QUEUE_KEY")
        run = lambda *a, **kw: subprocess.run([sys.executable, Q, *a], env=dict(env, **kw), capture_output=True, text=True, timeout=60)
        os.makedirs(os.path.join(homes["a"], ".config", "fleet"))
        public = run("key-ask").stdout.strip()
        pull = os.path.join(homes["a"], ".config", "fleet", "queue.key.pull")
        self.assertEqual(os.stat(pull).st_mode & 0o777, 0o600)
        with open(pull[:-5] + ".pub") as fh:
            self.assertEqual(fh.read().strip(), public)
        sealed = run("key-seal", public, FLEET_QUEUE_KEY=KEY).stdout.strip()
        open(os.path.join(self.tmp, "off"), "w").close()
        r = run("key-take", sealed)
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn("b: FAILED", r.stdout)
        os.remove(os.path.join(self.tmp, "off"))
        r2 = run("key-take", sealed)
        self.assertEqual(r2.returncode, 0, r2.stdout + r2.stderr)
        for n, h in homes.items():
            path = os.path.join(h, ".config", "fleet", "queue.key")
            with open(path) as fh:
                self.assertEqual(fh.read(), KEY + "\n", n)
            self.assertEqual(os.stat(path).st_mode & 0o777, 0o600)
        self.assertFalse(os.path.exists(pull))
        self.assertIn("no one-time key", run("key-take", sealed).stderr)  # used once
        with open(os.path.join(self.tmp, "args")) as fh:
            seen = fh.read() + r.stdout + r.stderr + r2.stdout + r2.stderr + public + sealed
        self.assertNotIn(KEY, seen)
        run("key-ask")
        self.assertIn("not sealed to the current", run("key-take", sealed).stderr)

    def test_an_old_or_short_passphrase_is_refused(self):
        home = os.path.join(self.tmp, "home")
        os.makedirs(os.path.join(home, ".config", "fleet"))
        env = dict(self.env, HOME=home)
        run = lambda *a, **kw: subprocess.run([sys.executable, Q, *a], env=dict(env, **kw), capture_output=True, text=True, timeout=60)
        public = run("key-ask").stdout.strip()
        self.assertIn("shorter than", run("key-seal", public, FLEET_QUEUE_KEY="short").stderr)
        real, time_, out = fq.passphrase, fq.time.time, io.StringIO()
        fq.passphrase, fq.time.time = lambda: KEY, lambda: time_() - 90000
        try:
            with contextlib.redirect_stdout(out):
                fq.key_seal(public)
        finally:
            fq.passphrase, fq.time.time = real, time_
        self.assertIn("too old", run("key-take", out.getvalue().strip()).stderr)
        self.assertFalse(os.path.exists(os.path.join(home, ".config", "fleet", "queue.key")))
        r = run("check")
        self.assertEqual(r.stdout.strip(), "key mark %s, ntfy answers 200" % self.line.mark)


def load_tests(loader, tests, pattern):
    own = [n for n in vars(QueueTest) if n.startswith("test_")]
    return unittest.TestSuite(QueueTest(n) for n in own)


if __name__ == "__main__":
    unittest.main()
