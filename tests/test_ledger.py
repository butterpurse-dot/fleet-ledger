"""Behaviour tests for `ledger`, `claude-hooks/ledger-hook` and
`ledger-sweep-run`.

A fake Forgejo runs in-process (ThreadingHTTPServer on 127.0.0.1:0). The ledger and the hook are
run as subprocesses exactly as Claude Code would run them (hook JSON on stdin); nothing here
touches the real board. Only the network boundary is stubbed.
"""
import datetime
import fcntl
import hashlib
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.join(os.path.dirname(HERE), "bin")
BOARD = os.path.join(ROOT, "board")
LEDGER = os.path.join(ROOT, "ledger")
HOOK = os.path.join(ROOT, "ledger-hook")
RUNNER = os.path.join(ROOT, "ledger-sweep-run")
HOST = socket.gethostname()
PROJECTS = ["alpha", "beta", "gamma", "delta", "epsilon", "zeta"]
PREFIX = {"epsilon": "E", "alpha": "A", "beta": "B",
          "gamma": "G", "delta": "D", "zeta": "Z"}


def parse_iso(text):
    s = (text or "").strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    dt = datetime.datetime.fromisoformat(s)
    return dt if dt.tzinfo else dt.replace(tzinfo=datetime.timezone.utc)


def body_fields(body):
    fields = {}
    for line in (body or "").split("\n"):
        if line.strip() == "" and fields:
            break
        if ":" in line:
            k, v = line.split(":", 1)
            if k in ("ledger", "topic", "asked", "owner", "status", "proof", "session",
                     "host", "ask-sha", "parent", "text"):
                fields[k] = v.strip()
    return fields


class FakeState:
    def __init__(self):
        self.repos = {}
        self.seq_label = 0
        self.ticks = 0
        self.base = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)

    def repo(self, name):
        if name not in self.repos:
            self.repos[name] = {"labels": {}, "issues": {}, "next": 1}
        return self.repos[name]

    def label(self, project, name, color="#abcdef"):
        r = self.repo(project)
        if name in r["labels"]:
            return r["labels"][name]
        self.seq_label += 1
        lab = {"id": self.seq_label, "name": name, "color": color}
        r["labels"][name] = lab
        return lab

    def touch(self, iss):
        self.ticks += 1
        iss["updated_at"] = (self.base + datetime.timedelta(seconds=self.ticks)).strftime(
            "%Y-%m-%dT%H:%M:%SZ")

    def add_issue(self, project, title, body, label_names=(), state="open"):
        r = self.repo(project)
        number = r["next"]
        r["next"] += 1
        for name in label_names:
            self.label(project, name)
        iss = {"number": number, "title": title, "body": body, "state": state,
               "labels": list(label_names), "comments": []}
        self.touch(iss)
        r["issues"][number] = iss
        return iss

    def label_name_for_id(self, project, label_id):
        for name, lab in self.repo(project)["labels"].items():
            if lab["id"] == label_id:
                return name
        return None

    def issue_json(self, project, iss):
        r = self.repo(project)
        labels = [r["labels"][n] for n in iss["labels"] if n in r["labels"]]
        return {"number": iss["number"], "title": iss["title"], "body": iss["body"],
                "state": iss["state"], "labels": labels, "updated_at": iss["updated_at"],
                "comments": iss["comments"], "closed_at": iss["updated_at"] if iss["state"] == "closed" else None,
                "created_at": iss.get("created_at", iss["updated_at"])}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, obj):
        data = json.dumps(obj).encode() if obj is not None else b""
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        if data:
            self.wfile.write(data)

    def _run(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length else b""
        body = json.loads(raw) if raw else {}
        state = self.server.state
        parsed = urllib.parse.urlparse(self.path)
        parts = [p for p in parsed.path.split("/") if p]
        if parts[:2] == ["api", "v1"]:
            parts = parts[2:]
        if parts[:2] != ["repos", "fleet"] or len(parts) < 4:
            return self._send(404, {"message": "not found"})
        project, kind = parts[2], parts[3]
        repo = state.repo(project)
        if kind == "labels" and len(parts) == 4:
            if self.command == "GET":
                return self._send(200, list(repo["labels"].values()))
            if self.command == "POST":
                lab = state.label(project, body["name"], body.get("color", "#abcdef"))
                return self._send(201, lab)
        if kind != "issues":
            return self._send(404, {"message": "not found"})
        if len(parts) == 4 and self.command == "GET":
            qs = urllib.parse.parse_qs(parsed.query)
            want_state = qs.get("state", ["open"])[0]
            want_label = qs.get("labels", [None])[0]
            limit = int(qs.get("limit", ["50"])[0])
            page = int(qs.get("page", ["1"])[0])
            issues = sorted(repo["issues"].values(), key=lambda i: i["number"])
            if want_state != "all":
                issues = [i for i in issues if i["state"] == want_state]
            if want_label:
                # like Forgejo: a label the repo lacks is ignored, and no known label means no filter
                wanted = set(want_label.split(",")) & set(repo["labels"])
                if wanted:
                    issues = [i for i in issues if wanted & set(i["labels"])]
            window = issues[(page - 1) * limit: page * limit]
            return self._send(200, [state.issue_json(project, i) for i in window])
        if len(parts) == 4 and self.command == "POST":
            names = [state.label_name_for_id(project, i) for i in body.get("labels") or []]
            iss = state.add_issue(project, body["title"], body["body"],
                                  [n for n in names if n], state="open")
            return self._send(201, state.issue_json(project, iss))
        if len(parts) == 5:
            iss = repo["issues"].get(int(parts[4]))
            if iss is None:
                return self._send(404, {"message": "issue not found"})
            if self.command == "GET":
                return self._send(200, state.issue_json(project, iss))
            if self.command == "PATCH":
                for key in ("title", "body", "state"):
                    if key in body:
                        iss[key] = body[key]
                state.touch(iss)
                return self._send(200, state.issue_json(project, iss))
        if len(parts) == 6 and self.command == "PUT" and parts[5] == "labels":
            iss = repo["issues"].get(int(parts[4]))
            if iss is None:
                return self._send(404, {"message": "issue not found"})
            names = [state.label_name_for_id(project, i) for i in body.get("labels") or []]
            iss["labels"] = [n for n in names if n]
            state.touch(iss)
            return self._send(200, state.issue_json(project, iss)["labels"])
        if len(parts) == 7 and self.command == "DELETE" and parts[5] == "labels":
            iss = repo["issues"].get(int(parts[4]))
            if iss is None:
                return self._send(404, {"message": "issue not found"})
            n = state.label_name_for_id(project, int(parts[6]))
            iss["labels"] = [x for x in iss["labels"] if x != n]
            state.touch(iss)
            return self._send(204, None)
        if len(parts) == 6 and self.command == "POST" and parts[5] == "labels":
            iss = repo["issues"].get(int(parts[4]))
            if iss is None:
                return self._send(404, {"message": "issue not found"})
            for i in body.get("labels") or []:
                n = state.label_name_for_id(project, i)
                if n and n not in iss["labels"]:
                    iss["labels"].append(n)
            state.touch(iss)
            return self._send(200, state.issue_json(project, iss)["labels"])
        if len(parts) == 6 and self.command == "GET" and parts[5] == "comments":
            iss = repo["issues"].get(int(parts[4]))
            return self._send(200, [{"body": b, "user": {"login": a}} for b, a in
                                    zip(iss["comments"], iss.get("authors", []))])
        if len(parts) == 6 and self.command == "POST" and parts[5] == "comments":
            iss = repo["issues"].get(int(parts[4]))
            if iss is None:
                return self._send(404, {"message": "issue not found"})
            iss["comments"].append(body["body"])
            iss.setdefault("authors", []).append(
                "merge-judge" if self.headers.get("Authorization") == "token judge-token" else "lead-x")
            state.touch(iss)
            return self._send(201, {"id": len(iss["comments"]), "body": body["body"]})
        return self._send(404, {"message": "not found"})

    do_GET = _run
    do_POST = _run
    do_PATCH = _run
    do_PUT = _run
    do_DELETE = _run


class LedgerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.server.state = FakeState()
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:%d/api/v1" % cls.server.server_address[1]

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        self.server.state = FakeState()
        self.tmp = tempfile.mkdtemp(prefix="ledger-test-")
        self.state = os.path.join(self.tmp, "state")
        self.cfg = os.path.join(self.tmp, "cfg")
        os.makedirs(self.cfg)
        for project in PROJECTS:
            with open(os.path.join(self.cfg, "lead-%s.env" % project), "w") as fh:
                fh.write("FORGEJO_TOKEN=test-token\n")
        self.mapfile = os.path.join(self.tmp, "board-projects.tsv")
        with open(self.mapfile, "w") as fh:
            fh.write("# cwd regex -> project\n")
            fh.write("/work/alpha\talpha\n")
            fh.write("/work/private\tgamma\n")
            fh.write("/work/main\tepsilon\n")
        self.site = os.path.join(self.tmp, "ledger-site.json")
        os.environ["LEDGER_SITE"] = self.site
        with open(self.site, "w") as fh:
            json.dump({"board_url": "http://127.0.0.1:9/api/v1", "org": "fleet",
                       "projects": {p: PREFIX[p] for p in PROJECTS}, "main": "epsilon",
                       "pointer_only": ["gamma"], "primary": "host-a",
                       "home_hosts": {"user-1": "host-a", "user-2": "host-b", "user-3": "host-c",
                                      "user-4": "host-d", "user-5": "host-e"},
                       "private_dirs": r"gamma"}, fh)
        self.conf = os.path.join(self.tmp, "ledger.conf")
        self.write_conf()
        with open(os.path.join(self.cfg, "merge-judge.env"), "w") as fh:
            fh.write("FORGEJO_USER=merge-judge\nFORGEJO_TOKEN=judge-token\n")
        with open(os.path.join(self.tmp, "reviewers.conf"), "w") as fh:
            fh.write("merge-judge\n")
        trunk = os.path.join(self.tmp, "trunk")
        git = ["git", "-C", trunk, "-c", "user.name=t", "-c", "user.email=t@t"]
        subprocess.run(["git", "init", "-q", "-b", "main", trunk], check=True)
        subprocess.run(git + ["commit", "-q", "--allow-empty", "-m", "x"], check=True)
        self.sha = subprocess.run(git + ["rev-parse", "HEAD"], check=True, capture_output=True, text=True).stdout.strip()
        with open(os.path.join(self.tmp, "dod-repos.tsv"), "w") as fh:
            fh.write("".join("%s\t%s\tmain\n" % (p, trunk) for p in PROJECTS))
        self.base_url = self.base

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    # -- harness ------------------------------------------------------------

    def write_conf(self, sweep=180, stale=48, stop=3, pointer="gamma", extra=""):
        with open(self.conf, "w") as fh:
            fh.write("SWEEP_EVERY_MIN=%s\nSTALE_HOURS=%s\nSTOP_MAX_BLOCKS=%s\n"
                     "PRIMARY=host-a\nPOINTER_ONLY=%s\nIGNORE_RE=\n%s"
                     % (sweep, stale, stop, pointer, extra))

    def _env(self, board_url=None, ledger_state=None, conf=None, extra=None):
        env = dict(os.environ)
        env["BOARD_URL"] = board_url or self.base_url
        env["BOARD_CFG"] = self.cfg
        env["BOARD_MAP"] = self.mapfile
        env["BOARD_BIN"] = BOARD
        env["LEDGER_BIN"] = LEDGER
        env["LEDGER_STATE"] = ledger_state or self.state
        env["LEDGER_CONF"] = conf or self.conf
        env["LEDGER_SITE"] = self.site
        env["BOARD_STATE"] = os.path.join(self.tmp, "board-state")
        env["BOARD_REVIEWERS"] = os.path.join(self.tmp, "reviewers.conf")
        env["LEDGER_DOD_GATE"] = os.path.join(ROOT, "dod-gate")
        env["LEDGER_DOD_REPOS"] = os.path.join(self.tmp, "dod-repos.tsv")
        env["CLAUDE_CODE_SESSION_ID"] = "worker"
        for key in ("LEDGER_NOW", "CLAUDE_CODE_ENTRYPOINT", "LEDGER_LOG_SDK"):
            env.pop(key, None)
        if extra:
            env.update(extra)
        return env

    def run_ledger(self, *args, **kw):
        stdin = kw.pop("stdin", None)
        env = self._env(**kw)
        return subprocess.run([sys.executable, LEDGER, *args], input=stdin,
                              capture_output=True, text=True, env=env, cwd=ROOT)

    def run_hook(self, event, payload, **kw):
        env = self._env(**kw)
        stdin = json.dumps(payload) if payload is not None else ""
        return subprocess.run([HOOK, event], input=stdin, capture_output=True, text=True,
                              env=env, cwd=ROOT)

    def wait_idle(self, timeout=4.0):
        path = os.path.join(self.state, "sync.lock")
        end = time.time() + timeout
        while time.time() < end:
            if not os.path.exists(path):
                return True
            fh = open(path, "a+")
            try:
                fcntl.flock(fh, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(fh, fcntl.LOCK_UN)
                fh.close()
                return True
            except OSError:
                fh.close()
                time.sleep(0.05)
        return False

    def settle(self, project, want=1, timeout=8.0):
        """Wait for the hook's detached sync to file the ask; force a sync if it does not."""
        end = time.time() + timeout
        while time.time() < end:
            if self.count_asks(project) >= want:
                self.wait_idle(2.0)
                return
            time.sleep(0.05)
        self.wait_idle(2.0)
        self.run_ledger("sync", "--project", project)
        end = time.time() + 2
        while time.time() < end and self.count_asks(project) < want:
            time.sleep(0.05)

    # -- board inspection ---------------------------------------------------

    def repo(self, project):
        return self.server.state.repos.get(project, {"labels": {}, "issues": {}})

    def find(self, project, number):
        return self.repo(project)["issues"].get(number)

    def label_names(self, project, issue):
        names = [self.server.state.repo(project)["labels"][n]["name"]
                 for n in issue["labels"] if n in self.server.state.repo(project)["labels"]]
        return names

    def issues(self, project, label=None, state="all"):
        out = [i for i in self.repo(project)["issues"].values()
               if not label or label in i["labels"]]
        if state != "all":
            out = [i for i in out if i["state"] == state]
        return sorted(out, key=lambda i: i["number"])

    def ask_issues(self, project, state="all"):
        return self.issues(project, label="ledger/ask", state=state)

    def count_asks(self, project):
        return len(self.ask_issues(project))

    def find_title(self, project, title):
        return [i for i in self.issues(project) if i["title"] == title]

    def set_body_field(self, project, number, key, value):
        iss = self.find(project, number)
        lines = iss["body"].split("\n")
        for i, line in enumerate(lines[:12]):
            if line.startswith(key + ":"):
                lines[i] = "%s: %s" % (key, value)
                break
        iss["body"] = "\n".join(lines)
        self.server.state.touch(iss)

    def set_issue_state(self, project, number, state):
        iss = self.find(project, number)
        iss["state"] = state
        self.server.state.touch(iss)

    def add_label(self, project, number, name):
        self.server.state.label(project, name)
        iss = self.find(project, number)
        if name not in iss["labels"]:
            iss["labels"].append(name)
        self.server.state.touch(iss)

    def closed_url(self):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        return "http://127.0.0.1:%d/api/v1" % port

    # -- helpers ------------------------------------------------------------

    def review(self, aid, ok=True, sid="other", **kw):
        r = self.run_ledger("close", aid, "--as-reviewer", extra={"CLAUDE_CODE_SESSION_ID": sid}, **kw)
        self.assertEqual(r.returncode, 0 if ok else 2, r.stdout + r.stderr)
        return r

    def log_ask(self, session, cwd, prompt):
        return self.run_ledger("log", stdin=json.dumps(
            {"session_id": session, "cwd": cwd, "prompt": prompt}))

    # ======================================================================
    # (+) log -> sync -> close -> stop
    # ======================================================================
    def test_log_sync_file_close_then_stop_is_clear(self):
        sid = "sess-1"
        r = self.run_hook("UserPromptSubmit",
                          {"session_id": sid, "cwd": "/work/alpha", "prompt": "please paint the door"})
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout, "")
        self.settle("alpha", 1)
        asks = self.ask_issues("alpha")
        self.assertEqual(len(asks), 1)
        iss = asks[0]
        self.assertEqual(iss["number"], 1)
        self.assertIn("ledger/ask", self.label_names("alpha", iss))
        fields = body_fields(iss["body"])
        self.assertEqual(fields["ledger"], "ask")
        self.assertEqual(fields["status"], "open")
        self.assertEqual(fields["topic"], "")
        self.assertIn("> please paint the door", iss["body"])
        sha = self.sha
        r = self.run_ledger("close", "A-1", "--proof", sha)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("offered A-1 (done)", r.stdout)
        self.assertEqual(self.find("alpha", 1)["state"], "open")
        self.assertEqual(body_fields(self.find("alpha", 1)["body"])["status"], "review")
        self.review("A-1")
        iss = self.find("alpha", 1)
        self.assertEqual(iss["state"], "closed")
        self.assertEqual(body_fields(iss["body"])["status"], "done")
        self.assertEqual(body_fields(iss["body"])["proof"], sha)
        self.assertIn("ledger: done proof: %s\nreviewed: session other" % sha, iss["comments"])
        r = self.run_hook("Stop", {"session_id": sid, "stop_hook_active": False, "cwd": "/work/alpha"})
        self.assertEqual(r.returncode, 0)
        self.assertEqual(r.stdout, "")

    # ======================================================================
    # (+) SessionStart prints exactly one line
    # ======================================================================
    def test_session_start_prints_one_open_line(self):
        sid = "sess-1"
        # a plain board ticket already in the repo is never counted as an ask, even before the
        # ledger labels exist (Forgejo then ignores the labels= filter; seen live 2026-12-11)
        self.server.state.add_issue("alpha", "plain ticket", "type: story", ["status/doing"])
        r = self.run_hook("SessionStart", {"session_id": sid, "cwd": "/work/alpha"})
        self.assertEqual(r.stdout, "0 open\n")
        self.run_hook("UserPromptSubmit",
                      {"session_id": sid, "cwd": "/work/alpha", "prompt": "close the window"})
        self.settle("alpha", 1)
        self.wait_idle()
        r = self.run_hook("SessionStart", {"session_id": sid, "cwd": "/work/alpha"})
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout, "1 open: A-2\n")

    # ======================================================================
    # (-) Stop blocks on an unproven ask of this session
    # ======================================================================
    def test_stop_blocks_unproven_ask(self):
        sid = "sess-1"
        self.run_hook("UserPromptSubmit",
                      {"session_id": sid, "cwd": "/work/alpha", "prompt": "needs a proof"})
        self.settle("alpha", 1)
        self.wait_idle()
        r = self.run_hook("Stop", {"session_id": sid, "stop_hook_active": False, "cwd": "/work/alpha"})
        self.assertEqual(r.returncode, 0, r.stderr)
        obj = json.loads(r.stdout)
        self.assertEqual(obj["decision"], "block")
        self.assertTrue(obj["reason"].startswith(
            "ledger: close refused: 1 ask(s) without proof:"), obj["reason"])
        self.assertIn("A-1", obj["reason"])

    # ======================================================================
    # (-) close refuses junk proof and writes nothing
    # ======================================================================
    def test_open_in_a_shell_uses_the_shell_cwd(self):
        d = os.path.join(self.tmp, "work", "alpha")
        os.makedirs(d)
        with open(self.mapfile, "a") as fh:
            fh.write(d + "\talpha\n")
        r = subprocess.run([sys.executable, LEDGER, "open"], cwd=d, env=self._env(), stdin=subprocess.DEVNULL,
                           capture_output=True, text=True, timeout=30)
        self.assertEqual((r.returncode, r.stdout), (0, "0 open\n"), r.stderr)

    def test_close_refuses_junk_proof(self):
        for bad in ("done", "fixed it"):
            r = self.run_ledger("close", "A-1", "--proof", bad)
            self.assertEqual(r.returncode, 2, (bad, r.stdout, r.stderr))
            self.assertIn("ledger: proof refused", r.stderr)
        self.assertFalse(os.path.exists(os.path.join(self.state, "closes.jsonl")))

    # ======================================================================
    # (-) sweep: NO-TOPIC and NO-PROOF
    # ======================================================================
    def test_sweep_no_topic_and_no_proof(self):
        tid = self.run_ledger("topic", "T1", "--project", "alpha").stdout.strip()
        self.assertEqual(tid, "A-1")
        a2 = self.run_ledger("add", "ask one", "--topic", tid, "--project", "alpha").stdout.strip()
        a3 = self.run_ledger("add", "ask two", "--topic", tid, "--project", "alpha").stdout.strip()
        self.assertEqual((a2, a3), ("A-2", "A-3"))
        self.set_body_field("alpha", 2, "topic", "")
        self.set_issue_state("alpha", 3, "closed")
        r = self.run_ledger("sweep", "--project", "alpha")
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn("A-2 NO-TOPIC", r.stdout)
        self.assertIn("A-3 NO-PROOF", r.stdout)
        self.assertIn("ledger/refused", self.label_names("alpha", self.find("alpha", 2)))
        self.assertIn("ledger/refused", self.label_names("alpha", self.find("alpha", 3)))
        self.assertEqual(self.find("alpha", 3)["state"], "open")
        self.assertEqual(body_fields(self.find("alpha", 3)["body"])["status"], "open")
        self.assertIn("ledger sweep: refused, no topic", self.find("alpha", 2)["comments"])

    # ======================================================================
    # (edge) a closed no-topic ask is reported once, then not on every sweep
    # ======================================================================
    def test_sweep_closed_no_topic_reported_once(self):
        tid = self.run_ledger("topic", "T1", "--project", "alpha").stdout.strip()
        aid = self.run_ledger("add", "old ask", "--topic", tid, "--project", "alpha").stdout.strip()
        self.assertEqual(self.run_ledger("close", aid, "--proof", self.sha).returncode, 0)
        self.review(aid)
        self.set_body_field("alpha", 2, "topic", "")
        self.add_label("alpha", 2, "ledger/refused")  # refused by a sweep before ledger/no-topic existed
        r = self.run_ledger("sweep", "--project", "alpha")
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn("A-2 NO-TOPIC", r.stdout)
        self.assertEqual(str(self.find("alpha", 2)["comments"]).count("refused, no topic"), 0)  # legacy: no 2nd comment
        for _ in range(2):  # stays clean: no clean/NO-TOPIC flip-flop
            r = self.run_ledger("sweep", "--project", "alpha")
            self.assertEqual((r.returncode, r.stdout), (0, ""), r.stdout + r.stderr)
            names = self.label_names("alpha", self.find("alpha", 2))
            self.assertIn("ledger/refused", names)
            self.assertIn("ledger/no-topic", names)
        self.assertEqual(self.find("alpha", 2)["state"], "closed")

    def test_sweep_failed_save_leaves_marker_off(self):
        tid = self.run_ledger("topic", "T1", "--project", "alpha").stdout.strip()
        aid = self.run_ledger("add", "old ask", "--topic", tid, "--project", "alpha").stdout.strip()
        self.assertEqual(self.run_ledger("close", aid, "--proof", self.sha).returncode, 0)
        self.review(aid)
        self.set_body_field("alpha", 2, "topic", "")
        os.makedirs(os.path.join(self.state, "sweep-last.txt"), exist_ok=True)  # the save fails
        r = self.run_ledger("sweep", "--project", "alpha")
        self.assertIn("A-2 NO-TOPIC", r.stdout)
        self.assertNotIn("ledger/no-topic", self.label_names("alpha", self.find("alpha", 2)))
        os.rmdir(os.path.join(self.state, "sweep-last.txt"))
        r = self.run_ledger("sweep", "--project", "alpha")  # reported again, then marked
        self.assertIn("A-2 NO-TOPIC", r.stdout)
        self.assertIn("ledger/no-topic", self.label_names("alpha", self.find("alpha", 2)))

    def test_sweep_open_no_topic_reported_every_time(self):
        tid = self.run_ledger("topic", "T1", "--project", "alpha").stdout.strip()
        self.run_ledger("add", "ask", "--topic", tid, "--project", "alpha")
        self.set_body_field("alpha", 2, "topic", "")
        for _ in range(2):
            r = self.run_ledger("sweep", "--project", "alpha")
            self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
            self.assertIn("A-2 NO-TOPIC", r.stdout)
        self.assertEqual(str(self.find("alpha", 2)["comments"]).count("refused, no topic"), 1)  # fresh: exactly one

    def test_sweep_closed_no_topic_bad_proof_still_no_proof(self):
        tid = self.run_ledger("topic", "T1", "--project", "alpha").stdout.strip()
        self.run_ledger("add", "ask", "--topic", tid, "--project", "alpha")
        self.set_body_field("alpha", 2, "topic", "")
        self.set_issue_state("alpha", 2, "closed")
        self.add_label("alpha", 2, "ledger/no-topic")
        r = self.run_ledger("sweep", "--project", "alpha")
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn("A-2 NO-PROOF", r.stdout)
        self.assertEqual(self.find("alpha", 2)["state"], "open")

    def test_sweep_topic_fixed_drops_no_topic_label(self):
        tid = self.run_ledger("topic", "T1", "--project", "alpha").stdout.strip()
        aid = self.run_ledger("add", "ask", "--topic", tid, "--project", "alpha").stdout.strip()
        self.assertEqual(self.run_ledger("close", aid, "--proof", self.sha).returncode, 0)
        self.review(aid)
        self.add_label("alpha", 2, "ledger/refused")
        self.add_label("alpha", 2, "ledger/no-topic")
        r = self.run_ledger("sweep", "--project", "alpha")
        self.assertEqual((r.returncode, r.stdout), (0, ""), r.stdout + r.stderr)
        names = self.label_names("alpha", self.find("alpha", 2))
        self.assertNotIn("ledger/no-topic", names)
        self.assertNotIn("ledger/refused", names)

    # ======================================================================
    # (+) sweep clean and a fixed ask loses ledger/refused
    # ======================================================================
    def test_sweep_clean_writes_sweep_ok_and_clears_refused(self):
        tid = self.run_ledger("topic", "T1", "--project", "alpha").stdout.strip()
        aid = self.run_ledger("add", "do it", "--topic", tid, "--project", "alpha").stdout.strip()
        r = self.run_ledger("close", aid, "--proof", self.sha)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.add_label("alpha", int(aid.split("-")[1]), "ledger/refused")
        r = self.run_ledger("sweep", "--project", "alpha")
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(r.stdout, "")
        self.assertNotIn("ledger/refused", self.label_names("alpha", self.find("alpha", 2)))
        self.assertTrue(os.path.exists(os.path.join(self.state, "sweep-ok")))

    # ======================================================================
    # (edge) board unreachable
    # ======================================================================
    def test_board_unreachable_cached_line_stop_blocks_and_queued_close(self):
        sid = "sess-1"
        self.run_hook("UserPromptSubmit",
                      {"session_id": sid, "cwd": "/work/alpha", "prompt": "first ask"})
        self.settle("alpha", 1)
        self.wait_idle()
        dead = self.closed_url()
        t0 = time.time()
        r = self.run_hook("SessionStart", {"session_id": sid, "cwd": "/work/alpha"}, board_url=dead)
        elapsed = time.time() - t0
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertLess(elapsed, 8.0)
        self.assertTrue(r.stdout.startswith("1 open: A-1"), r.stdout)
        self.assertIn("(board unreachable, cache", r.stdout)

        r = self.run_hook("Stop", {"session_id": sid, "stop_hook_active": False, "cwd": "/work/alpha"},
                          board_url=dead)
        self.assertEqual(json.loads(r.stdout)["decision"], "block")

        prompt2 = "second ask"
        self.run_hook("UserPromptSubmit",
                      {"session_id": "sess-2", "cwd": "/work/alpha", "prompt": prompt2}, board_url=dead)
        sha = hashlib.sha256(prompt2.encode()).hexdigest()
        r = self.run_ledger("close", sha[:8], "--proof", self.sha, board_url=dead)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("queued: board unreachable", r.stdout)

        self.wait_idle(2.0)
        r = self.run_ledger("sync", "--project", "alpha")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.settle("alpha", 2)
        iss = self.find("alpha", 2)
        self.assertIsNotNone(iss)
        self.assertEqual(body_fields(iss["body"])["status"], "review")
        self.assertEqual(body_fields(iss["body"])["proof"], self.sha)

    def test_close_takes_the_ask_ref_the_stop_message_prints(self):
        # Stop says "ledger close ask:<sha8>"; that exact ref must close the ask
        dead = self.closed_url()
        prompt = "unsynced ask"
        self.run_hook("UserPromptSubmit",
                      {"session_id": "sess-9", "cwd": "/work/alpha", "prompt": prompt}, board_url=dead)
        r = self.run_hook("Stop", {"session_id": "sess-9", "stop_hook_active": False, "cwd": "/work/alpha"},
                          board_url=dead)
        reason = json.loads(r.stdout)["reason"]
        ref = "ask:" + hashlib.sha256(prompt.encode()).hexdigest()[:8]
        self.assertIn(ref, reason)
        r = self.run_ledger("close", ref, "--proof", self.sha, board_url=dead)
        self.assertEqual(r.returncode, 0, r.stderr)
        r = self.run_hook("Stop", {"session_id": "sess-9", "stop_hook_active": False, "cwd": "/work/alpha"},
                          board_url=dead)
        self.assertNotIn("block", r.stdout)

    # ======================================================================
    # (edge) sub-topic and BAD-PARENT
    # ======================================================================
    def test_subtopic_and_bad_parent(self):
        a = self.run_ledger("topic", "A", "--project", "alpha").stdout.strip()
        b = self.run_ledger("topic", "B", "--parent", a, "--project", "alpha").stdout.strip()
        self.assertEqual((a, b), ("A-1", "A-2"))
        self.assertEqual(body_fields(self.find("alpha", 2)["body"])["parent"], a)
        r = self.run_ledger("topic", "E", "--parent", "A-99", "--project", "alpha")
        self.assertEqual(r.returncode, 2)
        self.assertIn("ledger: no parent topic A-99", r.stderr)
        self.set_body_field("alpha", 2, "parent", "A-99")
        r = self.run_ledger("sweep", "--project", "alpha")
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn("A-2 BAD-PARENT A-99", r.stdout)

    # ======================================================================
    # (edge) STALE
    # ======================================================================
    def test_stale_topic_window(self):
        # Escalation has its own tests; keep it out of the STALE window here.
        self.write_conf(extra="ESCALATE_HOURS=1000\n")
        tid = self.run_ledger("topic", "T", "--project", "alpha").stdout.strip()
        self.run_ledger("add", "work", "--topic", tid, "--project", "alpha")
        base = parse_iso(self.find("alpha", 1)["updated_at"])
        stale_now = (base + datetime.timedelta(hours=49)).strftime("%Y-%m-%dT%H:%M:%SZ")
        r = self.run_ledger("sweep", "--project", "alpha", extra={"LEDGER_NOW": stale_now})
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn("A-1 STALE", r.stdout)
        fresh_now = (base + datetime.timedelta(hours=47)).strftime("%Y-%m-%dT%H:%M:%SZ")
        r = self.run_ledger("sweep", "--project", "alpha", extra={"LEDGER_NOW": fresh_now})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertNotIn("STALE", r.stdout)

    # ======================================================================
    # (edge) stop cap
    # ======================================================================
    def test_stop_cap_allows_after_max_blocks(self):
        self.write_conf(stop=2)
        sid = "sess-1"
        self.run_hook("UserPromptSubmit",
                      {"session_id": sid, "cwd": "/work/alpha", "prompt": "still unproven"})
        self.settle("alpha", 1)
        self.wait_idle()
        first = self.run_hook("Stop", {"session_id": sid, "stop_hook_active": False, "cwd": "/work/alpha"})
        second = self.run_hook("Stop", {"session_id": sid, "stop_hook_active": False, "cwd": "/work/alpha"})
        self.assertEqual(json.loads(first.stdout)["decision"], "block")
        self.assertEqual(json.loads(second.stdout)["decision"], "block")
        third = self.run_hook("Stop", {"session_id": sid, "stop_hook_active": True, "cwd": "/work/alpha"})
        self.assertEqual(third.returncode, 0)
        self.assertEqual(third.stdout, "")
        with open(os.path.join(self.state, "flags.jsonl")) as fh:
            flags = [json.loads(l) for l in fh if l.strip()]
        self.assertTrue(any(f["kind"] == "stop-cap" for f in flags), flags)

    # ======================================================================
    # (edge) owner-ask filter and POINTER_ONLY
    # ======================================================================
    def test_filter_and_pointer_only(self):
        for prompt in ("<task-notification>x", "New fleet work is queued for you",
                       "coord: new message(s) for your role",
                       # a subagent hand-back is not an owner ask
                       '<agent-message from="worker">done</agent-message>'):
            self.log_ask("s", "/work/alpha", prompt)
        self.assertEqual(self.read_spool(), [])
        self.run_hook("UserPromptSubmit",
                      {"session_id": "s", "cwd": "/work/private", "prompt": "private ask text"})
        self.settle("gamma", 1)
        iss = self.ask_issues("gamma")[0]
        self.assertNotIn("\n> ", "\n" + iss["body"])
        self.assertIn("text: local spool", iss["body"])
        self.assertIn("ask-sha", iss["body"])
        self.assertNotIn("private ask text", iss["title"] + iss["body"])

    def read_spool(self):
        path = os.path.join(self.state, "spool.jsonl")
        if not os.path.exists(path):
            return []
        with open(path) as fh:
            return [json.loads(l) for l in fh if l.strip()]

    # ======================================================================
    # (-) a subagent hand-back is not the owner's ask
    # ======================================================================
    def test_agent_message_is_not_an_ask(self):
        self.run_hook("UserPromptSubmit",
                      {"session_id": "s-agent", "cwd": "/work/alpha",
                       "prompt": '<agent-message from="abc">\n[Subagent hand-back] report text'})
        self.run_hook("UserPromptSubmit",
                      {"session_id": "s-agent", "cwd": "/work/alpha",
                       "prompt": "real owner ask"})
        self.settle("alpha", 1)
        self.wait_idle()
        self.assertEqual(self.count_asks("alpha"), 1)
        self.assertFalse(any(str(r.get("text", "")).startswith("<agent-message")
                             for r in self.read_spool()))

    # ======================================================================
    # (-) `ledger open` does not hang on a pipe whose writer never closes
    # ======================================================================
    def test_open_does_not_hang_on_an_open_pipe(self):
        d = os.path.join(self.tmp, "work", "alpha")
        os.makedirs(d)
        with open(self.mapfile, "a") as fh:
            fh.write(d + "\talpha\n")
        env = self._env(extra={"LEDGER_STDIN_TIMEOUT": "1"})
        proc = subprocess.Popen([sys.executable, LEDGER, "open"], cwd=d, env=env,
                                stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True)
        t0 = time.time()
        try:
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                pass
            elapsed = time.time() - t0
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()
        out = proc.stdout.read()
        err = proc.stderr.read()
        proc.stdout.close()
        proc.stderr.close()
        proc.stdin.close()
        self.assertEqual(proc.returncode, 0, err)
        self.assertEqual(out, "0 open\n")
        self.assertLess(elapsed, 10)

    # ======================================================================
    # (edge) --report
    # ======================================================================
    def test_report_one_ticket_one_comment_then_closed(self):
        tid = self.run_ledger("topic", "T", "--project", "alpha").stdout.strip()
        aid = self.run_ledger("add", "no topic ask", "--topic", tid,
                              "--project", "alpha").stdout.strip()
        self.set_body_field("alpha", int(aid.split("-")[1]), "topic", "")
        r1 = self.run_ledger("sweep", "--project", "alpha", "--report")
        self.assertEqual(r1.returncode, 1, r1.stdout + r1.stderr)
        tickets = self.find_title("alpha", "ledger sweep failures")
        self.assertEqual(len(tickets), 1)
        r2 = self.run_ledger("sweep", "--project", "alpha", "--report")
        self.assertEqual(r2.returncode, 1, r2.stdout + r2.stderr)
        tickets = self.find_title("alpha", "ledger sweep failures")
        self.assertEqual(len(tickets), 1)
        self.assertEqual(len(tickets[0]["comments"]), 1)
        self.set_body_field("alpha", int(aid.split("-")[1]), "topic", tid)
        r3 = self.run_ledger("sweep", "--project", "alpha", "--report")
        self.assertEqual(r3.returncode, 0, r3.stdout + r3.stderr)
        ticket = self.find_title("alpha", "ledger sweep failures")[0]
        self.assertEqual(ticket["state"], "closed")
        self.assertIn("ledger sweep: clean", ticket["comments"])

    # ======================================================================
    # ledger-sweep-run standby failover
    # ======================================================================
    @unittest.skipUnless(os.path.exists(RUNNER), "not part of the plugin")
    def test_sweep_run_standby_failover(self):
        marker = os.path.join(self.tmp, "swept")
        stub_ledger = os.path.join(self.tmp, "ledger-stub")
        with open(stub_ledger, "w") as fh:
            fh.write("#!/usr/bin/env python3\nopen(%r, 'a').write('SWEPT\\n')\nprint('SWEPT')\n"
                     % marker)
        ssh_fresh = os.path.join(self.tmp, "ssh-fresh")
        with open(ssh_fresh, "w") as fh:
            fh.write("#!/bin/sh\ndate +%s\n")
        ssh_none = os.path.join(self.tmp, "ssh-none")
        with open(ssh_none, "w") as fh:
            fh.write("#!/bin/sh\nexit 0\n")
        for path in (stub_ledger, ssh_fresh, ssh_none):
            os.chmod(path, 0o755)

        env = self._env(extra={"LEDGER_SSH": ssh_fresh, "LEDGER_BIN": stub_ledger})
        r = subprocess.run(["bash", RUNNER, "standby"], capture_output=True, text=True, env=env)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(r.stdout, "")
        self.assertFalse(os.path.exists(marker))

        env = self._env(extra={"LEDGER_SSH": ssh_none, "LEDGER_BIN": stub_ledger})
        r = subprocess.run(["bash", RUNNER, "standby"], capture_output=True, text=True, env=env)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("standby on", r.stdout)
        self.assertIn("SWEPT", r.stdout)


    # ======================================================================
    # open asks reach the lead, flags reach FLAGS.md, script prompts are not asks
    # ======================================================================
    def board_labels(self, project):
        for name in ("status/ready", "type/defect", "prio/p0", "from/" + project):
            self.server.state.label(project, name)

    def escalations(self, project, state="all"):
        return self.issues(project, label="ledger/escalation", state=state)

    def test_script_prompts_are_not_asks(self):
        for prompt in ("Resume alpha thread night lead on host-a. Read memory "
                       "project_alpha-lead_handoff_20260102.md first. Verified: x",
                       "CAP SPENT: alpha, no Claude building until the reset\nResume alpha thread "
                       "night lead on host-a. Read memory project_alpha-lead_handoff_20260102.md",
                       "Resume night-job (NIGHT-JOB-01). Read memory "
                       "project_night-job_handoff_20260102.md first, then x",
                       "CAP SPENT: alpha, no Claude building until the reset",
                       "You are the ONE Fable session fleet-wide, run by some.service",
                       "Restarted by systemd on host-b at 01-02 10:00. You are the single alpha lead (x)"):
            self.log_ask("s", "/work/alpha", prompt)
        self.assertEqual(self.read_spool(), [])
        self.log_ask("s", "/work/alpha", "Resume the second job now, then the third")
        self.assertEqual(len(self.read_spool()), 1)

    def test_wrapped_relay_is_not_an_ask_but_owner_words_are(self):
        """Coordinator notes were once logged as owner asks."""
        wrap, end = '<project_claude_message session="session_01X" thread_id="cmsg_01Y">', "</project_claude_message>"
        note = '<relay from="coordinator" session="session_01X">\n  <note>land it</note>\n</relay>'
        cited = note.replace("</relay>", '<cited message="cmsg_01Z" author="user">Why is it green?</cited></relay>')
        for prompt in (wrap + "\n" + note + "\n" + end + "\n", wrap + note + end, note,
                       wrap + note.replace("land it", '<cited author="claude">x</cited>') + end):
            self.log_ask("s", "/work/alpha", prompt)
        self.assertEqual(self.read_spool(), [])
        def one(n):
            return cited.replace("cmsg_01Z", "cmsg_%d" % n)
        cases = ((wrap + " paint the door " + end, wrap + " paint the door " + end),
                 ("what does " + wrap + note + end + " mean?", "what does " + wrap + note + end + " mean?"),
                 (wrap + "\n" + one(1) + "\n" + end, "Why is it green?"), (one(2), "Why is it green?"),
                 (wrap + note + end + "\nand paint the door", "and paint the door"),
                 (wrap + note + end + " no " + end, "no " + end),
                 (note + "\nand close the gate", "and close the gate"),
                 (wrap + note + end + "\n" + wrap + one(3) + end, "Why is it green?"),
                 (one(4).replace('"user"', "'user'"), "Why is it green?"))
        for n, (prompt, words) in enumerate(cases, 1):
            self.log_ask("s", "/work/alpha", prompt)
            rows = self.read_spool()
            self.assertEqual((len(rows), rows[-1]["text"].strip()), (n, words.strip()), prompt)

    # ======================================================================
    # project chats
    # ======================================================================
    RELAY = ("A message from this project\u2019s coordinator session \u2014 not your user.\n\n<coordinator-relay>\n"
             '<relay from="coordinator" session="s" current-time="2026-01-02T03:04:52Z">\n'
             '  <cited id="cmsg_A" author="coordinator" at="2026-01-02T03:04:13Z">\n  May I?\n  </cited>\n'
             '  <cited id="cmsg_B" author="user" name="x" at="2026-01-02T03:04:48Z" where="timeline">\n'
             "      salt &amp; pepper\n  </cited>\n  <note>do it</note>\n</relay>\n</coordinator-relay>")
    WAKE = ('<wake reason="mention" current-time="2026-01-03T14:43:35Z">\n<project id="c"><message trigger="true" from="human" '
            'trust="principal" id="cmsg_W" sent-at="2026-01-03T14:41:50Z">land it</message>'
            '<message from="agent" trust="relay" id="cmsg_X">done</message></project>\n</wake>')

    def test_owner_words_in_a_project_chat_are_asks_in_an_sdk_session_too(self):
        sdk = {"CLAUDE_CODE_ENTRYPOINT": "sdk-cli"}
        for prompt in (self.RELAY, self.WAKE, "a scripted prompt", self.RELAY.replace('author="user"', 'author="claude"')):
            self.run_ledger("log", stdin=json.dumps({"session_id": "s", "cwd": "/work/alpha", "prompt": prompt}), extra=sdk)
        rows = self.read_spool()
        self.assertEqual([(r["source"], r["asked"], r["text"]) for r in rows],
                         [("cmsg_B", "2026-01-02T03:04:48Z", "salt & pepper"), ("cmsg_W", "2026-01-03T14:41:50Z", "land it")])
        self.run_ledger("sync", "--project", "alpha")
        self.assertEqual(self.count_asks("alpha"), 2)
        self.assertIn("source: cmsg_B", self.ask_issues("alpha")[0]["body"])
        self.assertIn("asked: 2026-01-02T03:04:48Z", self.ask_issues("alpha")[0]["body"])
        r = self.run_hook("Stop", {"session_id": "s", "stop_hook_active": False, "cwd": "/work/alpha"})
        self.assertEqual(r.stdout, "")  # the lead's work: it goes to a ticket, this session is not held

    def test_a_quoted_relay_in_a_report_is_not_the_owner(self):
        self.run_ledger("log", stdin=json.dumps({"session_id": "s", "cwd": "/work/alpha", "prompt": "<task-notification>" + self.RELAY}))
        self.run_ledger("log", stdin=json.dumps({"session_id": "s", "cwd": "/work/alpha", "prompt": "report:\n" + self.RELAY}),
                        extra={"CLAUDE_CODE_ENTRYPOINT": "sdk-cli"})
        self.assertEqual(self.read_spool(), [])

    def test_same_message_on_two_hosts_or_filed_by_hand_is_one_ask(self):
        self.log_ask("s", "/work/alpha", self.RELAY)
        self.log_ask("s2", "/work/alpha", self.RELAY)
        self.assertEqual(len(self.read_spool()), 1)
        first = self.run_ledger("add", 'Owner (cmsg_B): "salt it"', "--project", "alpha").stdout.strip()
        self.run_ledger("sync", "--project", "alpha")
        self.run_ledger("sync", "--project", "alpha", ledger_state=os.path.join(self.tmp, "other-host"))
        again = self.run_ledger("add", "x", "--project", "alpha", "--source", "cmsg_B").stdout.strip()
        self.assertEqual((self.count_asks("alpha"), again), (1, first))
        self.run_ledger("add", "x", "--project", "alpha", "--source", "cmsg_BB")
        self.assertEqual(self.count_asks("alpha"), 2)

    def test_unknown_folder_is_kept_and_flagged_and_a_worktree_is_its_repo(self):
        self.log_ask("s", "/nowhere/known", "ask from an unknown folder")
        self.assertEqual(self.read_spool()[-1]["project"], "epsilon")
        with open(os.path.join(self.tmp, "state", "flags.jsonl")) as fh:
            self.assertIn("unmapped-folder", fh.read())
        with open(self.mapfile, "a") as fh:
            fh.write(re.escape(os.path.join(self.tmp, "trunk")) + "$\tbeta\n")
        wt = os.path.join(self.tmp, "wt")
        subprocess.run(["git", "-C", os.path.join(self.tmp, "trunk"), "worktree", "add", "-q", wt], check=True)
        self.log_ask("s", wt, "ask from a worktree")
        self.assertEqual(self.read_spool()[-1]["project"], "beta")

    # ======================================================================
    # proof
    # ======================================================================
    def new_ask(self, project="alpha", words="do it", **kw):
        return self.run_ledger("add", words, "--project", project, **kw).stdout.strip()

    def test_uncheckable_proof_is_refused(self):
        aid = self.new_ask()
        for bad in ("log: trust me, it works", "deadbeef1", "/etc/passwd", "/home/%s/no-such-file" % os.environ.get("USER", "x"), "done",
                    "alpha#999", "alpha#1"):
            r = self.run_ledger("close", aid, "--proof", bad)
            self.assertEqual(r.returncode, 2, (bad, r.stdout, r.stderr))
        self.assertEqual(body_fields(self.find("alpha", 1)["body"])["status"], "open")

    def test_the_doer_cannot_close_it_another_session_can(self):
        aid = self.new_ask()
        self.review(aid, ok=False)  # nothing offered yet
        self.assertEqual(self.run_ledger("close", aid, "--proof", "answered: in the chat, cmsg_9").returncode, 0)
        for sid in ("worker", ""):
            self.assertIn("whoever did the work", self.review(aid, ok=False, sid=sid).stderr)
        self.assertEqual(self.find("alpha", 1)["state"], "open")
        self.assertIn(aid, self.run_ledger("review", "--project", "alpha").stdout)
        self.review(aid)
        self.assertEqual(self.find("alpha", 1)["state"], "closed")
        os.remove(os.path.join(self.cfg, "merge-judge.env"))
        b = self.new_ask(words="other")
        self.run_ledger("close", b, "--proof", self.sha)
        self.assertIn("not on this host", self.review(b, ok=False).stderr)

    def test_a_ticket_its_reviewer_closed_closes_the_ask_and_another_does_not(self):
        aid = self.new_ask()
        t = self.server.state.add_issue("alpha", "work", "status: doing", [])
        proof = "alpha#%d" % t["number"]
        self.assertEqual(self.run_ledger("close", aid, "--proof", proof).returncode, 2)  # still open
        self.set_issue_state("alpha", t["number"], "closed")
        t["comments"], t["authors"] = ["done: x"], ["lead-x"]
        self.assertEqual(self.run_ledger("close", aid, "--proof", proof).returncode, 2)  # closed by its builder
        t["authors"] = ["merge-judge"]
        self.assertIn("offered " + aid, self.run_ledger("close", aid, "--proof", proof).stdout)  # it says nothing of this ask
        t["comments"], t["authors"] = ["done: x", "this is about " + aid], ["merge-judge", "lead-alpha"]
        self.assertIn("offered " + aid, self.run_ledger("close", aid, "--proof", proof).stdout)  # named only after the close
        t["comments"], t["authors"] = ["for " + aid + "1", "done: x"], ["lead-alpha", "merge-judge"]
        self.assertIn("offered " + aid, self.run_ledger("close", aid, "--proof", proof).stdout)  # another id
        self.assertEqual(self.find("alpha", 1)["state"], "open")
        t["comments"], t["authors"] = ["for " + aid, "done: x"], ["lead-alpha", "merge-judge"]
        self.assertIn("closed " + aid, self.run_ledger("close", aid, "--proof", proof).stdout)
        self.assertEqual(self.find("alpha", 1)["state"], "closed")

    def judged(self, *names, state="closed"):
        t = self.server.state.add_issue("alpha", "work", "status: done", [], state=state)
        t["comments"], t["authors"] = ["for " + n for n in names] + ["done: x"], ["lead-alpha"] * len(names) + ["merge-judge"]
        return "alpha#%d" % t["number"]

    def test_a_reopened_ask_is_not_closed_again_by_the_same_ticket(self):
        aid = self.new_ask()
        proof = self.judged(aid)
        self.assertIn("closed", self.run_ledger("close", aid, "--proof", proof).stdout)
        self.run_ledger("reopen", aid, "--why", "only half of it")
        self.assertIn("offered", self.run_ledger("close", aid, "--proof", proof).stdout)
        self.run_ledger("escalate", "--project", "alpha")
        self.assertEqual(self.find("alpha", 1)["state"], "open")

    def test_an_ask_over_two_tickets_waits_for_both(self):
        one, two = self.judged("A-3"), self.judged("A-3", state="open")
        aid = self.new_ask(words="do it all, tickets %s and %s" % (one, two))
        self.assertEqual(aid, "A-3")
        self.assertIn("offered", self.run_ledger("close", aid, "--proof", one).stdout)
        self.set_issue_state("alpha", 2, "closed")
        self.run_ledger("escalate", "--project", "alpha")
        self.assertEqual(self.find("alpha", 3)["state"], "closed")

    def test_a_ticket_of_the_ledger_itself_is_no_proof(self):
        aid = self.new_ask()
        proof = self.judged(aid)
        self.add_label("alpha", int(proof.split("#")[1]), "ledger/review")
        self.assertEqual(self.run_ledger("close", aid, "--proof", proof).returncode, 2)

    def test_slow_proofs_do_not_hold_up_new_asks(self):
        self.write_conf(extra="CLOSE_BUDGET_S=0\n")
        aid = self.new_ask()
        self.log_ask("s", "/work/alpha", "a new ask")
        with open(os.path.join(self.state, "closes.jsonl"), "a") as fh:
            fh.write(json.dumps({"ref": aid, "status": "done", "proof": self.sha, "ts": "t", "synced": False}) + "\n")
        self.run_ledger("sync", "--project", "alpha")
        self.assertEqual(len(self.issues("alpha", label="ledger/ask")), 2)
        self.assertEqual(body_fields(self.find("alpha", 1)["body"])["status"], "open")
        self.write_conf()
        self.run_ledger("sync", "--project", "alpha")
        self.assertEqual(body_fields(self.find("alpha", 1)["body"])["status"], "review")

    def test_asks_of_a_host_without_a_login_are_collected_once(self):
        self.write_conf(extra="COLLECT_HOSTS=away other\n")
        rows = [{"ask_sha": "a" * 64, "project": "alpha", "host": "other", "asked": "2026-12-22T05:00:00Z", "text": "typed on the other one",
                 "session": "s"}, {"ask_sha": "b" * 64, "project": "nope", "text": "x"}]
        with open(os.path.join(self.tmp, "their-spool"), "w") as fh:
            fh.write("".join(json.dumps(r) + "\n" for r in rows) + "broken line\n")
        ssh = os.path.join(self.tmp, "ssh")
        with open(ssh, "w") as fh:
            fh.write('#!/bin/sh\ncase "$*" in *away*) exit 255;; esac\ncat "%s/their-spool"\n' % self.tmp)
        os.chmod(ssh, 0o755)
        for _ in range(2):
            self.run_ledger("collect", extra={"LEDGER_SSH": ssh})
            self.run_ledger("sync", "--all")
        got = self.issues("alpha", label="ledger/ask")
        self.assertEqual(len(got), 1)
        self.assertIn("> typed on the other one", got[0]["body"])
        self.assertIn("host: other", got[0]["body"])

    def test_the_sweep_leaves_every_reviewed_proof_form_closed(self):
        self.write_conf(extra="STRICT_FROM=2020-01-01T00:00:00Z\n")
        tid = self.run_ledger("topic", "T", "--project", "alpha").stdout.strip()
        t = self.server.state.add_issue("alpha", "work", "status: done", [], state="closed")
        t["comments"], t["authors"] = ["done: x"], ["merge-judge"]
        d = os.path.join(self.tmp, "home")
        ids = []
        for i, (proof, how) in enumerate(((self.sha, []), ("alpha#%d" % t["number"], []), ("answered: in the chat, cmsg_9", []),
                                          ("refused: the owner said no", ["--refused"]))):
            aid = self.run_ledger("add", "ask %d" % i, "--topic", tid, "--project", "alpha").stdout.strip()
            r = self.run_ledger("close", aid, "--proof", proof, *how)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.review(aid)
            ids.append(aid)
        r = self.run_ledger("sweep", "--project", "alpha")
        self.assertEqual((r.returncode, r.stdout), (0, ""), r.stdout + r.stderr)
        self.assertEqual({self.find("alpha", int(i.split("-")[1]))["state"] for i in ids}, {"closed"})
        n = int(ids[2].split("-")[1])  # reopened with a reason, then closed by hand: the old signature no longer counts
        self.assertEqual(self.run_ledger("reopen", ids[2], "--why", "too early").returncode, 0)
        self.set_issue_state("alpha", n, "closed")
        self.assertIn("%s NO-PROOF" % ids[2], self.run_ledger("sweep", "--project", "alpha").stdout)

    def test_a_dated_path_is_looked_up_as_a_path(self):
        gate = os.path.join(self.tmp, "gate")
        real = os.path.join(ROOT, "dod-gate")
        with open(gate, "w") as fh:
            fh.write("from importlib.machinery import SourceFileLoader as L\nm = L('dg', %r).load_module()\n"
                     "SHA_RE, load_repos, is_ancestor = m.SHA_RE, m.load_repos, m.is_ancestor\n"
                     "existing_path = lambda t: '/home/x/reports/20261222/x.md' if '20261222/x.md' in t else ''\n" % real)
        aid = self.new_ask()
        r = self.run_ledger("close", aid, "--proof", "/home/x/reports/20261222/x.md", extra={"LEDGER_DOD_GATE": gate})
        self.assertEqual(r.returncode, 0, r.stderr)
        r = self.run_ledger("close", aid, "--proof", "/home/x/reports/20261222/no.md", extra={"LEDGER_DOD_GATE": gate})
        self.assertIn("no such file", r.stderr)

    def test_the_hook_does_nothing_where_there_is_no_site_and_no_board(self):
        home = os.path.join(self.tmp, "cloud")
        os.mkdir(home)
        for f in (HOOK, LEDGER):
            shutil.copy(f, home)
        env = {"HOME": home, "PATH": "/usr/bin:/bin"}
        ask = json.dumps({"session_id": "s", "cwd": home, "prompt": "paint the door"})
        for event in ("SessionStart", "UserPromptSubmit", "Stop", "SessionEnd"):
            r = subprocess.run(["bash", os.path.join(home, "ledger-hook"), event], input=ask, text=True, env=env, capture_output=True, timeout=30)
            self.assertEqual((r.returncode, r.stdout, r.stderr), (0, "", ""), event)
        self.assertEqual(sorted(os.listdir(home)), ["ledger", "ledger-hook"])  # and leaves nothing behind

    def test_the_hook_runs_the_wrapper_an_installer_writes(self):
        home = os.path.join(self.tmp, "h")
        os.makedirs(os.path.join(home, "bin"))
        wrapper = os.path.join(home, "bin", "ledger")
        with open(wrapper, "w") as fh:
            fh.write('#!/usr/bin/env bash\nexec python3 "%s" "$@"\n' % LEDGER)
        os.chmod(wrapper, 0o755)
        env = self._env(extra={"HOME": home})
        env.pop("LEDGER_BIN", None)
        env["BOARD_URL"] = self.closed_url()
        hook = os.path.join(ROOT, "ledger-hook")
        ask = json.dumps({"session_id": "s", "cwd": "/work/alpha", "prompt": "please do the thing"})
        subprocess.run(["bash", hook, "UserPromptSubmit"], input=ask, text=True, env=env, timeout=30)
        with open(os.path.join(self.state, "spool.jsonl")) as fh:
            self.assertIn("please do the thing", fh.read())
        r = subprocess.run(["bash", hook, "Stop"], input=json.dumps({"session_id": "s", "cwd": "/work/alpha"}), text=True,
                           env=env, capture_output=True, timeout=30)
        self.assertIn("block", r.stdout)

    @unittest.skipUnless(os.path.exists(os.path.join(ROOT, "ledger-rollout")), "not part of the plugin")
    def test_rollout_check_runs_the_hook_and_tells_a_broken_wrapper(self):
        home = os.path.join(self.tmp, "h")
        shutil.copytree(ROOT, os.path.join(home, "bin"), symlinks=True, ignore=shutil.ignore_patterns(".git", "tests", "__pycache__"))
        src = os.path.join(home, "bin", "claude-marketplace", "plugins", "ledger")
        shutil.copytree(src, os.path.join(home, ".claude", "plugins", "cache", "fleet", "ledger", "9.9.9"), symlinks=True)
        env = dict(os.environ, HOME=home, FORGEJO_CFG=self.cfg)
        env.pop("LEDGER_BIN", None)
        host = socket.gethostname().split(".")[0]
        run = lambda: subprocess.run(["bash", os.path.join(ROOT, "ledger-rollout"), "--check", host], capture_output=True, text=True,
                                     env=env, timeout=60)
        self.assertIn("DIFFERS", run().stdout)  # the site file is not linked yet
        os.makedirs(os.path.join(home, ".config", "ledger"))
        os.symlink(os.path.join(home, "bin", "ledger-site.json"), os.path.join(home, ".config", "ledger", "site.json"))
        r = run()
        self.assertEqual((r.returncode, r.stdout), (0, host + ": same\n"), r.stderr)
        # While an install is under way the new board is loaded by the old plugin, whose forwarder does not say where the board is.
        old = os.path.join(self.tmp, "old")
        os.mkdir(old)
        shutil.copy(LEDGER, os.path.join(old, "ledger"))
        with open(os.path.join(old, "board"), "w") as fh:
            fh.write('import os\nwith open(os.path.expanduser("~/bin/board")) as f:\n    exec(compile(f.read(), "board", "exec"), globals())\n')
        r = subprocess.run([sys.executable, os.path.join(old, "ledger"), "--help"], capture_output=True, text=True,
                           env={k: v for k, v in env.items() if k not in ("LEDGER_SITE", "BOARD_BIN")})
        self.assertEqual(r.returncode, 0, r.stderr)
        good = os.path.join(home, "bin", "ledger.real")
        tool = os.path.join(home, "bin", "ledger")
        shutil.copy(tool, good)
        with open(tool, "w") as fh:  # the right file behind a wrapper that cannot run it
            fh.write('#!/usr/bin/env bash\nexec python3 "%s" "$@" --no-such-option\n' % good)
        shutil.copy(good, os.path.join(home, "bin", "claude-marketplace", "plugins", "ledger", "bin", "ledger"))
        r = run()
        self.assertEqual((r.returncode, r.stdout.strip().split(":")[0] != host or "same" not in r.stdout), (1, True), r.stdout)

    def test_words_from_a_private_folder_the_map_misses_stay_on_the_host(self):
        self.log_ask("s", "/work/gamma-copy", "secret plan words")
        with open(os.path.join(self.state, "spool.jsonl")) as fh:
            self.assertEqual(json.loads(fh.readline())["project"], "gamma")

    def test_a_host_without_the_reviewer_login_offers_and_the_timer_closes(self):
        aid = self.new_ask()
        t = self.server.state.add_issue("alpha", "work", "status: done", [], state="closed")
        t["comments"], t["authors"] = ["about " + aid, "done: x"], ["lead-alpha", "merge-judge"]
        judge = os.path.join(self.cfg, "merge-judge.env")
        os.rename(judge, judge + ".off")
        self.assertIn("offered", self.run_ledger("close", aid, "--proof", "alpha#%d" % t["number"]).stdout)
        os.rename(judge + ".off", judge)
        self.run_ledger("escalate", "--project", "alpha")
        self.assertEqual(self.find("alpha", 1)["state"], "closed")

    def test_strict_sweep_reopens_an_unsigned_close_and_leaves_old_ones(self):
        self.new_ask()
        self.set_body_field("alpha", 1, "proof", self.sha)
        self.set_body_field("alpha", 1, "status", "done")
        self.set_issue_state("alpha", 1, "closed")
        self.assertNotIn("NO-PROOF", self.run_ledger("sweep", "--project", "alpha").stdout)
        self.write_conf(extra="STRICT_FROM=2020-01-01T00:00:00Z\n")
        self.assertIn("closed not by a reviewer", self.run_ledger("sweep", "--project", "alpha").stdout)
        self.assertEqual(self.find("alpha", 1)["state"], "open")

    def test_reopen_needs_a_reason_and_holds_the_session_again(self):
        self.log_ask("worker", "/work/alpha", "my ask")
        self.run_ledger("sync", "--project", "alpha")
        self.run_ledger("close", "A-1", "--proof", self.sha)
        stop = {"session_id": "worker", "stop_hook_active": False, "cwd": "/work/alpha"}
        self.assertEqual(self.run_hook("Stop", stop).stdout, "")
        self.wait_idle()
        self.assertEqual(self.run_ledger("reopen", "A-1").returncode, 2)
        self.assertEqual(self.run_ledger("reopen", "A-1", "--why", "design only, not landed").returncode, 0)
        f = body_fields(self.find("alpha", 1)["body"])
        self.assertEqual((f["status"], f["proof"]), ("open", ""))
        self.assertIn('"block"', self.run_hook("Stop", stop).stdout)

    def test_an_open_ask_is_raised_again_every_day_and_reviews_share_one_ticket(self):
        self.board_labels("alpha")
        at = lambda h: {"LEDGER_NOW": "2026-12-%02dT%02d:00:00Z" % (18 + h // 24, h % 24)}
        aid = self.new_ask(extra=at(0))
        self.run_ledger("escalate", "--project", "alpha", extra=at(3))
        esc = self.escalations("alpha")[0]
        esc["created_at"] = "2026-12-18T03:00:00Z"
        esc["labels"].remove("status/ready")
        said = lambda: sum("raised again" in c for c in esc["comments"])
        self.run_ledger("escalate", "--project", "alpha", extra=at(20))
        self.assertEqual(said(), 0)
        for h, want in ((28, 1), (29, 1), (53, 2)):
            self.run_ledger("escalate", "--project", "alpha", extra=at(h))
            self.assertEqual(said(), want, h)
        self.assertIn("status/ready", self.label_names("alpha", esc))
        self.assertIn("ask: " + aid, esc["body"])
        two = [self.new_ask(words=w, extra=at(53)) for w in ("a", "b")]
        for i in two:
            self.run_ledger("close", i, "--proof", "answered: told the owner")
        for _ in range(2):
            self.run_ledger("escalate", "--project", "alpha", extra=at(60))
        box = self.issues("alpha", label="ledger/review")
        self.assertEqual(len(box), 1)
        self.assertTrue(all(i in box[0]["body"] for i in two))
        self.assertEqual(len(self.escalations("alpha")), 1)
        for i in two:
            self.review(i)
        self.run_ledger("escalate", "--project", "alpha", extra=at(61))
        self.assertEqual(box[0]["state"], "closed")

    @unittest.skipUnless(os.path.exists(os.path.join(ROOT, "claude-marketplace")), "not part of the plugin")
    def test_the_plugin_copy_is_built_from_this_ledger(self):
        """A merge once left the hooks on the old copy: a change to ledger lands with its plugin build."""
        r = subprocess.run([os.path.join(ROOT, "claude-marketplace", "build"), "--check"], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, "run claude-marketplace/build: " + r.stdout)

    def test_stop_cap_flag_reaches_board_flags(self):
        self.write_conf(stop=1)
        sid = "sess-cap"
        self.run_hook("UserPromptSubmit", {"session_id": sid, "cwd": "/work/alpha", "prompt": "unproven ask"})
        self.settle("alpha", 1)
        self.wait_idle()
        self.run_hook("Stop", {"session_id": sid, "stop_hook_active": False, "cwd": "/work/alpha"})
        self.run_hook("Stop", {"session_id": sid, "stop_hook_active": True, "cwd": "/work/alpha"})
        self.run_hook("SessionEnd", {"session_id": sid, "cwd": "/work/alpha"})
        path = os.path.join(self.tmp, "board-state", "flags.jsonl")
        with open(path) as fh:
            kinds = [json.loads(l)["kind"] for l in fh if l.strip()]
        self.assertIn("ledger-stop-cap", kinds)
        self.assertIn("ledger-session-end-unproven", kinds)

    def test_old_open_ask_escalates_once_then_closes_with_proof(self):
        self.board_labels("alpha")
        tid = self.run_ledger("topic", "T", "--project", "alpha").stdout.strip()
        aid = self.run_ledger("add", "water the plants", "--topic", tid, "--project", "alpha",
                              extra={"LEDGER_NOW": "2026-12-18T10:00:00Z"}).stdout.strip()
        late = {"LEDGER_NOW": "2026-12-18T12:30:00Z"}
        r = self.run_ledger("sweep", "--project", "alpha", extra=late)
        self.assertIn("%s ESCALATED" % aid, r.stdout)
        esc = self.escalations("alpha")
        self.assertEqual(len(esc), 1)
        names = self.label_names("alpha", esc[0])
        for n in ("status/ready", "type/defect", "prio/p0", "from/alpha", "ledger/escalation"):
            self.assertIn(n, names)
        self.assertIn("to: alpha", esc[0]["body"])
        self.assertIn("water the plants", esc[0]["body"])
        self.assertIn("ledger close %s --proof" % aid, esc[0]["body"])
        self.run_ledger("sweep", "--project", "alpha", extra=late)
        self.assertEqual(len(self.escalations("alpha")), 1)
        r = self.run_ledger("close", aid, "--proof", self.sha)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.review(aid)
        self.run_ledger("sweep", "--project", "alpha", extra=late)
        esc = self.escalations("alpha")
        self.assertEqual([e["state"] for e in esc], ["closed"])

    def test_young_ask_not_escalated_and_pointer_only_keeps_text_out(self):
        tid = self.run_ledger("topic", "T", "--project", "alpha").stdout.strip()
        self.run_ledger("add", "fresh ask", "--topic", tid, "--project", "alpha",
                        extra={"LEDGER_NOW": "2026-12-18T12:00:00Z"})
        self.run_ledger("sweep", "--project", "alpha", extra={"LEDGER_NOW": "2026-12-18T12:30:00Z"})
        self.assertEqual(self.escalations("alpha"), [])
        self.board_labels("gamma")
        ti = self.run_ledger("topic", "T", "--project", "gamma").stdout.strip()
        self.run_ledger("add", "secret garden words", "--topic", ti, "--project", "gamma",
                        extra={"LEDGER_NOW": "2026-12-18T08:00:00Z"})
        self.run_ledger("sweep", "--project", "gamma", extra={"LEDGER_NOW": "2026-12-18T12:30:00Z"})
        esc = self.escalations("gamma")
        self.assertEqual(len(esc), 1)
        self.assertNotIn("secret garden words", esc[0]["title"] + esc[0]["body"])
        self.assertIn("ask-sha", esc[0]["body"])

    def test_refused_close_closes_escalation_and_lead_close_refiles_later(self):
        self.board_labels("alpha")
        tid = self.run_ledger("topic", "T", "--project", "alpha").stdout.strip()
        a1 = self.run_ledger("add", "first", "--topic", tid, "--project", "alpha",
                             extra={"LEDGER_NOW": "2026-12-18T01:00:00Z"}).stdout.strip()
        a2 = self.run_ledger("add", "second", "--topic", tid, "--project", "alpha",
                             extra={"LEDGER_NOW": "2026-12-18T01:00:00Z"}).stdout.strip()
        t0 = {"LEDGER_NOW": "2026-12-18T05:00:00Z"}
        self.run_ledger("sweep", "--project", "alpha", extra=t0)
        self.assertEqual(len(self.escalations("alpha", "open")), 2)
        self.run_ledger("close", a1, "--refused", "--proof", "refused: owner withdrew it in chat")
        self.review(a1)
        e2 = [e for e in self.escalations("alpha") if ("ask: %s" % a2) in e["body"]][0]
        self.set_issue_state("alpha", e2["number"], "closed")
        self.server.state.base = datetime.datetime(2026, 12, 18, 5, 0, tzinfo=datetime.timezone.utc)
        self.server.state.touch(e2)
        self.run_ledger("sweep", "--project", "alpha", extra={"LEDGER_NOW": "2026-12-18T05:30:00Z"})
        self.assertEqual(self.escalations("alpha", "open"), [])
        self.run_ledger("sweep", "--project", "alpha", extra={"LEDGER_NOW": "2026-12-18T08:00:00Z"})
        reopened = self.escalations("alpha", "open")
        self.assertEqual(len(reopened), 1)
        self.assertIn("ask: %s" % a2, reopened[0]["body"])

    def test_missing_labels_and_missing_asked_are_reported_not_silent(self):
        tid = self.run_ledger("topic", "T", "--project", "alpha").stdout.strip()
        aid = self.run_ledger("add", "old ask", "--topic", tid, "--project", "alpha",
                              extra={"LEDGER_NOW": "2026-12-18T01:00:00Z"}).stdout.strip()
        r = self.run_ledger("sweep", "--project", "alpha", extra={"LEDGER_NOW": "2026-12-18T09:00:00Z"})
        self.assertEqual(r.returncode, 1, r.stdout + r.stderr)
        self.assertIn("alpha ESCALATE-FAILED", r.stdout)
        self.assertEqual(self.escalations("alpha"), [])
        self.board_labels("alpha")
        self.set_body_field("alpha", int(aid.split("-")[1]), "asked", "garbage")
        r = self.run_ledger("sweep", "--project", "alpha", extra={"LEDGER_NOW": "2026-12-18T09:00:00Z"})
        self.assertIn("%s NO-ASKED" % aid, r.stdout)
        self.assertEqual(self.escalations("alpha"), [])

    def test_escalate_cap_and_escalate_command(self):
        self.board_labels("alpha")
        self.write_conf(extra="ESCALATE_MAX=1\n")
        tid = self.run_ledger("topic", "T", "--project", "alpha").stdout.strip()
        for text in ("one", "two"):
            self.run_ledger("add", text, "--topic", tid, "--project", "alpha",
                            extra={"LEDGER_NOW": "2026-12-18T01:00:00Z"})
        late = {"LEDGER_NOW": "2026-12-18T09:00:00Z"}
        r = self.run_ledger("escalate", "--project", "alpha", extra=late)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(len(self.escalations("alpha", "open")), 1)
        self.assertIn("ESCALATE-CAP", r.stdout)
        self.run_ledger("escalate", "--project", "alpha", extra=late)
        self.assertEqual(len(self.escalations("alpha", "open")), 2)


    def wait_for(self, fn, timeout=12.0):
        end = time.time() + timeout
        while time.time() < end:
            if fn():
                return True
            time.sleep(0.1)
        return False

    def test_close_appended_during_sync_is_kept(self):
        self.run_ledger("close", "A-9", "--proof", self.sha)
        lines = open(os.path.join(self.state, "closes.jsonl")).read()
        sys.path.insert(0, ROOT)
        import importlib.machinery
        os.environ["LEDGER_STATE"] = self.state
        try:
            mod = importlib.machinery.SourceFileLoader("ledger_mod", LEDGER).load_module()
            rows = mod.read_jsonl(mod.closes_path())
            with open(mod.closes_path(), "a") as fh:
                fh.write(json.dumps({"ref": "A-10", "status": "done", "proof": "f" * 40, "ts": "x"}) + "\n")
            mod.rewrite_closes(rows)
            refs = [r["ref"] for r in mod.read_jsonl(mod.closes_path())]
        finally:
            os.environ.pop("LEDGER_STATE", None)
            sys.modules.pop("ledger_mod", None)
            sys.path.remove(ROOT)
        self.assertIn("A-9", refs)
        self.assertIn("A-10", refs)

    def test_ask_closed_on_another_host_stops_blocking(self):
        sid = "sess-remote"
        self.run_hook("UserPromptSubmit", {"session_id": sid, "cwd": "/work/alpha", "prompt": "do the thing"})
        self.settle("alpha", 1)
        self.wait_idle()
        num = self.ask_issues("alpha")[0]["number"]
        # Another host closes it on the board with proof; this host's closes file never sees that close.
        self.set_body_field("alpha", num, "proof", "c" * 40)
        self.set_body_field("alpha", num, "status", "done")
        self.set_issue_state("alpha", num, "closed")
        first = self.run_hook("Stop", {"session_id": sid, "stop_hook_active": False, "cwd": "/work/alpha"})
        self.assertEqual(json.loads(first.stdout)["decision"], "block")
        self.wait_idle()
        self.run_ledger("sync", "--project", "alpha")
        again = self.run_hook("Stop", {"session_id": sid, "stop_hook_active": False, "cwd": "/work/alpha"})
        self.assertEqual(again.stdout, "")

    def test_session_end_hands_the_ask_to_the_lead_at_once(self):
        self.board_labels("alpha")
        sid = "sess-end"
        self.run_hook("UserPromptSubmit", {"session_id": sid, "cwd": "/work/alpha", "prompt": "fresh ask"})
        self.settle("alpha", 1)
        self.wait_idle()
        self.run_hook("SessionEnd", {"session_id": sid, "cwd": "/work/alpha"})
        self.assertTrue(self.wait_for(lambda: len(self.escalations("alpha", "open")) == 1))
        body = self.escalations("alpha")[0]["body"]
        self.assertIn("stopped or ended without proof", body)
        self.assertIn("fresh ask", body)

    def test_stop_cap_hands_the_ask_to_the_lead_at_once_but_not_a_closed_one(self):
        self.board_labels("alpha")
        self.write_conf(stop=1)
        sid = "sess-capx"
        self.run_hook("UserPromptSubmit", {"session_id": sid, "cwd": "/work/alpha", "prompt": "capped ask"})
        self.settle("alpha", 1)
        self.wait_idle()
        self.run_hook("Stop", {"session_id": sid, "stop_hook_active": False, "cwd": "/work/alpha"})
        self.run_hook("Stop", {"session_id": sid, "stop_hook_active": True, "cwd": "/work/alpha"})
        self.assertTrue(self.wait_for(lambda: len(self.escalations("alpha", "open")) == 1))
        self.run_hook("UserPromptSubmit", {"session_id": "s2", "cwd": "/work/alpha", "prompt": "closed one"})
        self.settle("alpha", 2)
        self.wait_idle()
        aid = "A-%d" % self.ask_issues("alpha")[-1]["number"]
        self.run_ledger("close", aid, "--proof", self.sha)
        # The same command SessionEnd starts, run in the foreground so the check is not a race.
        r = self.run_ledger("escalate", "--refs", aid)
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertFalse(any(("ask: %s" % aid) in e["body"] for e in self.escalations("alpha")))

    def test_duplicate_escalations_from_two_hosts_converge_on_one(self):
        self.board_labels("alpha")
        tid = self.run_ledger("topic", "T", "--project", "alpha").stdout.strip()
        aid = self.run_ledger("add", "raced ask", "--topic", tid, "--project", "alpha",
                              extra={"LEDGER_NOW": "2026-12-18T01:00:00Z"}).stdout.strip()
        late = {"LEDGER_NOW": "2026-12-18T09:00:00Z"}
        self.run_ledger("escalate", "--project", "alpha", extra=late)
        first = self.escalations("alpha", "open")[0]
        # The other host's run filed a second one in the same moment.
        dup = self.server.state.add_issue("alpha", first["title"], first["body"], list(first["labels"]))
        self.run_ledger("escalate", "--project", "alpha", extra=late)
        still = self.escalations("alpha", "open")
        self.assertEqual([e["number"] for e in still], [first["number"]])
        self.assertEqual(self.find("alpha", dup["number"])["state"], "closed")
        self.assertTrue(any("duplicate of #%d" % first["number"] in c for c in self.find("alpha", dup["number"])["comments"]))
        # A run that lists the lower number second keeps the same one (two hosts never close each other's).
        self.set_issue_state("alpha", dup["number"], "open")
        self.run_ledger("escalate", "--project", "alpha", extra=late)
        self.assertEqual([e["number"] for e in self.escalations("alpha", "open")], [first["number"]])

    def test_board_close_check_reaches_older_asks(self):
        sid = "sess-many"
        for i in range(11):
            self.run_hook("UserPromptSubmit", {"session_id": sid, "cwd": "/work/alpha", "prompt": "ask %d" % i})
        self.settle("alpha", 11)
        self.wait_idle()
        self.run_ledger("sync", "--project", "alpha")
        nums = [i["number"] for i in self.ask_issues("alpha")]
        for n in nums[1:]:  # the 10 newest: closed on the board without proof
            self.set_issue_state("alpha", n, "closed")
        self.set_body_field("alpha", nums[0], "proof", "a" * 40)  # the oldest: closed with proof
        self.set_issue_state("alpha", nums[0], "closed")
        t1 = {"LEDGER_NOW": "2026-12-18T10:00:00Z"}
        self.run_ledger("sync", "--project", "alpha", extra=t1)
        self.run_ledger("sync", "--project", "alpha", extra={"LEDGER_NOW": "2026-12-18T10:02:00Z"})
        with open(os.path.join(self.state, "remote-checked.json")) as fh:
            self.assertEqual(len(json.load(fh)), 11)
        with open(os.path.join(self.state, "remote-checked.json"), "w") as fh:
            fh.write("[1, 2]")  # a bad file must not stop syncs
        r = self.run_ledger("sync", "--project", "alpha", extra={"LEDGER_NOW": "2026-12-18T10:04:00Z"})
        self.assertEqual(r.returncode, 0, r.stderr)
        closes = [json.loads(l) for l in open(os.path.join(self.state, "closes.jsonl")) if l.strip()]
        self.assertIn("A-%d" % nums[0], [c["ref"] for c in closes if c.get("source") == "board"])

if __name__ == "__main__":
    unittest.main()
