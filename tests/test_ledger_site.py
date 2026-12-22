"""The ledger tools read everything about a site from one local file."""
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import unittest
from http.server import ThreadingHTTPServer

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
from test_ledger import BOARD, LEDGER, ROOT, FakeState, Handler  # noqa: E402

SITE = {"board_url": "http://127.0.0.1:9/api/v1", "org": "fleet", "projects": {"alpha": "A", "beta": "B"}, "main": "alpha",
        "pointer_only": [], "primary": "host-a", "home_hosts": {}, "private_dirs": ""}


class SiteTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.server.state = FakeState()
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = "http://127.0.0.1:%d/api/v1" % cls.server.server_address[1]

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        self.server.state = FakeState()
        self.tmp = tempfile.mkdtemp(prefix="ledger-site-test-")
        self.cfg = os.path.join(self.tmp, "cfg")
        os.makedirs(self.cfg)
        for project in SITE["projects"]:
            open(os.path.join(self.cfg, "lead-%s.env" % project), "w").write("FORGEJO_TOKEN=test-token\n")
        self.mapfile = os.path.join(self.tmp, "board-projects.tsv")
        open(self.mapfile, "w").write("/work/other\tbeta\n")
        self.state, self.conf = os.path.join(self.tmp, "state"), os.path.join(self.tmp, "ledger.conf")
        open(self.conf, "w").close()
        self.site = os.path.join(self.tmp, "site.json")
        self.write_site(SITE)

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def write_site(self, site):
        with open(self.site, "w") as fh:
            json.dump(site, fh)

    def run_tool(self, *argv, stdin=None):
        env = dict(os.environ, BOARD_URL=self.base, BOARD_CFG=self.cfg, BOARD_MAP=self.mapfile,
                   BOARD_BIN=BOARD, LEDGER_STATE=self.state, LEDGER_CONF=self.conf, LEDGER_SITE=self.site,
                   BOARD_STATE=os.path.join(self.tmp, "board-state"), CLAUDE_CODE_SESSION_ID="worker")
        for key in ("BOARD_PROJECT", "LEDGER_NOW"): env.pop(key, None)
        return subprocess.run([sys.executable, *argv], input=stdin, capture_output=True, text=True, env=env, cwd=ROOT)

    def test_bad_site_exits_2_with_its_path(self):
        for label, content in (("missing", None), ("broken", "{not json"),
                               ("key", json.dumps({k: v for k, v in SITE.items() if k != "org"}))):
            path = os.path.join(self.tmp, label + ".json")
            if content is not None:
                open(path, "w").write(content)
            self.site = path
            for argv in ((BOARD, "--help"), (LEDGER, "open")):
                with self.subTest(label=label, argv=argv[1]):
                    r = self.run_tool(*argv)
                    self.assertEqual(r.returncode, 2, (r.stdout, r.stderr))
                    self.assertIn(path, r.stderr)

    def test_add_in_beta_files_b_1(self):
        r = self.run_tool(LEDGER, "add", "hello", "--project", "beta")
        self.assertEqual((r.returncode, r.stdout.strip()), (0, "B-1"), r.stderr)

    def test_unknown_folder_goes_to_main(self):
        payload = json.dumps({"cwd": os.path.join(self.tmp, "unknown"), "session_id": "s1", "prompt": "do it"})
        r = self.run_tool(LEDGER, "log", stdin=payload)
        self.assertEqual(r.returncode, 0, r.stderr)
        with open(os.path.join(self.state, "spool.jsonl")) as fh:
            self.assertEqual([json.loads(line)["project"] for line in fh], ["alpha"])

    def test_a_queue_section_is_ignored_by_the_ledger(self):
        self.write_site(dict(SITE, queue={"projects": ["alpha"], "readable": ["alpha"], "write_only": [], "hosts": ["host-a"],
                                         "key_only": [], "repos": ["example/alpha"], "git_hosts": ["host-a"]}))
        r = self.run_tool(LEDGER, "add", "hello", "--project", "beta")
        self.assertEqual((r.returncode, r.stdout.strip()), (0, "B-1"), r.stderr)

    def test_empty_pointer_only_hides_no_words(self):
        r = self.run_tool(LEDGER, "add", "the owner's words", "--project", "beta")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual([i["title"] for i in self.server.state.repo("beta")["issues"].values()],
                         ["ask: the owner's words"])
if __name__ == "__main__": unittest.main()
