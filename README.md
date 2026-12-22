# fleet-ledger

The fleet open-ask ledger, as a Claude plugin.

Every request the owner makes is filed on a Forgejo board as an ask. An ask stays
open until a reviewer accepts proof that the work is done. A Stop hook refuses to
end a session while an ask of that session has no proof, and a SessionStart hook
shows the open ones.

## What it needs

- A Forgejo board the tools can reach
- Python 3.9 or newer

## Install

    claude plugin marketplace add OWNER/fleet-ledger
    claude plugin install fleet-ledger@fleet-ledger

## The site file

The tools read one local JSON file: $LEDGER_SITE, else
~/.config/ledger/site.json, else ledger-site.json beside the board tool.
site.example.json shows every key.

- board_url: the Forgejo API address
- org: the Forgejo organisation
- projects: project name -> ask prefix
- main: the project a session belongs to when nothing else says
- pointer_only: projects whose words stay on their host
- primary: the machine where a reviewer closes an ask
- home_hosts: login -> machine
- private_dirs: a regex of folders whose words never leave their host
- queue, optional, for fleet-queue:
  - projects: the projects it carries
  - readable: the projects the cloud may read
  - write_only: the projects the cloud may only send to
  - hosts: the machines that serve the queue
  - key_only: the machines that hold the key but never serve
  - repos: owner/name of the fallback repositories
  - git_hosts: the machines with a repository login
  - projects_prefix: project -> ask prefix (cloud only)
  - main: the main project (cloud only)

## Cloud mode

Where there is no site file and no board, the ledger does nothing. In the cloud,
fleet-queue reads its queue part from FLEET_QUEUE_SITE, or from queue-site.json
beside it. ledger-cloud wraps the queue commands: add, open, close.

## Tests

    for t in ledger ledger_site fleet_queue; do python3 tests/test_$t.py; done

They use a fake board and a fake message server. test_fleet_queue needs git and the cryptography package.

## What it never sends anywhere

The queue carries sealed text only, over ntfy.sh or a private repository. By
itself it sends only what you give it in the command, never the passphrase or
anything read from a write-only project. Do not put a secret in --text. What arrives is a note from an unverified session: it
cannot close, approve, start or change anything.
