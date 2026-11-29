"""Recovery FINAL exclusivamente de lectura."""

import sys
import unittest

from pathlib import Path
from unittest.mock import Mock

import final_5549 as f

ORIGINAL = "b35637ac352f145a38ed92a2d744e850d37af003"

ORIGINAL_LIST = f.Cloud.list_jobs
ORIGINAL_REQUEST = f.Cloud.request


def readonly_request(self, method, url, **kwargs):
    f.require(method == "GET", "Recovery: escritura prohibida")
    return ORIGINAL_REQUEST(self, method, url, **kwargs)


def recovery_list_jobs(self, parent=None):
    if parent is None:
        return ORIGINAL_LIST(self)

    f.require(
        parent == self.e.jid,
        "Padre fuera del alcance Recovery"
    )

    params = {
        "projection": "full",
        "maxResults": 1000,
        "parentJobId": parent
    }

    out = []
    tokens = set()

    while True:
        r = self.request("GET", self.base, params=params)
        out.extend(r.get("jobs", []))

        tok = r.get("nextPageToken")

        if not tok:
            break

        f.require(tok not in tokens, "Paginacion repetida")
        tokens.add(tok)
        params["pageToken"] = tok

    return out


class RecoveryTests(unittest.TestCase):

    def test_parent_filters(self):
        c = Mock()
        c.e.jid = "final_test"

        def request(method, url, **kwargs):
            self.assertEqual(method, "GET")
            p = kwargs["params"]

            self.assertEqual(p["parentJobId"], "final_test")

            for k in (
                "allUsers",
                "minCreationTime",
                "maxCreationTime"
            ):
                self.assertNotIn(k, p)

            return {"jobs": [{"jobReference": {
                "jobId": "child_test"
            }}]}

        c.request.side_effect = request

        self.assertEqual(
            len(recovery_list_jobs(c, "final_test")), 1
        )

    def test_pagination(self):
        c = Mock()
        c.e.jid = "final_test"
        c.request.side_effect = [
            {"jobs": [{"id": "1"}], "nextPageToken": "p2"},
            {"jobs": [{"id": "2"}]}
        ]

        self.assertEqual(
            len(recovery_list_jobs(c, "final_test")), 2
        )

    def test_other_parent_blocked(self):
        c = Mock()
        c.e.jid = "final_test"

        with self.assertRaises(ValueError):
            recovery_list_jobs(c, "other_job")

        c.request.assert_not_called()

    def test_write_blocked(self):
        with self.assertRaises(ValueError):
            readonly_request(Mock(), "POST", "test")

    def test_repeated_page_blocked(self):
        c = Mock()
        c.e.jid = "final_test"
        c.request.return_value = {
            "jobs": [],
            "nextPageToken": "repeated"
        }

        with self.assertRaises(ValueError):
            recovery_list_jobs(c, "final_test")


def main():
    if sys.argv[1:] == ["--self-test"]:
        unittest.main(argv=[sys.argv[0]])
        return

    f.require(
        f.git_commit(Path.cwd()) == ORIGINAL,
        "Commit FINAL original incompatible"
    )

    f.require(
        len(sys.argv) > 2
        and sys.argv[1:3] == ["--modo", "verificar"]
        and sys.argv.count("--modo") == 1
        and not any(x.startswith("--modo=") for x in sys.argv),
        "Recovery permite exclusivamente verificar"
    )

    f.Cloud.request = readonly_request
    f.Cloud.list_jobs = recovery_list_jobs

    f.main()


if __name__ == "__main__":
    main()
