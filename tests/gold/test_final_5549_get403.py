import tempfile
import unittest

from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import final_5549 as f


class TestFinalGet403(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)

        self.e = SimpleNamespace(
            journal=Path(self.tmp.name),
            jid="final_test",
            scope={},
            config=lambda _: {}
        )

        self.g = Mock()
        self.g.hash = "authorization_test"

        self.cloud = Mock()
        self.cloud.get_job.side_effect = (
            f.FinalJobGetForbidden("GET 403")
        )

    def test_403_requires_strict_inventory(self):
        self.cloud.preflight.side_effect = RuntimeError(
            "STOP_BEFORE_POST"
        )

        with self.assertRaisesRegex(
            RuntimeError, "STOP_BEFORE_POST"
        ):
            f.execute(self.e, self.g, self.cloud)

        self.cloud.inventory.assert_called_once_with(False)
        self.cloud.request.assert_not_called()

    def test_403_inventory_rejected(self):
        self.cloud.inventory.side_effect = ValueError(
            "Inventario incompatible"
        )

        with self.assertRaises(ValueError):
            f.execute(self.e, self.g, self.cloud)

        self.cloud.preflight.assert_not_called()
        self.cloud.request.assert_not_called()

    def test_403_existing_intent_blocks(self):
        marker = self.e.journal / "final_5549.intent.json"
        marker.write_text("{}")

        with self.assertRaises(ValueError):
            f.execute(self.e, self.g, self.cloud)

        self.cloud.inventory.assert_not_called()
        self.cloud.request.assert_not_called()

    def test_other_errors_do_not_trigger_fallback(self):
        self.cloud.get_job.side_effect = ValueError(
            "GET HTTP 500"
        )

        with self.assertRaises(ValueError):
            f.execute(self.e, self.g, self.cloud)

        self.cloud.inventory.assert_not_called()
        self.cloud.request.assert_not_called()


if __name__ == "__main__":
    unittest.main()
