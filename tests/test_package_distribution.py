"""The distribution smoke must verify the real package and clean its own workspace."""
import sys
import unittest
from pathlib import Path
from unittest.mock import Mock, patch

with patch.object(sys, "path", [str(Path(__file__).resolve().parents[1] / "scripts"), *sys.path]):
    import package_distribution as distribution


def locked():
    error = PermissionError("file is still mapped")
    error.winerror = 32
    return error


class DistributionWorkspaceTests(unittest.TestCase):
    @patch.object(distribution.time, "sleep")
    def test_transient_sharing_violation_does_not_replay_smoke(self, sleep):
        workspace = Mock(name="workspace")
        workspace.name = "fixture"
        workspace.cleanup.side_effect = [locked(), locked(), None]
        with patch.object(distribution.tempfile, "TemporaryDirectory", return_value=workspace):
            with self.assertRaisesRegex(RuntimeError, "original failure"):
                with distribution.distribution_workspace() as root:
                    self.assertEqual(root, Path("fixture"))
                    raise RuntimeError("original failure")
        self.assertEqual(workspace.cleanup.call_count, 3)
        self.assertEqual(sleep.call_count, 2)

    @patch.object(distribution.time, "sleep")
    def test_access_denial_and_permanent_locks_still_fail(self, sleep):
        workspace = Mock()
        workspace.cleanup.side_effect = PermissionError("access denied")
        with self.assertRaises(PermissionError):
            distribution.cleanup_workspace(workspace)
        sleep.assert_not_called()
        workspace.cleanup.side_effect = locked()
        with self.assertRaises(PermissionError):
            distribution.cleanup_workspace(workspace)
        self.assertEqual(sleep.call_count, 7)

    @unittest.skipUnless(sys.platform == "win32", "Windows file sharing semantics")
    def test_windows_releases_a_real_handle_during_cleanup(self):
        with patch.object(distribution.time, "sleep") as sleep:
            with distribution.distribution_workspace() as root:
                handle = (root / "fixture.exe").open("wb")
                sleep.side_effect = lambda _delay: handle.close()
                self.addCleanup(handle.close)
            self.assertFalse(root.exists())
            sleep.assert_called_once()


if __name__ == "__main__":
    unittest.main()
