import importlib.util
import io
import os
from pathlib import Path
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from unittest.mock import patch


SCRIPT = Path(__file__).with_name("external-session-qualification.py")
SPEC = importlib.util.spec_from_file_location("external_session_qualification", SCRIPT)
assert SPEC and SPEC.loader
MODULE = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = MODULE
SPEC.loader.exec_module(MODULE)


class ExternalSessionQualificationTests(unittest.TestCase):
    def test_default_invocation_skips(self) -> None:
        output = io.StringIO()
        with (
            patch.dict(os.environ, {}, clear=True),
            patch.object(sys, "argv", [str(SCRIPT)]),
            redirect_stdout(output),
        ):
            self.assertEqual(MODULE.main(), 0)
        self.assertIn("SKIP", output.getvalue())

    def test_opt_in_requires_explicit_binary_paths(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            codex_home = Path(root) / "codex-home"
            claude_home = Path(root) / "claude-home"
            evidence = Path(root) / "evidence.json"
            codex_home.mkdir()
            claude_home.mkdir()
            evidence.write_text("{}", encoding="utf-8")
            env = {
                "CUEMESH_EXTERNAL_SESSION_REAL_E2E": "1",
                "CODEX_HOME": str(codex_home),
                "CLAUDE_CONFIG_DIR": str(claude_home),
                "CUEMESH_EXTERNAL_SESSION_EVIDENCE": str(evidence),
                "HOME": str(Path.home()),
                "USERPROFILE": str(Path.home()),
            }
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(sys, "argv", [str(SCRIPT)]),
            ):
                with self.assertRaisesRegex(SystemExit, "CUE_CODEX_BIN"):
                    MODULE.main()

    def test_opt_in_rejects_default_home(self) -> None:
        with tempfile.TemporaryDirectory() as root:
            home = Path.home()
            binary = Path(root) / "client.exe"
            binary.write_text("fixture", encoding="utf-8")
            evidence = Path(root) / "evidence.json"
            evidence.write_text("{}", encoding="utf-8")
            claude_home = Path(root) / "claude-home"
            claude_home.mkdir()
            env = {
                "CUEMESH_EXTERNAL_SESSION_REAL_E2E": "1",
                "CODEX_HOME": str(home / ".codex"),
                "CLAUDE_CONFIG_DIR": str(claude_home),
                "CUE_CODEX_BIN": str(binary),
                "CUE_CLAUDE_BIN": str(binary),
                "CUEMESH_EXTERNAL_SESSION_EVIDENCE": str(evidence),
                "HOME": str(home),
                "USERPROFILE": str(home),
            }
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(sys, "argv", [str(SCRIPT)]),
            ):
                with self.assertRaisesRegex(SystemExit, "default \\.codex home"):
                    MODULE.main()


if __name__ == "__main__":
    unittest.main()
