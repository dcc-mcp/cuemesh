import importlib.util
import pathlib
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location(
    "check_crate_boundaries", ROOT / "scripts" / "check_crate_boundaries.py"
)
boundaries = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(boundaries)


class CrateBoundaryTests(unittest.TestCase):
    def test_workspace_respects_declared_dependency_direction(self):
        self.assertEqual(boundaries.boundary_violations(boundaries.workspace_manifests()), [])

    def test_core_cannot_acquire_a_server_dependency(self):
        manifests = boundaries.workspace_manifests()
        manifests["cuemesh-core"].setdefault("dependencies", {})["cuemesh-server"] = {
            "path": "../cuemesh-server"
        }
        self.assertEqual(
            boundaries.boundary_violations(manifests),
            ["cuemesh-core must not depend on cuemesh-server"],
        )

    def test_new_library_crate_requires_an_explicit_boundary(self):
        self.assertEqual(
            boundaries.boundary_violations({"cuemesh-new-adapter": {}}),
            ["cuemesh-new-adapter: new workspace crate needs a declared boundary"],
        )

    def test_target_specific_dependencies_are_checked(self):
        self.assertEqual(
            boundaries.cuemesh_dependencies(
                {
                    "target": {
                        "cfg(windows)": {
                            "dependencies": {"cuemesh-server": {"path": "../cuemesh-server"}}
                        }
                    }
                }
            ),
            {"cuemesh-server"},
        )

    def test_composition_root_can_select_library_crates(self):
        self.assertEqual(
            boundaries.boundary_violations(
                {"cuemesh-cli": {"dependencies": {"cuemesh-server": {}}}}
            ),
            [],
        )


if __name__ == "__main__":
    unittest.main()
