"""Regression fixtures for the in-process server dependency gate."""
import copy
import pathlib
import tempfile
import tomllib
import unittest

from scripts import check_server_layers as layers


class ServerLayerTests(unittest.TestCase):
    def setUp(self):
        self.policy = {
            "core": ["scheduler"],
            "assembly": ["lib", "personal"],
            "adapters": {
                "runtime": ["runtime", "runtime::transport"],
                "runtime_mcp": ["runtime_mcp"],
                "chat": ["personal::chat"],
                "other": ["personal::other"],
            },
            "exceptions": {},
        }
        self.files = {
            "lib.rs": "mod scheduler; mod personal; mod runtime;",
            "scheduler.rs": "",
            "personal/mod.rs": "pub mod chat; mod other;",
            "personal/chat.rs": "",
            "personal/other.rs": "",
            "runtime.rs": "mod transport;",
            "runtime/transport.rs": "",
            "runtime_mcp.rs": "",
        }

    def check(self, **overrides):
        files = self.files | overrides
        with tempfile.TemporaryDirectory() as directory:
            root = pathlib.Path(directory)
            for name, contents in files.items():
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(contents, encoding="utf-8")
            return layers.boundary_violations(root, self.policy)

    def assert_blocked(self, source, code, edge):
        messages = self.check(**{source: code})
        self.assertTrue(any(edge in problem for problem in messages), messages)

    def test_assembly_can_wire_ports_and_adapter_can_use_own_helpers_and_core(self):
        self.assertEqual(self.check(**{
            "lib.rs": "fn wire() { runtime::run(); personal::chat::register(); }",
            "runtime.rs": "use crate::scheduler::Runtime; use self::transport::Client;",
            "runtime/transport.rs": "use super::Config; use crate::runtime::*;",
        }), [])

    def test_core_cannot_import_or_call_adapters(self):
        for case in [
            "use crate::runtime::Client;",
            "pub(crate) use super::{scheduler::Port, runtime as backend};",
            "use crate::{runtime::{self as r, Client}};",
            "fn dispatch() { runtime::start(); }",
            "fn run() { crate /* gap */ :: r#runtime :: start(); }",
            "fn call() { tokio::select! { _ = super::runtime::start() => {} } }",
            "type Client = crate::runtime::transport::Client;",
        ]:
            with self.subTest(case=case):
                self.assert_blocked("scheduler.rs", case, "scheduler -> runtime")

    def test_channel_cannot_import_another_channel_or_runtime(self):
        for case in [
            "use super::other;",
            "use crate::personal::{self, other as dependency};",
            "use crate::{personal::{other::{Client, Config}}};",
            "fn boot() { super::other::connect(); }",
            "use crate::personal as channels; fn f() { channels::other::start(); }",
        ]:
            with self.subTest(case=case):
                self.assert_blocked("personal/chat.rs", case, "personal::chat -> personal::other")
        self.assert_blocked("personal/chat.rs", "use super::super::runtime::*;", "personal::chat -> runtime")

    def test_runtime_cannot_use_a_channel_via_a_reexport(self):
        self.files["personal/mod.rs"] += " pub(crate) use chat::Client as Delivery;"
        self.assert_blocked(
            "runtime.rs", "use crate::personal::Delivery;", "runtime -> personal::chat"
        )

    def test_an_adapter_reexport_of_a_shared_type_still_requires_the_adapter(self):
        self.files["runtime.rs"] += " pub(crate) use crate::scheduler::Request;"
        self.assert_blocked(
            "scheduler.rs", "use crate::runtime::Request;", "scheduler -> runtime"
        )

    def test_core_cannot_own_an_adapter_child(self):
        self.policy["adapters"]["child"] = ["scheduler::child"]
        self.assert_blocked("scheduler.rs", "mod child {}", "scheduler -> scheduler::child")

    def test_prompt_scheduler_cannot_dispatch_direct_mesh_commands(self):
        self.policy["assembly"].append("execution_nodes")
        self.files["execution_nodes.rs"] = "pub(crate) fn dispatch() {}"
        self.assert_blocked(
            "scheduler.rs", "use crate::execution_nodes::dispatch;", "scheduler -> execution_nodes"
        )
        self.policy["core"].append("task_workspace")
        self.assert_blocked(
            "task_workspace.rs",
            "#[cfg(windows)] fn target(task: &Task) { if task.kind == crate::execution_nodes::TASK_KIND {} }",
            "task_workspace -> execution_nodes",
        )

    def test_runtime_mcp_is_separate_from_scheduling_and_runtime_protocols(self):
        inventory = tomllib.loads(layers.POLICY.read_text(encoding="utf-8"))
        # Exercise the shipping assignments with a minimal set of source files.
        names = {"rate_limit_hold", "runtime_mcp", "pi_rpc"}
        self.policy = {
            "core": sorted(names.intersection(inventory["core"])),
            "assembly": ["lib", *sorted(names.intersection(inventory["assembly"]))],
            "adapters": {
                group: sorted(names.intersection(paths))
                for group, paths in inventory["adapters"].items() if names.intersection(paths)
            },
        }
        self.files = {
            "lib.rs": "mod rate_limit_hold; mod runtime_mcp; mod pi_rpc;",
            "rate_limit_hold.rs": "",
            "runtime_mcp.rs": "",
            "pi_rpc.rs": "",
        }
        self.assertEqual(self.check(), [])
        for source, target in [
            ("rate_limit_hold", "runtime_mcp"),
            ("pi_rpc", "runtime_mcp"),
            ("runtime_mcp", "pi_rpc"),
        ]:
            with self.subTest(source=source, target=target):
                self.assert_blocked(
                    source + ".rs", f"use crate::{target}::Client;", f"{source} -> {target}"
                )

    def test_shipping_core_has_no_exceptions(self):
        inventory = tomllib.loads(layers.POLICY.read_text(encoding="utf-8"))
        exempt = {edge.split(" -> ")[0] for edge in inventory["exceptions"]}
        self.assertEqual(exempt.intersection(inventory["core"]), set())

    def test_recovery_must_use_the_action_port_even_through_reexports(self):
        self.policy["assembly"].append("user_tasks")
        self.policy["adapters"]["dcc_buddy"] = ["user_tasks::buddy"]
        self.files["user_tasks/mod.rs"] = "mod buddy; pub(crate) use buddy::interrupt_actions;"
        self.files["user_tasks/buddy.rs"] = "pub(crate) fn interrupt_actions() {}"
        self.assert_blocked(
            "scheduler.rs", "fn cancel() { crate::user_tasks::interrupt_actions(); }",
            "scheduler -> user_tasks::buddy",
        )
        self.assertEqual(self.check(**{
            "scheduler.rs": "fn cancel() { state.scheduling.actions.interrupt(); }"
        }), [])

    def test_glob_imports_and_concrete_selectors_are_guarded(self):
        for case in [
            "use super::*;",
            "use crate::{*};",
            "use crate::personal::*;",
            "fn bind() { crate::scheduling_host::ports(); }",
            "use cuemesh_adapters::GenericAdapter;",
            "fn create() { DccMcpAdapter::new(); }",
            "fn fail() { match e { ServerError::ModelApi { .. } => (), _ => () } }",
            "fn select() { if kind == AgentType::ModelApi {} }",
            "fn select() { match channel.channel_type.as_str() { _ => () } }",
            "fn call() { state.dcc_mcp_adapter.live_instances(); }",
            "fn recover() { state.dcc_buddy.as_ref(); }",
            "fn replay() { crate::claude_replay(frame, id, None); }",
        ]:
            with self.subTest(case=case):
                self.assert_blocked("scheduler.rs", case, "scheduler -> ")

    def test_file_inline_module_and_undeclared_child_each_need_an_owner(self):
        for path, code, name in [
            ("personal/new.rs", "", "personal::new"),
            ("runtime/nested/mod.rs", "", "runtime::nested"),
            ("runtime.rs", "mod new {}", "runtime::new"),
            ("scheduler.rs", "pub(crate) mod new;", "scheduler::new"),
        ]:
            with self.subTest(path=path):
                self.assert_blocked(path, code, f"{name}: unassigned")

    def test_inline_code_has_its_own_scope(self):
        self.policy["core"].append("scheduler::dispatch")
        self.assert_blocked(
            "scheduler.rs", "mod dispatch { use super::super::runtime; }",
            "scheduler::dispatch -> runtime",
        )

    def test_comments_strings_and_test_modules_do_not_create_edges(self):
        source = r'''
        /* nested /* use crate::runtime; */ runtime::open() */
        // use crate::runtime::*;
        const SAMPLE: &str = r##"runtime::Client /* " mod sneak; " */"##;
        fn f<'a>(s: &'a str) { let c = '"'; let x = "runtime::open()"; }
        #[cfg(test)]
        mod tests { use super::*; use crate::runtime; }
        fn after() { let runtime = 2; }
        '''
        self.assertEqual(self.check(**{"scheduler.rs": source}), [])
        self.assert_blocked("scheduler.rs", source + "\nuse crate::runtime;", "scheduler -> runtime")

    def test_exact_debt_cannot_grow_or_go_stale(self):
        edge = "scheduler -> runtime"
        self.policy["exceptions"][edge] = {"count": 1, "reason": "old session path"}
        self.assertEqual(self.check(**{"scheduler.rs": "use crate::runtime;"}), [])
        self.assert_blocked("scheduler.rs", "use crate::runtime; fn f(){runtime::start();}", edge)
        self.assert_blocked("scheduler.rs", "", "stale")
        self.policy["exceptions"][edge]["reason"] = " "
        self.assert_blocked("scheduler.rs", "use crate::runtime;", "reason")

    def test_inventory_rejects_stale_and_duplicate_owners(self):
        initial = copy.deepcopy(self.policy)
        self.policy["assembly"].append("scheduler")
        self.assert_blocked("scheduler.rs", "", "multiple")
        self.policy = initial
        self.policy["core"].append("deleted")
        self.assert_blocked("scheduler.rs", "", "deleted: stale")


if __name__ == "__main__":
    unittest.main()
