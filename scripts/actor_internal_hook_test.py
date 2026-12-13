"""External compile probes for the internal restart initialization hook (#301)."""

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

ACTOR = """
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext};
use fraktor_actor_kernel::kernel::message::Message;

pub struct ExternalActor;
"""


def actor_impl(extra=""):
    return f"""
impl Actor for ExternalActor {{
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {{ Ok(()) }}
    {extra}
}}
"""


class ActorInternalHookTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        directory = tempfile.TemporaryDirectory(prefix="fraktor-external-actor-")
        cls.addClassCleanup(directory.cleanup)
        cls.root = Path(directory.name)
        crates = Path(__file__).resolve().parent.parent / "crates"
        # The probe checks offline, so the workspace's locked dependencies must be in
        # the Cargo cache; on a cache miss (a fresh CI runner) this downloads them.
        subprocess.run(["cargo", "fetch", "--locked", "--quiet"], cwd=crates.parent, check=True)
        (cls.root / "src").mkdir()
        (cls.root / "Cargo.toml").write_text(
            '[package]\nname = "external-actor-probe"\nversion = "0.0.0"\n'
            'edition = "2021"\n\n[dependencies]\n'
            f"fraktor-actor = {{ path = {json.dumps(str(crates / 'fraktor-actor'))} }}\n"
            f"fraktor-actor-kernel = {{ path = {json.dumps(str(crates / 'fraktor-actor-kernel'))} }}\n"
        )

    def check(self, source):
        (self.root / "src" / "lib.rs").write_text(ACTOR + source)
        return subprocess.run(
            ["cargo", "check", "--offline", "--quiet"], cwd=self.root, capture_output=True, text=True, check=False
        )

    def assert_hook_rejected(self, source):
        result = self.check(source)
        self.assertNotEqual(result.returncode, 0, "external code can access the internal hook")
        self.assertIn("initialize_before_install", result.stderr)
        self.assertRegex(result.stderr, r"error\[E(0050|0061|0407|0599|0603|0624)\]")
        print(result.stderr, end="")

    def test_external_actor_can_still_be_installed(self):
        result = self.check(
            actor_impl()
            + """
pub fn props() -> fraktor_actor_kernel::kernel::actor::Props {
    fraktor_actor_kernel::kernel::actor::Props::new(|| ExternalActor)
}
"""
        )
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_external_actor_cannot_override_the_internal_hook(self):
        self.assert_hook_rejected(
            actor_impl("fn initialize_before_install(&mut self, _context: &mut ActorContext<'_>) {}")
        )

    def test_external_code_cannot_call_the_internal_hook(self):
        self.assert_hook_rejected(
            actor_impl()
            + """
pub fn call(actor: &mut dyn Actor, context: &mut ActorContext<'_>) {
    actor.initialize_before_install(context);
}
"""
        )


if __name__ == "__main__":
    unittest.main()
