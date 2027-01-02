-- SPDX-License-Identifier: Apache-2.0
import TypedActorContextTests.Types

/-! What `xtask typed-actor-context-tests` promises (#2039, #2164). It reads one commit and keeps no
state, so no `.qnt` models it. The statements come from the rule in `AGENTS.md`: every public method
of the typed `ActorContext` has an `ActorTestKit` test on the real runtime path, and a test with
`BehaviorTestKit` is none. What `cfg` and `#[ignore]` can do to a test comes from "Conditional
compilation" and "Testing attributes" in the Rust Reference. Which files the test kit builds comes
from "Cargo Targets" in the Cargo Book: its manifest turns `autotests` off, so each target has a
`[[test]]`.

Finding methods, tests and the named files in the text, and the messages, are not extracted.
`tools/xtask/check-domain/tests/typed_actor_context_tests.rs` and
`tools/xtask/xtask/src/typed_actor_context_tests_test.rs` test them. -/

namespace TypedActorContextTests.Spec
open Aeneas.Std check_domain.typed_actor_context_tests

/-- Code is in a build. `included` says whether that build has all code that depends on `cfg`. A
file without `cfg` is the same in every build. -/
def IsIn (included mentions_cfg : Bool) : Prop := mentions_cfg = true → included = true

/-- The file is a target of its own, or a module of the harness, which is then a target itself and
must be in the build. -/
def IsBuiltIn (included : Bool) (harness : Harness) (file : TestFile) : Prop :=
  file.in_manifest = true ∨
    (file.in_harness = true ∧ harness.in_manifest = true ∧ IsIn included harness.mentions_cfg)

/-- The test runs in a build. -/
def RunsIn (included : Bool) (harness : Harness) (file : TestFile) (test : TestBody) : Prop :=
  IsBuiltIn included harness file ∧ IsIn included file.mentions_cfg ∧ test.ignored = false

/-- The test drives a real actor system and no stub. -/
def IsOnRealSystem (test : TestBody) : Prop :=
  test.actor_test_kit = true ∧ test.behavior_test_kit = false

/-- A user can only reach the runtime through this method itself. -/
def NeedsTest (point : EntryPoint) : Prop := point.declared ≠ .DelegatedTrait

/-- The method needs a test and has none. -/
def Untested (point : EntryPoint) : Prop := NeedsTest point ∧ point.called = false

end TypedActorContextTests.Spec
