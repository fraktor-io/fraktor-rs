-- SPDX-License-Identifier: Apache-2.0
import TypedActorContextTests.Types

/-! What `xtask typed-actor-context-tests` promises (#2039, #2164). It reads one commit and keeps no
state, so no `.qnt` models it. The statements come from the rule in `AGENTS.md`: every public method
of the typed `ActorContext` has an `ActorTestKit` test on the real runtime path, and a test with
`BehaviorTestKit` is none. What `cfg` and Cargo do comes from "Conditional compilation" in the Rust
Reference and from "Target auto-discovery" in the Cargo Book.

Finding methods, tests, helpers, modules and attributes in the text, and the messages, are not
extracted. `tools/xtask/check-domain/tests/typed_actor_context_tests.rs` and
`tools/xtask/xtask/src/typed_actor_context_tests_test.rs` test them. -/

namespace TypedActorContextTests.Spec
open Aeneas.Std check_domain.typed_actor_context_tests

/-- A build may give this answer to a predicate of which the check knows `value`. -/
def MayBe (value : CfgValue) (answer : Bool) : Prop :=
  match value with
  | .True => answer = true
  | .False => answer = false
  | .Unknown => True

/-- What a build makes of the answers to the arguments. `not` takes one argument. -/
def answer : CfgOperator → List Bool → Option Bool
  | .All, arguments => some (arguments.all id)
  | .Any, arguments => some (arguments.any id)
  | .Not, [argument] => some !argument
  | .Not, _ => none

/-- Every build gives this answer, whatever it answers to the arguments. -/
def AlwaysIs (operator : CfgOperator) (arguments : List CfgValue) (result : Bool) : Prop :=
  ∀ answers, List.Forall₂ MayBe arguments answers → answer operator answers = some result

/-- A user can only reach the runtime through this method itself. -/
def NeedsTest (point : EntryPoint) : Prop := point.declared ≠ .DelegatedTrait

/-- The method needs a test and has none. -/
def Untested (point : EntryPoint) : Prop := NeedsTest point ∧ point.called = false

/-- Cargo finds a file in this place as an integration test by itself. -/
def IsDiscovered (place : TestPlace) : Prop := place = .TopLevel ∨ place = .DirectoryMain

end TypedActorContextTests.Spec
