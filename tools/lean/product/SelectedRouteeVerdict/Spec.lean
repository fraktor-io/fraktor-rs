/-
Independent specification of `SelectedRoutee` fallback classification
(`crates/actor/kernel-domain/src/routing/selected_routee_verdict.rs`),
translates the per-message delivery and dead-letter counts from
`crates/actor/kernel/specs/impl/router_select_reentry_impl.qnt:14-22,67-115`
(`route(false)`, `routeNoRoutee`, `broadcast`). Group size ranges over all
natural numbers. Apache Pekko v2.0.0 defines the underlying behavior.

- `actor/src/main/scala/org/apache/pekko/routing/Router.scala:55-62,71-99`
  distinguishes concrete destinations, `NoRoutee` and ordered groups.
- `actor/src/main/scala/org/apache/pekko/routing/Router.scala:128-143`
  routes `NoRoutee` to `deadLetters`, while `SeveralRoutees(routees)` invokes
  `send` on each element and silently drops when `routees` is empty.
- `actor/src/main/scala/org/apache/pekko/routing/Broadcast.scala:37-39`
  returns `NoRoutee` when the routee list is empty and `SeveralRoutees(routees)`
  otherwise, keeping absent selections distinct from an empty `SeveralRoutees`.
-/

namespace SelectedRouteeVerdict.Spec

/-- Mathematical model of a router selection's shape over unbounded `Nat` group sizes. -/
inductive Shape where
  | absent
  | borrowed (isNoRoutee : Bool)
  | owned (isNoRoutee : Bool)
  | several (len : Nat)
  deriving DecidableEq, Repr

/-- Delivery verdict independent of the extracted Rust enum. -/
inductive Verdict where
  | deadLetters
  | dropEmptyGroup
  | deliver
  deriving DecidableEq, Repr

/-- The pair counts top-level send calls and forwards to dead letters for one selection.
The broadcast rule counts destinations without inspecting their contents. -/
def effects : Shape → Nat × Nat
  | .absent | .borrowed true | .owned true => (0, 1)
  | .borrowed false | .owned false => (1, 0)
  | .several n => (n, 0)

/-- Read the routing outcome from the two observable counts. -/
def classifyDestination (shape : Shape) : Verdict :=
  match effects shape with
  | (_, _ + 1) => .deadLetters
  | (0, 0) => .dropEmptyGroup
  | (_ + 1, 0) => .deliver

/-- Whether `Router.route` forwards the unwrapped message to `deadLetters` (`Router.scala:128-143`). -/
def routesToDeadLetters : Verdict → Bool
  | .deadLetters => true
  | .dropEmptyGroup => false
  | .deliver => false

/-- Negative control 1: mistakenly forwards an empty `SeveralRoutees(Nil)` to dead letters. -/
def mutantEmptyGroupToDeadLetters : Shape → Verdict
  | .several 0 => .deadLetters
  | shape => classifyDestination shape

/-- Negative control 2: mistakenly treats `Owned(NoRoutee)` as a concrete deliverable routee. -/
def mutantOwnedNoRouteeDelivers : Shape → Verdict
  | .owned true => .deliver
  | shape => classifyDestination shape

example : classifyDestination .absent = .deadLetters := by decide
example : classifyDestination (.borrowed true) = .deadLetters := by decide
example : classifyDestination (.borrowed false) = .deliver := by decide
example : classifyDestination (.owned true) = .deadLetters := by decide
example : classifyDestination (.owned false) = .deliver := by decide
example : classifyDestination (.several 0) = .dropEmptyGroup := by decide
example : classifyDestination (.several 1) = .deliver := by decide
example : routesToDeadLetters .deadLetters = true := by decide
example : routesToDeadLetters .dropEmptyGroup = false := by decide
example : routesToDeadLetters .deliver = false := by decide

end SelectedRouteeVerdict.Spec
