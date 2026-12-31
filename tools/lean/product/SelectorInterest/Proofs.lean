/-
Proofs about `crates/actor/domain/src/io/selector_requests.rs` and `readiness.rs` against `Spec.lean`, which
translates `enabledWait` and `toldInOrder` of
`crates/actor/kernel/specs/interface/io_selection_contract.qnt`, and `readable` and `accepted` of
`crates/actor/adaptor-std/specs/boundary/std_io_selector_boundary.qnt`.

Every theorem holds for every combination of requests and for every readiness. `ready_within_waits` alone has a
premise, and `answered_refines` covers what the premise leaves out.
-/
import SelectorInterest.Funs
import SelectorInterest.Spec

namespace SelectorInterest.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain SelectorInterest.Spec
open io.connect_wait io.readiness io.ready_answer io.selector_requests

/-- The connect of the specification that a connect stands for. -/
def connectingOf : ConnectWait → Option Bool
  | .NoConnect => none
  | .Unasked => some false
  | .Asked => some true

/-- The requests of the specification that the requests stand for. -/
def requestsOf (r : SelectorRequests) : Requests := ⟨connectingOf r.connect, r.accept, r.read, r.write⟩

/-- What the host is asked for, or says, about each side. -/
def sidesOf (x : Readiness) : Side → Bool
  | .input => x.read
  | .output => x.write

/-- What the thread of the selector tells for an answer. It tells of the write first. -/
def messagesOf : ReadyAnswer → List Message
  | .Connect => [.connectable]
  | .Accept => [.acceptable]
  | .Transfer told => (if told.write then [.writable] else []) ++ (if told.read then [.readable] else [])

private theorem exists_side {p : Side → Prop} : (∃ s, p s) ↔ p .input ∨ p .output :=
  ⟨fun ⟨s, h⟩ => by cases s <;> simp [h], fun h => h.elim (⟨_, ·⟩) (⟨_, ·⟩)⟩

private theorem forall_side {p : Side → Prop} : (∀ s, p s) ↔ p .input ∧ p .output :=
  ⟨fun h => ⟨h _, h _⟩, fun h s => by cases s <;> simp [h]⟩

private theorem exists_interest {p : Interest → Prop} :
    (∃ i, p i) ↔ p .read ∨ p .write ∨ p .accept ∨ p .connect :=
  ⟨fun ⟨i, h⟩ => by cases i <;> simp [h],
    fun h => h.elim (⟨_, ·⟩) (·.elim (⟨_, ·⟩) (·.elim (⟨_, ·⟩) (⟨_, ·⟩)))⟩

private theorem forall_interest {p : Interest → Prop} :
    (∀ i, p i) ↔ p .read ∧ p .write ∧ p .accept ∧ p .connect :=
  ⟨fun h => ⟨h _, h _, h _, h _⟩, fun h i => by cases i <;> simp [h]⟩

/- There is something exactly when a side has something. -/
theorem is_any_refines (x : Readiness) :
    Readiness.is_any x ⦃ any => any = true ↔ ∃ s, sidesOf x s = true ⦄ := by
  rcases x with ⟨read, write⟩
  cases read <;> cases write <;> simp [Readiness.is_any, WP.spec_ok, exists_side, sidesOf]

/- The host is asked about a side exactly when an enabled interest shows there
   (`SelectionHandler.scala:243-250,282-288`). -/
theorem waits_refines (r : SelectorRequests) :
    SelectorRequests.waits r ⦃ w =>
      ∀ s, sidesOf w s = true ↔ ∃ i, sideOf i = s ∧ enabled (requestsOf r) i = true ⦄ := by
  rcases r with ⟨connect, accept, read, write⟩
  cases connect <;> cases accept <;> cases read <;> cases write <;>
    simp [SelectorRequests.waits, WP.spec_ok, forall_side, exists_interest, sidesOf, sideOf, enabled, requestsOf,
      connectingOf]

/- A socket that connects waits for the end of the connect, if its owner does, and for no other request
   (`TcpOutgoingConnection.scala:108-128`). -/
theorem connecting_waits (r : SelectorRequests) (h : r.connect ≠ .NoConnect) :
    SelectorRequests.waits r ⦃ w => w.read = false ∧ (w.write = true ↔ r.connect = .Asked) ⦄ := by
  rcases r with ⟨connect, accept, read, write⟩
  cases connect <;> simp_all [SelectorRequests.waits, WP.spec_ok]

/- A socket that does not connect waits for input for an accept or a read, and for output for a write
   (`TcpListener.scala:107-111`, `TcpConnection.scala:204,283`). -/
theorem connected_waits (r : SelectorRequests) (h : r.connect = .NoConnect) :
    SelectorRequests.waits r ⦃ w =>
      (w.read = true ↔ r.accept = true ∨ r.read = true) ∧ (w.write = true ↔ r.write = true) ⦄ := by
  rcases r with ⟨connect, accept, read, write⟩
  subst h
  cases accept <;> cases read <;> simp [SelectorRequests.waits, WP.spec_ok]

/- The host is asked for nothing exactly when no interest is enabled. A closed peer would end each wait for a
   socket that nobody asks about (`SelectionHandler.scala:172`). -/
theorem idle_waits_for_nothing (r : SelectorRequests) :
    SelectorRequests.waits r ⦃ w =>
      (w.read = false ∧ w.write = false) ↔ ∀ i, enabled (requestsOf r) i = false ⦄ := by
  rcases r with ⟨connect, accept, read, write⟩
  cases connect <;> cases accept <;> cases read <;> cases write <;>
    simp [SelectorRequests.waits, WP.spec_ok, forall_interest, enabled, requestsOf, connectingOf]

/- The answer to any readiness. A socket that does not connect is told of as Pekko does
   (`SelectionHandler.scala:174-180`). One that connects has its connect looked at, whatever the host says. -/
theorem answered_refines (r : SelectorRequests) (ready : Readiness) :
    SelectorRequests.answered r ready ⦃ answer =>
      messagesOf answer =
        match (requestsOf r).connecting with
        | none => messages (readyOps (requestsOf r) (sidesOf ready))
        | some _ => if ready.read || ready.write then [.connectable] else [] ⦄ := by
  rcases r with ⟨connect, accept, read, write⟩
  rcases ready with ⟨input, output⟩
  cases connect <;> cases accept <;> cases read <;> cases write <;> cases input <;> cases output <;>
    simp [SelectorRequests.answered, Readiness.is_any, WP.spec_ok, messagesOf, messages, readyOps, enabled,
      requestsOf, connectingOf, sidesOf, sideOf]

/- A host that says only what it was asked for makes the selector tell exactly what Pekko tells, also for a
   socket that connects (`SelectionHandler.scala:171-180`). -/
theorem ready_within_waits (r : SelectorRequests) (ready : Readiness)
    (h : ∀ w, SelectorRequests.waits r = ok w → ∀ s, sidesOf ready s = true → sidesOf w s = true) :
    SelectorRequests.answered r ready ⦃ answer =>
      messagesOf answer = messages (readyOps (requestsOf r) (sidesOf ready)) ⦄ := by
  rcases r with ⟨connect, accept, read, write⟩
  rcases ready with ⟨input, output⟩
  cases connect <;> cases accept <;> cases read <;> cases write <;> cases input <;> cases output <;>
    simp_all [SelectorRequests.answered, SelectorRequests.waits, Readiness.is_any, WP.spec_ok, forall_side,
      messagesOf, messages, readyOps, enabled, requestsOf, connectingOf, sidesOf, sideOf]

/- A readiness that was waited for answers at least one request, so no wait ends for nothing and none is lost
   (`aRequestWaitsOnlyForNothing`). -/
theorem waited_for_is_answered (r : SelectorRequests) (ready w : Readiness) (s : Side)
    (hw : SelectorRequests.waits r = ok w) (hs : sidesOf w s = true) (hready : sidesOf ready s = true) :
    SelectorRequests.answered r ready ⦃ answer => messagesOf answer ≠ [] ⦄ := by
  rcases r with ⟨connect, accept, read, write⟩
  rcases ready with ⟨input, output⟩
  cases connect <;> cases accept <;> cases read <;> cases write <;> cases input <;> cases output <;>
    cases s <;> simp_all [SelectorRequests.answered, SelectorRequests.waits, Readiness.is_any, WP.spec_ok,
      messagesOf, sidesOf] <;> subst hw <;> simp_all

/- A host that says nothing makes the selector tell nothing. -/
theorem nothing_ready_answers_nothing (r : SelectorRequests) :
    SelectorRequests.answered r ⟨false, false⟩ ⦃ answer => messagesOf answer = [] ⦄ := by
  rcases r with ⟨connect, accept, read, write⟩
  cases connect <;> cases accept <;> cases read <;> cases write <;>
    simp [SelectorRequests.answered, Readiness.is_any, WP.spec_ok, messagesOf]

end SelectorInterest.Proofs
