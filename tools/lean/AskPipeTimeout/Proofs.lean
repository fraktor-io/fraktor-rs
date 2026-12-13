import HeavyQueueGuard
/-
Proofs about `AskLifecycle` (`crates/fraktor-actor-kernel-domain/src/pattern/ask_lifecycle.rs`,
#1703) against the Spec translated from `crates/fraktor-actor/specs/ask_pipe_timeout.qnt`:

| `ask_pipe_timeout.qnt`     | theorem |
|----------------------------|---------|
| `init`                     | `init_refines`, `init_preserves_invariant` |
| `pipeFirst`                | `pipe_first_refines`, `pipeFirst_preserves_invariant`, `rust_pipe_first_preserves_invariant` |
| `pipeSecond`               | `pipe_second_refines`, `pipeSecond_preserves_invariant`, `rust_pipe_second_preserves_invariant` |
| `reply`                    | `reply_refines`, `reply_preserves_invariant`, `rust_reply_preserves_invariant` |
| `failReply`                | `fail_reply_refines`, `failReply_preserves_invariant`, `rust_fail_reply_preserves_invariant` |
| `expire`                   | `expire_refines`, `expire_preserves_invariant`, `rust_expire_preserves_invariant` |
| `terminate`                | `terminate_refines`, `terminate_preserves_invariant`, `rust_terminate_preserves_invariant` |
| `invariant` (`received`)   | `init_preserves_invariant` and all six transition preservation theorems |
| `can_expire` / `is_completed` | `can_expire_spec`, `is_completed_spec` |

Informal proof strategy:
1. Map Rust's `AskOutcomeKind` to `Spec.Outcome` via `absOutcome`, and `AskLifecycle`
   plus two `Spec.Piped` recipient slots to `Spec.PipeState` via `absState`.
2. Define how the kernel shell applies the pure Rust return values `AskPipeDelivery`
   and `AskCompletionAction` to recipient slots (`applyPipeDelivery` and
   `applyCompletionAction`).
3. Prove by case analysis on `AskOutcomeKind` and `system_terminated` that every
   Rust method (`new`, `pipe`, `reply`, `fail_reply`, `expire`, `terminate_system`, `can_expire`,
   `is_completed`) refines the corresponding `Spec` transition.
4. Prove inductively that `Spec.invariant` holds at `initState` and is preserved by
   `pipeFirst`, `pipeSecond`, `reply`, `failReply`, `expire`, and `terminate`.
5. Compose refinement with invariant preservation so every Rust transition preserves
   `Spec.invariant`, including the delivery kind for a failed reply or timeout.
-/
import AskPipeTimeout.Generated
import AskPipeTimeout.Spec

namespace AskPipeTimeout.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open pattern.ask_lifecycle pattern.ask_outcome_kind pattern.ask_pipe_delivery pattern.ask_completion_action

/-! ## Abstraction from Rust `AskLifecycle` to `AskPipeTimeout.Spec` -/

/-- Maps Rust's `AskOutcomeKind` to `Spec.Outcome`. -/
def absOutcome : AskOutcomeKind → Spec.Outcome
  | .Pending => .pending
  | .Replied => .replied
  | .Failed => .failed
  | .TimedOut => .timedOut

/-- Projects a Rust `AskLifecycle` and two recipient slots into `Spec.PipeState`. -/
def absState (l : AskLifecycle) (first second : Spec.Piped) : Spec.PipeState :=
  { outcome := absOutcome l.outcome
    first := first
    second := second
    systemTerminated := l.system_terminated }

/-- Applies a Rust `AskPipeDelivery` decision to one recipient slot. -/
def applyPipeDelivery (d : AskPipeDelivery) (p : Spec.Piped) : Spec.Piped :=
  if p.piped then p
  else match d with
    | .Queue => { p with piped := true }
    | .DeliverReply => { p with piped := true, replies := p.replies + 1 }
    | .DeliverFailure | .DeliverTimeout => { p with piped := true, failures := p.failures + 1 }

/-- Applies a Rust `AskCompletionAction` flush decision to one recipient slot. -/
def applyCompletionAction (a : AskCompletionAction) (p : Spec.Piped) : Spec.Piped :=
  if !p.piped then p
  else match a with
    | .Ignored => p
    | .FlushReply => { p with replies := p.replies + 1 }
    | .FlushFailure | .FlushTimeout => { p with failures := p.failures + 1 }

/-! ## Refinement: Rust `AskLifecycle` matches `AskPipeTimeout.Spec` -/

/- Informal: `AskLifecycle.new` starts in `Pending` with `system_terminated = false`,
which projects directly to `Spec.initState` with two unpiped recipients. -/
theorem init_refines :
    ∃ l, AskLifecycle.new = ok l ∧ absState l Spec.unpiped Spec.unpiped = Spec.initState := by
  exact ⟨{ outcome := .Pending, system_terminated := false }, rfl, rfl⟩

/- An ask created with a known result has no piped recipients and starts with that outcome. -/
theorem settled_refines (outcome : AskOutcomeKind) :
    ∃ l, AskLifecycle.settled outcome = ok l ∧
      absState l Spec.unpiped Spec.unpiped = { Spec.initState with outcome := absOutcome outcome } := by
  exact ⟨{ outcome := outcome, system_terminated := false }, rfl, rfl⟩

/- Informal: `is_completed` returns `false` only on `Pending` and `true` otherwise. -/
theorem is_completed_spec (l : AskLifecycle) :
    AskLifecycle.is_completed l = ok (absOutcome l.outcome != .pending) := by
  cases l with
  | mk outcome term =>
    cases outcome <;> rfl

/- Informal: `can_expire` returns `true` iff the system is not terminated and the
outcome is still `Pending`. -/
theorem can_expire_spec (l : AskLifecycle) :
    AskLifecycle.can_expire l = ok (!l.system_terminated && absOutcome l.outcome == .pending) := by
  cases l with
  | mk outcome term =>
    cases term <;> cases outcome <;> rfl

/- Informal: for any recipient slot `p`, applying `AskLifecycle.pipe l` matches
`Spec.pipe p (absOutcome l.outcome)`. -/
private theorem pipe_slot_refines (l : AskLifecycle) (p : Spec.Piped) :
    ∃ d, AskLifecycle.pipe l = ok d ∧
      applyPipeDelivery d p = Spec.pipe p (absOutcome l.outcome) := by
  cases l with
  | mk outcome term =>
    cases p with
    | mk piped replies failures =>
      cases piped <;> cases outcome <;>
        exact ⟨_, rfl, rfl⟩

/- Informal: piping `first` using `AskLifecycle.pipe` produces `Spec.pipeFirst`. -/
theorem pipe_first_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ d, AskLifecycle.pipe l = ok d ∧
      absState l (applyPipeDelivery d first) second =
        Spec.pipeFirst (absState l first second) := by
  obtain ⟨d, hd, hslot⟩ := pipe_slot_refines l first
  refine ⟨d, hd, ?_⟩
  simp [absState, Spec.pipeFirst, hslot]

/- Informal: piping `second` using `AskLifecycle.pipe` produces `Spec.pipeSecond`. -/
theorem pipe_second_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ d, AskLifecycle.pipe l = ok d ∧
      absState l first (applyPipeDelivery d second) =
        Spec.pipeSecond (absState l first second) := by
  obtain ⟨d, hd, hslot⟩ := pipe_slot_refines l second
  refine ⟨d, hd, ?_⟩
  simp [absState, Spec.pipeSecond, hslot]

/- `AskLifecycle.reply` flushes a pending ask with a successful value and leaves a settled ask alone. -/
theorem reply_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ a l', AskLifecycle.reply l = ok (a, l') ∧
      absState l' (applyCompletionAction a first) (applyCompletionAction a second) =
        Spec.reply (absState l first second) := by
  cases l with
  | mk outcome term =>
    cases first with
    | mk fp fr ff =>
      cases second with
      | mk sp sr sf =>
        cases outcome <;> cases fp <;> cases sp <;>
          exact ⟨_, _, rfl, rfl⟩

/- A failure reply flushes pending recipients with a failure and leaves a settled ask alone. -/
theorem fail_reply_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ a l', AskLifecycle.fail_reply l = ok (a, l') ∧
      absState l' (applyCompletionAction a first) (applyCompletionAction a second) =
        Spec.failReply (absState l first second) := by
  cases l with
  | mk outcome term =>
    cases first with
    | mk fp fr ff =>
      cases second with
      | mk sp sr sf =>
        cases outcome <;> cases fp <;> cases sp <;>
          exact ⟨_, _, rfl, rfl⟩

/- Informal: `AskLifecycle.expire` ignores terminated systems and already-settled asks,
and transitions live `Pending -> TimedOut` with `FlushTimeout`, matching `Spec.expire`. -/
theorem expire_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ a l', AskLifecycle.expire l = ok (a, l') ∧
      absState l' (applyCompletionAction a first) (applyCompletionAction a second) =
        Spec.expire (absState l first second) := by
  cases l with
  | mk outcome term =>
    cases first with
    | mk fp fr ff =>
      cases second with
      | mk sp sr sf =>
        cases term <;> cases outcome <;> cases fp <;> cases sp <;>
          exact ⟨_, _, rfl, rfl⟩

/- Informal: `AskLifecycle.terminate_system` sets `system_terminated := true`,
preserves `outcome`, and returns `true` iff the ask was live and `Pending`. -/
theorem terminate_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ discarded l', AskLifecycle.terminate_system l = ok (discarded, l') ∧
      discarded = (!l.system_terminated && absOutcome l.outcome == .pending) ∧
      absState l' first second = Spec.terminate (absState l first second) := by
  cases l with
  | mk outcome term =>
    cases term <;> cases outcome <;>
      exact ⟨_, _, rfl, rfl, rfl⟩

/-! ## Inductive invariant proofs for `AskPipeTimeout.Spec` -/

/- Informal: at `initState`, neither recipient is piped and both have 0 replies and 0 failures. -/
theorem init_preserves_invariant : Spec.invariant Spec.initState := by
  simp [Spec.invariant, Spec.received, Spec.initState, Spec.unpiped]

/- `pipe` gives an unpiped recipient a delivery of the matching kind if the ask has settled. -/
private theorem pipe_preserves_received (p : Spec.Piped) (outcome : Spec.Outcome)
    (hrec : Spec.received p outcome) (hunpiped : p.piped = false) :
    Spec.received (Spec.pipe p outcome) outcome := by
  rcases hrec with ⟨_, hfail, hrep⟩
  simp [hunpiped] at hfail hrep
  cases outcome <;>
    simp [Spec.received, Spec.pipe, Spec.deliver, Spec.isFailureOutcome, hunpiped, hrep, hfail]

/- Informal: `pipeFirst` updates `first` via `pipe` and leaves `second` and `outcome` unchanged. -/
theorem pipeFirst_preserves_invariant (s : Spec.PipeState)
    (hinv : Spec.invariant s) (hunpiped : s.first.piped = false) :
    Spec.invariant (Spec.pipeFirst s) := by
  exact ⟨pipe_preserves_received s.first s.outcome hinv.1 hunpiped, hinv.2⟩

/- Informal: `pipeSecond` updates `second` via `pipe` and leaves `first` and `outcome` unchanged. -/
theorem pipeSecond_preserves_invariant (s : Spec.PipeState)
    (hinv : Spec.invariant s) (hunpiped : s.second.piped = false) :
    Spec.invariant (Spec.pipeSecond s) := by
  exact ⟨hinv.1, pipe_preserves_received s.second s.outcome hinv.2 hunpiped⟩

/- A recipient piped before settlement moves from zero messages to one of the matching kind. -/
private theorem deliver_from_pending_preserves_received (p : Spec.Piped) (target : Spec.Outcome)
    (hrec : Spec.received p .pending) (htarget : target ≠ .pending) :
    Spec.received (if p.piped then Spec.deliver p target else p) target := by
  rcases hrec with ⟨_, hfail, hrep⟩
  simp [Spec.isFailureOutcome] at hfail hrep
  cases target <;> try exact absurd rfl htarget
  all_goals
    cases hp : p.piped <;>
      simp [Spec.received, Spec.deliver, Spec.isFailureOutcome, hp, hrep, hfail]

/- Informal: `complete s target` is a no-op if `s.outcome ≠ .pending`, and otherwise delivers
to each piped recipient once, preserving `invariant`. -/
private theorem complete_preserves_invariant (s : Spec.PipeState) (target : Spec.Outcome)
    (hinv : Spec.invariant s) (htarget : target ≠ .pending) :
    Spec.invariant (Spec.complete s target) := by
  cases ho : s.outcome with
  | pending =>
    have h1 : Spec.received s.first .pending := by rw [← ho]; exact hinv.1
    have h2 : Spec.received s.second .pending := by rw [← ho]; exact hinv.2
    simp only [Spec.complete, ho, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte, Spec.invariant]
    exact ⟨deliver_from_pending_preserves_received s.first target h1 htarget,
           deliver_from_pending_preserves_received s.second target h2 htarget⟩
  | replied =>
    simp only [Spec.complete, ho, Spec.invariant]
    exact hinv
  | failed =>
    simp only [Spec.complete, ho, Spec.invariant]
    exact hinv
  | timedOut =>
    simp only [Spec.complete, ho, Spec.invariant]
    exact hinv

/- Informal: `reply` is `complete s .replied`, which preserves `invariant`. -/
theorem reply_preserves_invariant (s : Spec.PipeState) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.reply s) :=
  complete_preserves_invariant s .replied hinv (by decide)

/- `failReply` settles with a failure using the same once-only completion rule. -/
theorem failReply_preserves_invariant (s : Spec.PipeState) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.failReply s) :=
  complete_preserves_invariant s .failed hinv (by decide)

/- Informal: `expire` is a no-op when `s.systemTerminated` is true, and `complete s .timedOut`
otherwise; both preserve `invariant`. -/
theorem expire_preserves_invariant (s : Spec.PipeState) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.expire s) := by
  unfold Spec.expire
  split
  · exact hinv
  · exact complete_preserves_invariant s .timedOut hinv (by decide)

/- Informal: `terminate` only flips `systemTerminated`, leaving `outcome`, `first`, and `second`
unchanged, so `invariant` is preserved trivially. -/
theorem terminate_preserves_invariant (s : Spec.PipeState) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.terminate s) :=
  hinv

/-! ## End-to-end invariant preservation for the extracted Rust transitions -/

theorem rust_pipe_first_preserves_invariant (l : AskLifecycle) (first second : Spec.Piped)
    (hinv : Spec.invariant (absState l first second)) (hunpiped : first.piped = false) :
    ∃ d, AskLifecycle.pipe l = ok d ∧
      Spec.invariant (absState l (applyPipeDelivery d first) second) := by
  obtain ⟨d, hd, href⟩ := pipe_first_refines l first second
  refine ⟨d, hd, ?_⟩
  rw [href]
  exact pipeFirst_preserves_invariant (absState l first second) hinv hunpiped

theorem rust_pipe_second_preserves_invariant (l : AskLifecycle) (first second : Spec.Piped)
    (hinv : Spec.invariant (absState l first second)) (hunpiped : second.piped = false) :
    ∃ d, AskLifecycle.pipe l = ok d ∧
      Spec.invariant (absState l first (applyPipeDelivery d second)) := by
  obtain ⟨d, hd, href⟩ := pipe_second_refines l first second
  refine ⟨d, hd, ?_⟩
  rw [href]
  exact pipeSecond_preserves_invariant (absState l first second) hinv hunpiped

theorem rust_reply_preserves_invariant (l : AskLifecycle) (first second : Spec.Piped)
    (hinv : Spec.invariant (absState l first second)) :
    ∃ a l', AskLifecycle.reply l = ok (a, l') ∧
      Spec.invariant (absState l' (applyCompletionAction a first) (applyCompletionAction a second)) := by
  obtain ⟨a, l', hstep, href⟩ := reply_refines l first second
  refine ⟨a, l', hstep, ?_⟩
  rw [href]
  exact reply_preserves_invariant (absState l first second) hinv

theorem rust_fail_reply_preserves_invariant (l : AskLifecycle) (first second : Spec.Piped)
    (hinv : Spec.invariant (absState l first second)) :
    ∃ a l', AskLifecycle.fail_reply l = ok (a, l') ∧
      Spec.invariant (absState l' (applyCompletionAction a first) (applyCompletionAction a second)) := by
  obtain ⟨a, l', hstep, href⟩ := fail_reply_refines l first second
  refine ⟨a, l', hstep, ?_⟩
  rw [href]
  exact failReply_preserves_invariant (absState l first second) hinv

theorem rust_expire_preserves_invariant (l : AskLifecycle) (first second : Spec.Piped)
    (hinv : Spec.invariant (absState l first second)) :
    ∃ a l', AskLifecycle.expire l = ok (a, l') ∧
      Spec.invariant (absState l' (applyCompletionAction a first) (applyCompletionAction a second)) := by
  obtain ⟨a, l', hstep, href⟩ := expire_refines l first second
  refine ⟨a, l', hstep, ?_⟩
  rw [href]
  exact expire_preserves_invariant (absState l first second) hinv

theorem rust_terminate_preserves_invariant (l : AskLifecycle) (first second : Spec.Piped)
    (hinv : Spec.invariant (absState l first second)) :
    ∃ discarded l', AskLifecycle.terminate_system l = ok (discarded, l') ∧
      Spec.invariant (absState l' first second) := by
  obtain ⟨discarded, l', hstep, _, href⟩ := terminate_refines l first second
  refine ⟨discarded, l', hstep, ?_⟩
  rw [href]
  exact terminate_preserves_invariant (absState l first second) hinv

end AskPipeTimeout.Proofs
