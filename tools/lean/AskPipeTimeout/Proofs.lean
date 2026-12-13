import HeavyQueueGuard
/-
Proofs about `AskLifecycle` (`crates/fraktor-actor-kernel-domain/src/pattern/ask_lifecycle.rs`,
#1703, #164) against the Spec translated from `crates/fraktor-actor/specs/ask_pipe_timeout.qnt`:

| `ask_pipe_timeout.qnt`     | theorem |
|----------------------------|---------|
| `init`                     | `init_refines`, `init_preserves_invariant` |
| `pipeFirst`                | `pipe_first_refines`, `pipeFirst_preserves_invariant`, `rust_pipe_first_preserves_invariant` |
| `pipeSecond`               | `pipe_second_refines`, `pipeSecond_preserves_invariant`, `rust_pipe_second_preserves_invariant` |
| `reply`                    | `reply_refines`, `reply_preserves_invariant`, `rust_reply_preserves_invariant` |
| `failReply`                | `fail_reply_refines`, `failReply_preserves_invariant`, `rust_fail_reply_preserves_invariant` |
| `expire`                   | `expire_refines`, `expire_preserves_invariant`, `rust_expire_preserves_invariant` |
| `look`                     | `look_refines`, `look_preserves_invariant`, `rust_look_preserves_invariant` |
| `dispatch`                 | `dispatch_preserves_invariant` |
| `terminate`                | `terminate_refines`, `terminate_preserves_invariant`, `rust_terminate_preserves_invariant` |
| `invariant` (`received`, `observerDeliveries = 0`) | `init_preserves_invariant` and all transition preservation theorems |
| `can_expire` / `is_completed` | `can_expire_spec`, `is_completed_spec` |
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
    systemTerminated := l.system_terminated
    observerDeliveries := 0 }

/-- Applies a Rust `AskPipeDelivery` decision to one recipient slot. -/
def applyPipeDelivery (d : AskPipeDelivery) (p : Spec.Piped) : Spec.Piped :=
  if p.piped then p
  else match d with
    | .Queue => { p with piped := true }
    | .DeliverReply => { p with piped := true, replies := p.replies + 1 }
    | .DeliverFailure => { p with piped := true, failures := p.failures + 1 }
    | .DeliverTimeout => { p with piped := true, queued := p.queued + 1 }

/-- Applies a Rust `AskCompletionAction` flush decision to one recipient slot. -/
def applyCompletionAction (a : AskCompletionAction) (p : Spec.Piped) : Spec.Piped :=
  if !p.piped then p
  else match a with
    | .Ignored => p
    | .FlushReply => { p with replies := p.replies + 1 }
    | .FlushFailure => { p with failures := p.failures + 1 }
    | .FlushTimeout => { p with queued := p.queued + 1 }

/-! ## Refinement: Rust `AskLifecycle` matches `AskPipeTimeout.Spec` -/

theorem init_refines :
    ∃ l, AskLifecycle.new = ok l ∧ absState l Spec.unpiped Spec.unpiped = Spec.initState := by
  exact ⟨{ outcome := .Pending, system_terminated := false }, rfl, rfl⟩

theorem settled_refines (outcome : AskOutcomeKind) :
    ∃ l, AskLifecycle.settled outcome = ok l ∧
      absState l Spec.unpiped Spec.unpiped = { Spec.initState with outcome := absOutcome outcome } := by
  exact ⟨{ outcome := outcome, system_terminated := false }, rfl, rfl⟩

theorem is_completed_spec (l : AskLifecycle) :
    AskLifecycle.is_completed l = ok (absOutcome l.outcome != .pending) := by
  cases l with
  | mk outcome term =>
    cases outcome <;> rfl

theorem can_expire_spec (l : AskLifecycle) :
    AskLifecycle.can_expire l = ok (!l.system_terminated && absOutcome l.outcome == .pending) := by
  cases l with
  | mk outcome term =>
    cases term <;> cases outcome <;> rfl

private theorem pipe_slot_refines (l : AskLifecycle) (p : Spec.Piped) :
    ∃ d, AskLifecycle.pipe l = ok d ∧
      applyPipeDelivery d p = Spec.pipe p (absOutcome l.outcome) := by
  cases l with
  | mk outcome term =>
    cases p with
    | mk piped queued replies failures =>
      cases piped <;> cases outcome <;>
        exact ⟨_, rfl, rfl⟩

theorem pipe_first_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ d, AskLifecycle.pipe l = ok d ∧
      absState l (applyPipeDelivery d first) second =
        Spec.pipeFirst (absState l first second) := by
  obtain ⟨d, hd, hslot⟩ := pipe_slot_refines l first
  refine ⟨d, hd, ?_⟩
  simp [absState, Spec.pipeFirst, hslot]

theorem pipe_second_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ d, AskLifecycle.pipe l = ok d ∧
      absState l first (applyPipeDelivery d second) =
        Spec.pipeSecond (absState l first second) := by
  obtain ⟨d, hd, hslot⟩ := pipe_slot_refines l second
  refine ⟨d, hd, ?_⟩
  simp [absState, Spec.pipeSecond, hslot]

theorem reply_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ a l', AskLifecycle.reply l = ok (a, l') ∧
      absState l' (applyCompletionAction a first) (applyCompletionAction a second) =
        Spec.reply (absState l first second) := by
  cases l with
  | mk outcome term =>
    cases first with
    | mk fp fq fr ff =>
      cases second with
      | mk sp sq sr sf =>
        cases outcome <;> cases fp <;> cases sp <;>
          exact ⟨_, _, rfl, rfl⟩

theorem fail_reply_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ a l', AskLifecycle.fail_reply l = ok (a, l') ∧
      absState l' (applyCompletionAction a first) (applyCompletionAction a second) =
        Spec.failReply (absState l first second) := by
  cases l with
  | mk outcome term =>
    cases first with
    | mk fp fq fr ff =>
      cases second with
      | mk sp sq sr sf =>
        cases outcome <;> cases fp <;> cases sp <;>
          exact ⟨_, _, rfl, rfl⟩

theorem expire_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ a l', AskLifecycle.expire l = ok (a, l') ∧
      absState l' (applyCompletionAction a first) (applyCompletionAction a second) =
        Spec.expire (absState l first second) := by
  cases l with
  | mk outcome term =>
    cases first with
    | mk fp fq fr ff =>
      cases second with
      | mk sp sq sr sf =>
        cases term <;> cases outcome <;> cases fp <;> cases sp <;>
          exact ⟨_, _, rfl, rfl⟩

theorem look_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ a l', AskLifecycle.expire l = ok (a, l') ∧
      absState l' (applyCompletionAction a first) (applyCompletionAction a second) =
        Spec.look (absState l first second) :=
  expire_refines l first second

theorem terminate_refines (l : AskLifecycle) (first second : Spec.Piped) :
    ∃ discarded l', AskLifecycle.terminate_system l = ok (discarded, l') ∧
      discarded = (!l.system_terminated && absOutcome l.outcome == .pending) ∧
      absState l' first second = Spec.terminate (absState l first second) := by
  cases l with
  | mk outcome term =>
    cases term <;> cases outcome <;>
      exact ⟨_, _, rfl, rfl, rfl⟩

/-! ## Inductive invariant proofs for `AskPipeTimeout.Spec` -/

theorem init_preserves_invariant : Spec.invariant Spec.initState := by
  simp [Spec.invariant, Spec.received, Spec.initState, Spec.unpiped]

private theorem pipe_preserves_received (p : Spec.Piped) (outcome : Spec.Outcome)
    (hrec : Spec.received p outcome) (hunpiped : p.piped = false) :
    Spec.received (Spec.pipe p outcome) outcome := by
  rcases hrec with ⟨htot, hfail, hq, hrep⟩
  simp [hunpiped] at htot hfail hrep
  have hf : p.failures = 0 := by omega
  have hqz : p.queued = 0 := by omega
  cases outcome <;>
    simp [Spec.received, Spec.pipe, Spec.deliver, Spec.isFailureOutcome, hunpiped, hrep, hf, hqz]

theorem pipeFirst_preserves_invariant (s : Spec.PipeState)
    (hinv : Spec.invariant s) (hunpiped : s.first.piped = false) :
    Spec.invariant (Spec.pipeFirst s) := by
  exact ⟨pipe_preserves_received s.first s.outcome hinv.1 hunpiped, hinv.2.1, hinv.2.2⟩

theorem pipeSecond_preserves_invariant (s : Spec.PipeState)
    (hinv : Spec.invariant s) (hunpiped : s.second.piped = false) :
    Spec.invariant (Spec.pipeSecond s) := by
  exact ⟨hinv.1, pipe_preserves_received s.second s.outcome hinv.2.1 hunpiped, hinv.2.2⟩

private theorem deliver_from_pending_preserves_received (p : Spec.Piped) (target : Spec.Outcome)
    (hrec : Spec.received p .pending) (htarget : target ≠ .pending) :
    Spec.received (if p.piped then Spec.deliver p target else p) target := by
  rcases hrec with ⟨htot, hfail, hq, hrep⟩
  simp [Spec.isFailureOutcome] at htot hfail hrep
  have hf : p.failures = 0 := by omega
  have hqz : p.queued = 0 := by omega
  cases target <;> try exact absurd rfl htarget
  all_goals
    cases hp : p.piped <;>
      simp [Spec.received, Spec.deliver, Spec.isFailureOutcome, hp, hrep, hf, hqz]

private theorem complete_preserves_invariant (s : Spec.PipeState) (target : Spec.Outcome)
    (hinv : Spec.invariant s) (htarget : target ≠ .pending) :
    Spec.invariant (Spec.complete s target) := by
  cases ho : s.outcome with
  | pending =>
    have h1 : Spec.received s.first .pending := by rw [← ho]; exact hinv.1
    have h2 : Spec.received s.second .pending := by rw [← ho]; exact hinv.2.1
    simp only [Spec.complete, ho, bne_self_eq_false, Bool.false_eq_true, ↓reduceIte, Spec.invariant]
    exact ⟨deliver_from_pending_preserves_received s.first target h1 htarget,
           deliver_from_pending_preserves_received s.second target h2 htarget,
           hinv.2.2⟩
  | replied =>
    simp only [Spec.complete, ho, Spec.invariant]
    exact hinv
  | failed =>
    simp only [Spec.complete, ho, Spec.invariant]
    exact hinv
  | timedOut =>
    simp only [Spec.complete, ho, Spec.invariant]
    exact hinv

theorem reply_preserves_invariant (s : Spec.PipeState) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.reply s) :=
  complete_preserves_invariant s .replied hinv (by decide)

theorem failReply_preserves_invariant (s : Spec.PipeState) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.failReply s) :=
  complete_preserves_invariant s .failed hinv (by decide)

theorem expire_preserves_invariant (s : Spec.PipeState) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.expire s) := by
  unfold Spec.expire
  split
  · exact hinv
  · exact complete_preserves_invariant s .timedOut hinv (by decide)

theorem look_preserves_invariant (s : Spec.PipeState) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.look s) :=
  expire_preserves_invariant s hinv

private theorem drain_preserves_received (p : Spec.Piped) (outcome : Spec.Outcome)
    (hrec : Spec.received p outcome) :
    Spec.received (Spec.drain p) outcome := by
  rcases hrec with ⟨htot, hfail, _, hrep⟩
  refine ⟨?_, ?_, Or.inl rfl, hrep⟩
  · simpa [Spec.drain, Nat.add_assoc] using htot
  · simpa [Spec.drain] using hfail

theorem dispatch_preserves_invariant (s : Spec.PipeState) (hinv : Spec.invariant s) :
    Spec.invariant (Spec.dispatch s) := by
  exact ⟨drain_preserves_received s.first s.outcome hinv.1,
         drain_preserves_received s.second s.outcome hinv.2.1,
         hinv.2.2⟩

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

theorem rust_look_preserves_invariant (l : AskLifecycle) (first second : Spec.Piped)
    (hinv : Spec.invariant (absState l first second)) :
    ∃ a l', AskLifecycle.expire l = ok (a, l') ∧
      Spec.invariant (absState l' (applyCompletionAction a first) (applyCompletionAction a second)) := by
  obtain ⟨a, l', hstep, href⟩ := look_refines l first second
  refine ⟨a, l', hstep, ?_⟩
  rw [href]
  exact look_preserves_invariant (absState l first second) hinv

theorem rust_terminate_preserves_invariant (l : AskLifecycle) (first second : Spec.Piped)
    (hinv : Spec.invariant (absState l first second)) :
    ∃ discarded l', AskLifecycle.terminate_system l = ok (discarded, l') ∧
      Spec.invariant (absState l' first second) := by
  obtain ⟨discarded, l', hstep, _, href⟩ := terminate_refines l first second
  refine ⟨discarded, l', hstep, ?_⟩
  rw [href]
  exact terminate_preserves_invariant (absState l first second) hinv

end AskPipeTimeout.Proofs
