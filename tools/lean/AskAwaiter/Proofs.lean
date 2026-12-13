import HeavyQueueGuard
/-
Proofs about `AskAwaiter::poll`, `settle` and `release`
(`crates/fraktor-actor-kernel-domain/src/pattern/ask_awaiter.rs`, #2449), against the Spec
translated from `crates/fraktor-actor/specs/ask_await.qnt`:

| `ask_await.qnt`   | theorem                        |
|-------------------|--------------------------------|
| `pollAwaiter`     | `poll_refines`                 |
| `settleAwaiter`   | `settle_refines`               |
| `releaseAwaiter`  | `release_refines`              |
| `nothingKept`     | `nothing_kept_after_settle`, `nothing_kept_after_release`, `ready_keeps_nothing` |
| `noLostWakeup`    | `settle_wakes_kept`            |
| `oneWaker`        | `pending_poll_keeps_latest`    |
| `releaseAwaiter`  | `release_hands_back_kept`      |
| `Settled` stays  | `settled_absorbs`              |
-/
import RestartHistory.Funs
import AskAwaiter.Spec

namespace AskAwaiter.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_kernel_domain
open AskAwaiter.Spec

variable {W : Type}

/-- Abstraction map from the Aeneas-extracted Rust enum `AskAwaiter` to `Spec.Awaiter`. -/
def absAwaiter : pattern.ask_awaiter.AskAwaiter W → Awaiter W
  | .Idle => .idle
  | .Waiting waker => .waiting waker
  | .Settled => .settled

/-- Abstraction map from the Aeneas-extracted Rust enum `AwaiterPoll` to `Spec.Step`. -/
def absStep : pattern.awaiter_poll.AwaiterPoll W → Step W
  | .Ready waker => .ready waker
  | .Pending released => .pending released

/- Informal: `AskAwaiter::poll` matches on the same three states as `pollAwaiter`, returns the
same state and step in each, and never fails. -/
theorem poll_refines (a : pattern.ask_awaiter.AskAwaiter W) (waker : W) :
    ∃ next step,
      pattern.ask_awaiter.AskAwaiter.poll a waker = ok (next, step) ∧
      (absAwaiter next, absStep step) = pollAwaiter (absAwaiter a) waker := by
  cases a <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: `AskAwaiter::settle` matches `settleAwaiter` branch by branch and never fails. -/
theorem settle_refines (a : pattern.ask_awaiter.AskAwaiter W) :
    ∃ next woken,
      pattern.ask_awaiter.AskAwaiter.settle a = ok (next, woken) ∧
      (absAwaiter next, woken) = settleAwaiter (absAwaiter a) := by
  cases a <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: `AskAwaiter::release` matches `releaseAwaiter` branch by branch and never fails. -/
theorem release_refines (a : pattern.ask_awaiter.AskAwaiter W) :
    ∃ next released,
      pattern.ask_awaiter.AskAwaiter.release a = ok (next, released) ∧
      (absAwaiter next, released) = releaseAwaiter (absAwaiter a) := by
  cases a <;> exact ⟨_, _, rfl, rfl⟩

/- Informal: every branch of `settleAwaiter` ends in `settled`, which keeps no waker. -/
theorem nothing_kept_after_settle (a : Awaiter W) : NothingKeptAfterSettle a := by
  cases a <;> rfl

/- Informal: `releaseAwaiter` ends in `idle` or stays `settled`; neither keeps a waker. -/
theorem nothing_kept_after_release (a : Awaiter W) : NothingKeptAfterRelease a := by
  cases a <;> rfl

/- Informal: the `settled` branch of `pollAwaiter` returns the poll's waker as `ready`. -/
theorem ready_keeps_nothing (waker : W) : ReadyKeepsNothing waker := rfl

/- Informal: `settleAwaiter` hands back the waker of `waiting` and nothing otherwise, which is
what `kept` reads, so the waker of the last pending poll is the one woken. -/
theorem settle_wakes_kept (a : Awaiter W) : SettleWakesKept a := by
  cases a <;> rfl

/- Informal: on a pending ask, `pollAwaiter` keeps only the new waker and hands back the one kept
before, so at most one waker is kept and none is lost. -/
theorem pending_poll_keeps_latest (a : Awaiter W) (waker : W) (pending : a ≠ .settled) :
    kept (pollAwaiter a waker).1 = some waker ∧
      (pollAwaiter a waker).2 = .pending (kept a) := by
  cases a with
  | idle => exact ⟨rfl, rfl⟩
  | waiting _ => exact ⟨rfl, rfl⟩
  | settled => exact absurd rfl pending

/- Informal: `releaseAwaiter` hands back exactly the waker `kept` reads. -/
theorem release_hands_back_kept (a : Awaiter W) : (releaseAwaiter a).2 = kept a := by
  cases a <;> rfl

/- Informal: no transition leaves `settled`, so the ask's result is decided once. -/
theorem settled_absorbs (waker : W) :
    (pollAwaiter (.settled : Awaiter W) waker).1 = .settled ∧
      (settleAwaiter (.settled : Awaiter W)).1 = .settled ∧
      (releaseAwaiter (.settled : Awaiter W)).1 = .settled :=
  ⟨rfl, rfl, rfl⟩

end AskAwaiter.Proofs
