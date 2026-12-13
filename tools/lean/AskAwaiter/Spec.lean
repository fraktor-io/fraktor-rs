import HeavyQueueGuard
/-
The awaiter of an ask, translated from the Quint model
`crates/fraktor-actor/specs/ask_await.qnt` (#2449), which is checked by Quint Verify and replayed
against the Rust implementation by
`crates/fraktor-actor-kernel/src/kernel/pattern/ask_await_mbt_test.rs`.

What is translated (`NoWaker` of the model is `none` here):

| `ask_await.qnt`   | here              |
|-------------------|-------------------|
| `Awaiter`         | `Awaiter`         |
| `AwaiterStep`     | `Step`            |
| `pollAwaiter`     | `pollAwaiter`     |
| `settleAwaiter`   | `settleAwaiter`   |
| `releaseAwaiter`  | `releaseAwaiter`  |
| `kept`            | `kept`            |
| `oneWaker`        | `kept` returns at most one waker |
| `nothingKept`     | `NothingKeptAfterSettle`, `NothingKeptAfterRelease`, `ReadyKeepsNothing` |
| `noLostWakeup`    | `SettleWakesKept` |
-/

namespace AskAwaiter.Spec

/-- `Awaiter` of `ask_await.qnt`. -/
inductive Awaiter (W : Type) where
  | idle
  | waiting (waker : W)
  | settled
  deriving DecidableEq, Repr

/-- `AwaiterStep` of `ask_await.qnt`. -/
inductive Step (W : Type) where
  | ready (waker : W)
  | pending (released : Option W)
  deriving DecidableEq, Repr

variable {W : Type}

/-- `pollAwaiter`. -/
def pollAwaiter : Awaiter W → W → Awaiter W × Step W
  | .idle, waker => (.waiting waker, .pending none)
  | .waiting replaced, waker => (.waiting waker, .pending (some replaced))
  | .settled, waker => (.settled, .ready waker)

/-- `settleAwaiter`. -/
def settleAwaiter : Awaiter W → Awaiter W × Option W
  | .waiting waker => (.settled, some waker)
  | .idle => (.settled, none)
  | .settled => (.settled, none)

/-- `releaseAwaiter`. -/
def releaseAwaiter : Awaiter W → Awaiter W × Option W
  | .waiting waker => (.idle, some waker)
  | .idle => (.idle, none)
  | .settled => (.settled, none)

/-- `kept`: the waker the ask keeps. -/
def kept : Awaiter W → Option W
  | .waiting waker => some waker
  | .idle => none
  | .settled => none

/-- The wakers a step lets go of. -/
def Step.handedBack : Step W → Option W
  | .ready waker => some waker
  | .pending released => released

/-- `nothingKept` after the ask settles. -/
def NothingKeptAfterSettle (a : Awaiter W) : Prop := kept (settleAwaiter a).1 = none

/-- `nothingKept` after the future is dropped. -/
def NothingKeptAfterRelease (a : Awaiter W) : Prop := kept (releaseAwaiter a).1 = none

/-- A poll of a settled ask keeps no waker and returns its result. -/
def ReadyKeepsNothing (waker : W) : Prop :=
  pollAwaiter (.settled : Awaiter W) waker = (.settled, .ready waker)

/-- `noLostWakeup`: settling hands back exactly the waker the ask kept, to wake. -/
def SettleWakesKept (a : Awaiter W) : Prop := (settleAwaiter a).2 = kept a

end AskAwaiter.Spec
