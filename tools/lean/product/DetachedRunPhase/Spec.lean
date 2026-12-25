/-
Pure phase transitions of a detached future run, translated from the Quint model
`crates/actor/kernel/specs/impl/detached_future_impl.qnt` (#2587, #2684), which is checked by
Quint Verify and replayed against the Rust code by
`crates/actor/kernel/src/kernel/pattern/detached/detached_future_mbt_test.rs`.
The model cites Pekko v2.0.0:
- `actor/src/main/scala/org/apache/pekko/actor/ActorCell.scala:177`
- `actor/src/main/scala/org/apache/pekko/dispatch/AbstractDispatcher.scala:58-63, 208-218`
- `actor/src/main/scala/org/apache/pekko/dispatch/Dispatcher.scala:103-118`
- `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala:280-294`

What is translated:

| `detached_future.qnt` / domain invariant                 | here                          |
|----------------------------------------------------------|-------------------------------|
| `Waiting` / `Scheduled` / `Polling` / `Woken` / `Ended`  | `Phase`                       |
| `wake` hand-over decision                                | `wakeStep`                    |
| `pollBegins` admission                                   | `pollBeginsStep`              |
| `pollPends` continuation / release decision              | `pollPendsStep`               |
| `turnLost` recovery                                      | `turnLostStep`                |
| `release` (refusal / system stop)                        | `releaseStep`                 |
| `oneTurnAtATime` (only waiting hands over on wake)       | `OnlyWaitingHandsOverOnWake`  |
| `oneTurnAtATime` (only scheduled begins a poll)          | `OnlyScheduledBeginsPoll`     |
| `noWakeIsLost` (wake during poll yields `Again`)         | `WakeDuringPollIsKept`        |
| `workGoesOnlyAtItsEnd` (ended stays ended, never polls)  | `EndedStaysEnded`             |
| `turnLost` re-enables a later wake                       | `LostTurnReenablesWake`       |
| `workIsLetGo` (release drops non-polling work now, else at poll end) | `ReleaseDropsOnce` |
-/

namespace DetachedRunPhase.Spec

/-- The five phases of a detached future run. -/
inductive Phase where
  | waiting
  | scheduled
  | polling
  | woken
  | ended
  deriving DecidableEq, Repr

/-- What the polling turn does after a pending poll. -/
inductive PollEnd where
  | again
  | wait
  | release
  deriving DecidableEq, Repr

/-- `wake`: only waiting work hands a new poll over; a wake during a poll
records `woken` so the next poll runs when this one ends. -/
def wakeStep : Phase → Phase × Bool
  | .waiting => (.scheduled, true)
  | .scheduled => (.scheduled, false)
  | .polling => (.woken, false)
  | .woken => (.woken, false)
  | .ended => (.ended, false)

/-- `pollBegins`: only a scheduled poll begins polling. -/
def pollBeginsStep : Phase → Phase × Bool
  | .scheduled => (.polling, true)
  | phase => (phase, false)

/-- `pollPends`: a poll that leaves the future pending either schedules again
when woken meanwhile, returns to waiting, or releases work that ended during
the poll. -/
def pollPendsStep : Phase → Phase × PollEnd
  | .woken => (.scheduled, .again)
  | .polling => (.waiting, .wait)
  | .ended => (.ended, .release)
  | phase => (phase, .wait)

/-- `turnLost`: if the executor drops a scheduled poll without running it,
return to `waiting` so a later wake schedules another poll. -/
def turnLostStep : Phase → Phase
  | .scheduled => .waiting
  | phase => phase

/-- `release`: ending the work transitions every phase to `ended` and releases
immediately iff no poll currently holds the work and it was not already ended. -/
def releaseStep : Phase → Phase × Bool
  | .waiting => (.ended, true)
  | .scheduled => (.ended, true)
  | _ => (.ended, false)

/-- Only `waiting` hands a poll over on wake, so at most one poll is in flight. -/
def OnlyWaitingHandsOverOnWake (wake : Phase → Phase × Bool) : Prop :=
  ∀ phase, (wake phase).2 = true ↔ phase = .waiting

/-- Only `scheduled` begins polling. -/
def OnlyScheduledBeginsPoll (begins : Phase → Phase × Bool) : Prop :=
  ∀ phase, (begins phase).2 = true ↔ phase = .scheduled

/-- A wake during a poll is never lost: it transitions to `woken` and the end
of that pending poll schedules another poll (`again`). -/
def WakeDuringPollIsKept (wake : Phase → Phase × Bool) (pends : Phase → Phase × PollEnd) : Prop :=
  pends (wake .polling).1 = (.scheduled, .again)

/-- Once `ended`, neither a wake nor a poll start reactivates the work. -/
def EndedStaysEnded (wake : Phase → Phase × Bool) (begins : Phase → Phase × Bool)
    (lost : Phase → Phase) : Prop :=
  wake .ended = (.ended, false) ∧ begins .ended = (.ended, false) ∧ lost .ended = .ended

/-- Losing a scheduled turn returns to `waiting`, enabling a subsequent wake to
schedule a replacement poll; all other phases are unchanged. -/
def LostTurnReenablesWake (lost : Phase → Phase) (wake : Phase → Phase × Bool) : Prop :=
  (wake (lost .scheduled) = (.scheduled, true)) ∧
    ∀ phase, phase ≠ .scheduled → lost phase = phase

/-- Releasing always moves to `ended`, releases immediately iff in `waiting` or
`scheduled`, and when released during a poll (`polling` or `woken`), the poll's
pending end releases the work; no other phase releases at pending poll end. -/
def ReleaseDropsOnce (rel : Phase → Phase × Bool) (pends : Phase → Phase × PollEnd) : Prop :=
  (∀ phase, (rel phase).1 = .ended) ∧
    (∀ phase, (rel phase).2 = true ↔ (phase = .waiting ∨ phase = .scheduled)) ∧
    (∀ phase, (pends phase).2 = .release ↔ phase = .ended) ∧
    (pends (rel .polling).1).2 = .release ∧
    (pends (rel .woken).1).2 = .release

end DetachedRunPhase.Spec
