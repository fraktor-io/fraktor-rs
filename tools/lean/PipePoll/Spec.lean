import HeavyQueueGuard
/-
The poller of a piped future, translated from the Quint model
`crates/fraktor-actor-typed/specs/typed_pipe_to_self.qnt` (#2468), which is checked by
Quint Verify and replayed against the Rust code by
`crates/fraktor-testkit-typed/tests/typed_pipe_to_self_mbt_test.rs`.
The model names the lines of Pekko v2.0.0
`actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/ActorContextImpl.scala`
it follows (280-294).

What is translated:

| `typed_pipe_to_self.qnt`                                   | here                       |
|------------------------------------------------------------|----------------------------|
| `Idle` / `Scheduled` / `Polling` / `Notified` / `Done`     | `State`                    |
| `wakeStep`                                                 | `wakeStep`                 |
| `pollStartStep`                                            | `pollStartStep`            |
| `pollEndStep`                                              | `pollEndStep`              |
| `runDropStep`                                              | `runDropStep`              |
| `stopStep`                                                 | `stopStep`                 |
| `pendingPollEndStep`                                       | `pendingPollEndStep`       |
| `onlyIdleSchedulesOnWake`                                  | `OnlyIdleSchedulesOnWake`  |
| `onlyScheduledRunPolls`                                    | `OnlyScheduledRunPolls`    |
| `wakeDuringPollIsKept`                                     | `WakeDuringPollIsKept`     |
| `doneStaysDone`                                            | `DoneStaysDone`            |
| `aDroppedRunReleases`                                      | `ADroppedRunReleases`      |
| `aSystemStopReleases`                                      | `ASystemStopReleases`      |
| `aRunReleasesOnlyWhenStoppedDuringItsPoll`                 | `ARunReleasesOnlyWhenStoppedDuringItsPoll` |
-/

namespace PipePoll.Spec

/-- The states of the poller (`PollerStates`). -/
inductive State where
  | idle
  | scheduled
  | polling
  | notified
  | done
  deriving DecidableEq, Repr

/-- `wakeStep`: the state after a wake, and whether the waker hands a run
over. -/
def wakeStep : State → State × Bool
  | .idle => (.scheduled, true)
  | .scheduled => (.scheduled, false)
  | .polling => (.notified, false)
  | .notified => (.notified, false)
  | .done => (.done, false)

/-- `pollStartStep`: the state when a run starts, and whether it polls. -/
def pollStartStep : State → State × Bool
  | .scheduled => (.polling, true)
  | state => (state, false)

/-- `pollEndStep`: the state after a poll ended `ready` or not, and whether
the run hands another run over. -/
def pollEndStep (state : State) (ready : Bool) : State × Bool :=
  if ready then (.done, false)
  else match state with
    | .notified => (.scheduled, true)
    | .polling => (.idle, false)
    | other => (other, false)

/-- `runDropStep`: the state when the run handed over is dropped before it
runs, and whether the poller releases the future. -/
def runDropStep : State → State × Bool
  | .scheduled => (.done, true)
  | state => (state, false)

/-- `stopStep`: the state when the system that polls the future stops, and
whether the poller releases the future now. -/
def stopStep : State → State × Bool
  | .idle => (.done, true)
  | .scheduled => (.done, true)
  | _ => (.done, false)

/-- What a run does after a poll that left the future pending. -/
inductive PollEnd where
  | again
  | wait
  | release
  deriving DecidableEq, Repr

/-- `pendingPollEndStep`: the state after a poll ended pending, and what the
run that polled does next, from the state the poll ends in. -/
def pendingPollEndStep : State → State × PollEnd
  | .notified => (.scheduled, .again)
  | .polling => (.idle, .wait)
  | .done => (.done, .release)
  | state => (state, .wait)

/-- `onlyIdleSchedulesOnWake`: only an idle poller hands a run over on a
wake, so at most one run is outstanding. -/
def OnlyIdleSchedulesOnWake (wake : State → State × Bool) : Prop :=
  ∀ state, (wake state).2 = true ↔ state = .idle

/-- `onlyScheduledRunPolls`: only the run handed over polls the future. -/
def OnlyScheduledRunPolls (start : State → State × Bool) : Prop :=
  ∀ state, (start state).2 = true ↔ state = .scheduled

/-- `wakeDuringPollIsKept`: a wake during a poll hands another run over when
the poll ends pending. -/
def WakeDuringPollIsKept (wake : State → State × Bool) (pollEnd : State → Bool → State × Bool) : Prop :=
  pollEnd (wake .polling).1 false = (.scheduled, true)

/-- `doneStaysDone`: a done poller stays done and is not polled again. -/
def DoneStaysDone (wake : State → State × Bool) (start : State → State × Bool) : Prop :=
  (wake .done).1 = .done ∧ (start .done).2 = false

/-- `aDroppedRunReleases`: a dropped run leaves the poller done and releases
the future, and only the run handed over does. -/
def ADroppedRunReleases (drop : State → State × Bool) : Prop :=
  drop .scheduled = (.done, true) ∧ ∀ state, (drop state).2 = true ↔ state = .scheduled

/-- `aSystemStopReleases`: a system stop leaves every poller done, releases
now only a future that is not being polled, and a poll that ends pending
after it leaves the poller done. -/
def ASystemStopReleases (stop : State → State × Bool) (pollEnd : State → Bool → State × Bool) : Prop :=
  (∀ state, (stop state).1 = .done) ∧
    (∀ state, (stop state).2 = true ↔ (state = .idle ∨ state = .scheduled)) ∧
    pollEnd .done false = (.done, false)

/-- `aRunReleasesOnlyWhenStoppedDuringItsPoll`: a run releases the future at
the end of a pending poll only when the poller is done then, which a stop
during the poll leaves it, and the end moves the state as `pollEndStep`
does. -/
def ARunReleasesOnlyWhenStoppedDuringItsPoll (pendingEnd : State → State × PollEnd)
    (stop : State → State × Bool) (pollEnd : State → Bool → State × Bool) : Prop :=
  (∀ state, (pendingEnd state).2 = .release ↔ state = .done) ∧
    (pendingEnd (stop .polling).1).2 = .release ∧
    ∀ state, (pendingEnd state).1 = (pollEnd state false).1

end PipePoll.Spec
