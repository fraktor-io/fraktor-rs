import HeavyQueueGuard
/-
The receive timeout state machine, translated from the Quint model
`crates/fraktor-actor/specs/receive_timeout.qnt` (#1704), which is checked by Quint Verify
and replayed against the Rust code by
`crates/fraktor-actor-kernel/src/kernel/executor/receive_timeout_mbt_test.rs`.
The model follows Pekko v2.0.0 `dungeon.ReceiveTimeout` (`ReceiveTimeout.scala`) and
`ActorCell.invoke` (`ActorCell.scala`).

What is translated (pure state-machine scope, excluding mailbox delivery, PoisonPill
zero-timeout stop, and FSM startup order):

| `receive_timeout.qnt`              | here                          |
|------------------------------------|-------------------------------|
| `Setting`, `Task`, `Action`        | `Setting`, `Task`, `Action`   |
| `checked(s, t, reschedule)`        | `checked`                     |
| `init`                             | `initState`                   |
| `setTimeout(s)`                    | `setTimeout`                  |
| `setTimeoutNotInfluencing(s)`      | `setTimeoutNotInfluencing`    |
| `setTimeoutIn(s, influences, a)`   | `setTimeoutIn`                |
| `gatedCheck(on, s, t, reschedule)` | `gatedCheck`                  |
| `processInfluencing`               | `processInfluencing`          |
| `processNotInfluencing`            | `processNotInfluencing`       |
| `deadlineComes`                    | `deadlineComes`               |
| `childTerminated(change, s)`       | `childTerminated`             |
| `restart`                          | `restart`                     |
| `stop`                             | `stop`                        |
| `scheduledOnlyWhenFinite`          | `ScheduledOnlyWhenFinite`     |
| `oneMessagePerFiring`              | `OneMessagePerFiring`         |
| `notInfluencingKeepsDeadline`      | `NotInfluencingKeepsDeadline` |
| `influencingReschedules`           | `InfluencingReschedules`      |
| `setTimeoutMatchesTask`            | `SetTimeoutMatchesTask`       |
| `stoppedHasNoDeadline`             | `StoppedHasNoDeadline`        |
| `childTerminatedKeepsTask`         | `ChildTerminatedKeepsTask`    |
| `unarmedHasNoState`                | `UnarmedHasNoState`           |

`armed` is the cell's record that the actor set a receive timeout (#2322): a message of an
actor that is not armed is neither cancelled nor checked.
-/

namespace ReceiveTimeout.Spec

/-- `type Setting = Undefined | Infinite | Finite`. -/
inductive Setting where
  | undefined
  | infinite
  | finite
  deriving DecidableEq, Repr

/-- `type Task = Empty | Scheduled | Fired`. -/
inductive Task where
  | empty
  | scheduled
  | fired
  deriving DecidableEq, Repr

/-- Pure state-machine actions of `receive_timeout.qnt`. -/
inductive Action where
  | init
  | setTimeout (s : Setting)
  | setTimeoutNotInfluencing (s : Setting)
  | processInfluencing
  | processNotInfluencing
  | deadlineComes
  | childTerminated (change : Bool) (hookSetting : Setting)
  | restart
  | stop
  deriving DecidableEq, Repr

/-- Pure state variables of `receive_timeout.qnt`. -/
structure State where
  setting : Setting
  task : Task
  epoch : Nat
  firesThisEpoch : Nat
  alive : Bool
  lastAction : Action
  prevTask : Task
  prevEpoch : Nat
  settingUnchecked : Bool
  armed : Bool
  deriving DecidableEq, Repr

/-- `pure def checked(s: Setting, t: Task, reschedule: bool): (Task, int)`. -/
def checked (s : Setting) (t : Task) (reschedule : Bool) : Task × Nat :=
  match s with
  | .finite => if reschedule || t == .empty then (.scheduled, 1) else (t, 0)
  | .undefined => (.empty, 0)
  | .infinite => (.empty, 0)

/-- `pure def gatedCheck(on, s, t, reschedule)`: the check of a message that left the setting
alone, skipped for an actor that is not armed. -/
def gatedCheck (on : Bool) (s : Setting) (t : Task) (reschedule : Bool) : Task × Nat :=
  if on then checked s (if reschedule then .empty else t) reschedule else (t, 0)

/-- `action init`. -/
def initState : State :=
  { setting := .undefined
    task := .empty
    epoch := 0
    firesThisEpoch := 0
    alive := true
    lastAction := .init
    prevTask := .empty
    prevEpoch := 0
    settingUnchecked := false
    armed := false }

/-- `action setTimeoutIn(s, influences, actionTaken)`. Precondition: `st.alive = true`. -/
def setTimeoutIn (st : State) (s : Setting) (influences : Bool) (actionTaken : Action) : State :=
  let after := checked s (if st.armed && influences then .empty else st.task) true
  { setting := s
    task := after.1
    epoch := st.epoch + after.2
    firesThisEpoch := if after.2 > 0 then 0 else st.firesThisEpoch
    alive := st.alive
    lastAction := actionTaken
    prevTask := st.task
    prevEpoch := st.epoch
    settingUnchecked := false
    armed := true }

/-- `action setTimeout(s)`. Precondition: `st.alive = true`. -/
def setTimeout (st : State) (s : Setting) : State :=
  setTimeoutIn st s true (.setTimeout s)

/-- `action setTimeoutNotInfluencing(s)`. Precondition: `st.alive = true`. -/
def setTimeoutNotInfluencing (st : State) (s : Setting) : State :=
  setTimeoutIn st s false (.setTimeoutNotInfluencing s)

/-- `action processInfluencing`. Precondition: `st.alive = true`. -/
def processInfluencing (st : State) : State :=
  let after := gatedCheck st.armed st.setting st.task true
  { setting := st.setting
    task := after.1
    epoch := st.epoch + after.2
    firesThisEpoch := if after.2 > 0 then 0 else st.firesThisEpoch
    alive := st.alive
    lastAction := .processInfluencing
    prevTask := st.task
    prevEpoch := st.epoch
    settingUnchecked := false
    armed := st.armed }

/-- `action processNotInfluencing`. Precondition: `st.alive = true`. -/
def processNotInfluencing (st : State) : State :=
  let after := gatedCheck st.armed st.setting st.task false
  { setting := st.setting
    task := after.1
    epoch := st.epoch + after.2
    firesThisEpoch := if after.2 > 0 then 0 else st.firesThisEpoch
    alive := st.alive
    lastAction := .processNotInfluencing
    prevTask := st.task
    prevEpoch := st.epoch
    settingUnchecked := false
    armed := st.armed }

/-- `action deadlineComes`. Precondition: `st.alive = true ∧ st.task = .scheduled`. -/
def deadlineComes (st : State) : State :=
  { setting := st.setting
    task := .fired
    epoch := st.epoch
    firesThisEpoch := st.firesThisEpoch + 1
    alive := st.alive
    lastAction := .deadlineComes
    prevTask := st.task
    prevEpoch := st.epoch
    settingUnchecked := st.settingUnchecked
    armed := st.armed }

/-- `action childTerminated(change, s)`. Precondition: `st.alive = true`. -/
def childTerminated (st : State) (change : Bool) (s : Setting) : State :=
  let newSetting := if change then s else st.setting
  { setting := newSetting
    task := st.task
    epoch := st.epoch
    firesThisEpoch := st.firesThisEpoch
    alive := st.alive
    lastAction := .childTerminated change s
    prevTask := st.task
    prevEpoch := st.epoch
    settingUnchecked := st.settingUnchecked || decide (newSetting ≠ st.setting)
    armed := st.armed || change }

/-- `action restart`. Precondition: `st.alive = true`. -/
def restart (st : State) : State :=
  let failed := gatedCheck st.armed st.setting st.task true
  let recreated := checked st.setting failed.1 true
  { setting := st.setting
    task := recreated.1
    epoch := st.epoch + failed.2 + recreated.2
    firesThisEpoch := if failed.2 + recreated.2 > 0 then 0 else st.firesThisEpoch
    alive := st.alive
    lastAction := .restart
    prevTask := st.task
    prevEpoch := st.epoch
    settingUnchecked := false
    armed := st.armed }

/-- `action stop`. Precondition: `st.alive = true`. -/
def stop (st : State) : State :=
  { setting := .undefined
    task := .empty
    epoch := st.epoch
    firesThisEpoch := st.firesThisEpoch
    alive := false
    lastAction := .stop
    prevTask := st.task
    prevEpoch := st.epoch
    settingUnchecked := false
    armed := false }

/-- Single-step transition relation of the pure state machine (`action step`). -/
inductive Step : State → State → Prop where
  | setTimeout {st : State} (s : Setting) (halive : st.alive = true) :
      Step st (setTimeout st s)
  | setTimeoutNotInfluencing {st : State} (s : Setting) (halive : st.alive = true) :
      Step st (setTimeoutNotInfluencing st s)
  | processInfluencing {st : State} (halive : st.alive = true) :
      Step st (processInfluencing st)
  | processNotInfluencing {st : State} (halive : st.alive = true) :
      Step st (processNotInfluencing st)
  | deadlineComes {st : State} (halive : st.alive = true) (hsched : st.task = .scheduled) :
      Step st (deadlineComes st)
  | childTerminated {st : State} (change : Bool) (s : Setting) (halive : st.alive = true) :
      Step st (childTerminated st change s)
  | restart {st : State} (halive : st.alive = true) :
      Step st (restart st)
  | stop {st : State} (halive : st.alive = true) :
      Step st (stop st)

/-- Reflexive-transitive reachability from `initState`. -/
inductive Reachable : State → Prop where
  | init : Reachable initState
  | step {s s' : State} : Reachable s → Step s s' → Reachable s'

/-! ## Pure state-machine invariants from `receive_timeout.qnt` -/

/-- I1 (`scheduledOnlyWhenFinite`). -/
def ScheduledOnlyWhenFinite (st : State) : Prop :=
  st.task = .scheduled → st.setting = .finite ∨ st.settingUnchecked = true

/-- I4 (`oneMessagePerFiring`). -/
def OneMessagePerFiring (st : State) : Prop :=
  st.firesThisEpoch ≤ 1

/-- Inductive strengthening for I4: a scheduled deadline has not fired yet in its epoch. -/
def ScheduledMeansZeroFires (st : State) : Prop :=
  st.task = .scheduled → st.firesThisEpoch = 0

/-- I2 (`notInfluencingKeepsDeadline`). -/
def NotInfluencingKeepsDeadline (st : State) : Prop :=
  st.lastAction = .processNotInfluencing → st.prevTask ≠ .empty → st.setting = .finite →
    st.task = st.prevTask ∧ st.epoch = st.prevEpoch

/-- I2 (`influencingReschedules`). -/
def InfluencingReschedules (st : State) : Prop :=
  st.lastAction = .processInfluencing → st.setting = .finite →
    st.task = .scheduled ∧ st.epoch = st.prevEpoch + 1

/-- I3 (`setTimeoutMatchesTask`). -/
def SetTimeoutMatchesTask (st : State) : Prop :=
  match st.lastAction with
  | .setTimeout s =>
      if s = .finite then st.task = .scheduled ∧ st.epoch = st.prevEpoch + 1
      else st.task = .empty
  | .setTimeoutNotInfluencing s =>
      if s = .finite then st.task = .scheduled ∧ st.epoch = st.prevEpoch + 1
      else st.task = .empty
  | _ => True

/-- `stoppedHasNoDeadline`. -/
def StoppedHasNoDeadline (st : State) : Prop :=
  st.alive = true ∨ st.task = .empty

/-- I5 (`childTerminatedKeepsTask`). -/
def ChildTerminatedKeepsTask (st : State) : Prop :=
  match st.lastAction with
  | .childTerminated _ _ => st.task = st.prevTask ∧ st.epoch = st.prevEpoch
  | _ => True

/-- I7 (`unarmedHasNoState`): an actor whose cell does not record a receive timeout has no
setting and no task, so skipping its cancel and check changes nothing. -/
def UnarmedHasNoState (st : State) : Prop :=
  st.armed = false → st.setting = .undefined ∧ st.task = .empty ∧ st.settingUnchecked = false

/-- Combined safety invariant of the pure state machine. -/
def Invariant (st : State) : Prop :=
  ScheduledOnlyWhenFinite st ∧
  OneMessagePerFiring st ∧
  NotInfluencingKeepsDeadline st ∧
  InfluencingReschedules st ∧
  SetTimeoutMatchesTask st ∧
  StoppedHasNoDeadline st ∧
  ChildTerminatedKeepsTask st ∧
  UnarmedHasNoState st

/-- Inductive invariant (safety invariant strengthened with `ScheduledMeansZeroFires`). -/
def InductiveInvariant (st : State) : Prop :=
  Invariant st ∧ ScheduledMeansZeroFires st

end ReceiveTimeout.Spec
