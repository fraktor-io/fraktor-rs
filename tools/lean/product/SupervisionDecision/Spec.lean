-- SPDX-License-Identifier: Apache-2.0
/-!
Pure supervision decision specification translated from the Quint models:
- `crates/actor/kernel/specs/interface/death_pact_supervision_contract.qnt` (`invI3DefaultStopsDeathPact`,
  `supervisorDecide`, `invI5CustomRestartBudget`, `invI6CustomResumePreservesBudget`,
  `invI7CustomEscalatePropagatesToParent`)
- `crates/actor/kernel/specs/interface/escalate_supervision_contract.qnt` (`onlyLocalDecisionsPublish`)
- `crates/actor/kernel/specs/interface/pool_routee_supervision_contract.qnt` (`suppliedStrategyReceivesKill`)
- `crates/actor/kernel/specs/impl/post_restart_supervision_impl.qnt` (`decide`,
  `retryHistoryCountsRefusedAttempts`)

This module intentionally imports no proof or extracted modules (Spec/Proof isolation).
-/

namespace SupervisionDecision.Spec

/-- Supervisor directives mirroring `SupervisorStrategy.Directive`. -/
inductive Directive where
  | resume
  | restart
  | stop
  | escalate
  deriving DecidableEq, Repr

/-- Failure kinds distinguished by Pekko's `SupervisorStrategy.defaultDecider`. -/
inductive FailureKind where
  | initialization
  | killed
  | deathPact
  | messageHandling
  | postRestart
  | nonException
  deriving DecidableEq, Repr

/-- Built-in supervision policies of `SupervisorStrategy`. -/
inductive Policy where
  | default
  | stopAlways
  | allForOne
  | oneForOne (restartInit : Bool)
  deriving DecidableEq, Repr

/-- Strategy selection outcome of `Executor::choose_decision`. -/
inductive Selection where
  | spawnDeciderAllForOne
  | spawnDeciderOneForOne
  | governingDeciderAllForOne
  | governingDeciderOneForOne
  | spawnPolicy
  | governingPolicy
  | defaultPolicy
  deriving DecidableEq, Repr

/-- Whether `k` is a `PostRestart` failure. -/
def isPostRestart : FailureKind → Bool
  | .postRestart => true
  | _ => false

/-- Whether `k` is an `Initialization` failure. -/
def isInitialization : FailureKind → Bool
  | .initialization => true
  | _ => false

/-- Pekko `SupervisorStrategy.defaultDecider` mapping. -/
def defaultDirective : FailureKind → Directive
  | .messageHandling => .restart
  | .initialization | .killed | .deathPact | .postRestart => .stop
  | .nonException => .escalate

/-- Built-in `SupervisorStrategy::decide` policy mapping. -/
def policyDecide (p : Policy) (k : FailureKind) : Directive :=
  match p with
  | .default => defaultDirective k
  | .stopAlways =>
    match k with
    | .nonException => .escalate
    | _ => .stop
  | .allForOne =>
    match k with
    | .postRestart => .stop
    | .nonException => .escalate
    | _ => .restart
  | .oneForOne restartInit =>
    match k with
    | .postRestart => .stop
    | .initialization => if restartInit then .restart else .stop
    | _ => .restart

/-- Whether a directive consumes the child's restart retry budget. -/
def consumesRestartBudget : Directive → Bool
  | .restart => true
  | .resume | .stop | .escalate => false

/-- Effective directive after checking restart permission. -/
def resolveWithPermission (d : Directive) (restartPermitted : Bool) : Directive :=
  match d with
  | .restart => if restartPermitted then .restart else .stop
  | .resume => .resume
  | .stop => .stop
  | .escalate => .escalate

/-- Whether `SupervisorStrategy.logFailure` publishes a local event. -/
def publishesLocalLog : Directive → Bool
  | .resume | .restart | .stop => true
  | .escalate => false

/-- Whether `SupervisorStrategy.logFailure` publishes a warning event. -/
def isWarningLog : Directive → Bool
  | .resume => true
  | .restart | .stop | .escalate => false

/-- Whether `SupervisorStrategy.logFailure` publishes an error event. -/
def isErrorLog : Directive → Bool
  | .restart | .stop => true
  | .resume | .escalate => false

/-- Strategy selection precedence matching `Executor::choose_decision`. -/
def selectStrategy
    (failureKind : FailureKind)
    (parentNotTop escalation hasGoverning governingIsAfo governingHasCustom
     hasSpawn spawnIsAfo spawnHasCustom : Bool) : Selection :=
  let effectiveHasSpawn := if isPostRestart failureKind then false else hasSpawn
  let useParentSpawn := if parentNotTop then effectiveHasSpawn else false
  let useGoverningAfo := if hasGoverning then governingIsAfo else false
  let useSpawnAfo := if effectiveHasSpawn then spawnIsAfo else false
  let useGoverningCustom := if hasGoverning then governingHasCustom else false
  let spawnSpeaks := if escalation then true else isInitialization failureKind
  let spawnCustomActive := if spawnHasCustom then spawnSpeaks else false
  let useSpawnCustom := if effectiveHasSpawn then spawnCustomActive else false
  if useParentSpawn then
    if spawnIsAfo then .spawnDeciderAllForOne else .spawnDeciderOneForOne
  else if useGoverningAfo then
    .governingDeciderAllForOne
  else if useSpawnAfo then
    .spawnDeciderAllForOne
  else if useGoverningCustom then
    .governingDeciderOneForOne
  else if useSpawnCustom then
    .spawnDeciderOneForOne
  else if effectiveHasSpawn then
    .spawnPolicy
  else if hasGoverning then
    .governingPolicy
  else
    .defaultPolicy

/-- Whether a selection chooses the spawn-attached strategy. -/
def usesSpawnStrategy : Selection → Bool
  | .spawnDeciderAllForOne | .spawnDeciderOneForOne | .spawnPolicy => true
  | .governingDeciderAllForOne | .governingDeciderOneForOne | .governingPolicy | .defaultPolicy => false

/-- `invI3DefaultStopsDeathPact`: default strategy stops on `DeathPact` (never restarts,
resumes, or escalates). -/
def DefaultStopsDeathPact (d : Directive) : Prop :=
  d = .stop ∧ d ≠ .restart ∧ d ≠ .resume ∧ d ≠ .escalate

/-- `onlyLocalDecisionsPublish`: local log is published iff directive is not `escalate`,
as warning for `resume` and error for `restart`/`stop`. -/
def OnlyLocalDecisionsPublish (d : Directive) : Prop :=
  (publishesLocalLog d = true ↔ d ≠ .escalate) ∧
  (isWarningLog d = true ↔ d = .resume) ∧
  (isErrorLog d = true ↔ d = .restart ∨ d = .stop)

/-- Negative-control mutant for `DefaultRestartsDeathPact` in `death_pact_supervision.qnt`:
erroneously maps `DeathPact` to `restart` under `default`. -/
def mutantDefaultRestartsDeathPact : FailureKind → Directive
  | .deathPact => .restart
  | k => defaultDirective k

/-- The five ways in which an `ActorInitializationException` is raised. -/
inductive Wrapper
  | creation
  | cellCreation
  | whole
  | nameless
  | raised
  deriving DecidableEq, Repr

/-- The exceptions that Pekko builds around what the start of an actor threw:
`ActorCell.create` (`actor/ActorCell.scala:694-699`) and `Dispatch.initWithFailure`
(`actor/dungeon/Dispatch.scala:117-125`). -/
def StartWrapper (w : Wrapper) : Prop :=
  w = .creation ∨ w = .cellCreation

/-- `logMessage` of `SupervisorStrategy.logFailure` (`actor/FaultHandling.scala:406-413`):
`case e: ActorInitializationException if e.getCause ne null` takes the text of the cause,
and every other failure its own. A cause is `none` where `getCause` is `null`. -/
def logMessage {α : Type} (k : FailureKind) (cause : Option α) (own : α) : α :=
  match k, cause with
  | .initialization, some text => text
  | _, _ => own

/-- Negative-control mutant: takes the cause of a failure of any kind. -/
def mutantLogMessageOfAnyKind {α : Type} (_ : FailureKind) (cause : Option α) (own : α) : α :=
  cause.getD own

/-- Negative-control mutant: never looks at the cause. -/
def mutantLogMessageOfFailure {α : Type} (_ : FailureKind) (_ : Option α) (own : α) : α :=
  own

end SupervisionDecision.Spec
