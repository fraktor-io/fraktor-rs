/-
Independent specification of `/system`'s termination-hook lifecycle, derived from Apache Pekko
v2.0.0 `actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:338-381`
(`LocalActorRefProvider.SystemGuardian`) and `crates/actor/bundle/specs/interface/system_termination_contract.qnt`.
-/

namespace SystemGuardianHooks.Spec

/-- Phase of `SystemGuardian`: `receive` (`running`), `terminating` with pending hooks
(`terminating`), or `stopWhenAllTerminationHooksDone` triggered (`stopped`). -/
inductive Phase where
  | running
  | terminating
  | stopped
  deriving DecidableEq, Repr

/-- Classified message delivered to `/system` (`ActorRefProvider.scala:344-381`). -/
inductive Event where
  | registerHook (fromDeadLetters : Bool) (isSelf : Bool)
  | stopChild
  | userTerminated (hasHooks : Bool)
  | hookTerminated (remainingAfterRemoval : Nat)
  | hookDone (remainingAfterRemoval : Nat)
  | other
  deriving DecidableEq, Repr

/-- Effect required of `/system` for one event (`ActorRefProvider.scala:344-381`). -/
inductive Action where
  | registerAndWatchHook
  | stopChild
  | removeHook
  | notifyHooks
  | stopLoggersAndSelf
  | unhandled
  | ignore
  deriving DecidableEq, Repr

/-- Next phase and action according to Pekko's `SystemGuardian.receive`,
`SystemGuardian.terminating`, and `stopWhenAllTerminationHooksDone`
(`ActorRefProvider.scala:344-381`). -/
def transition (phase : Phase) (event : Event) : Phase × Action :=
  match phase with
  | .running =>
    match event with
    | .registerHook true _ => (.running, .unhandled)
    | .registerHook false true => (.running, .ignore)
    | .registerHook false false => (.running, .registerAndWatchHook)
    | .stopChild => (.running, .stopChild)
    | .userTerminated true => (.terminating, .notifyHooks)
    | .userTerminated false => (.stopped, .stopLoggersAndSelf)
    | .hookTerminated _ => (.running, .removeHook)
    | .hookDone _ => (.running, .unhandled)
    | .other => (.running, .unhandled)
  | .terminating =>
    match event with
    | .hookDone 0 => (.stopped, .stopLoggersAndSelf)
    | .hookDone (_ + 1) => (.terminating, .removeHook)
    | .hookTerminated 0 => (.stopped, .stopLoggersAndSelf)
    | .hookTerminated (_ + 1) => (.terminating, .removeHook)
    | .userTerminated _ => (.terminating, .ignore)
    | .registerHook _ _ => (.terminating, .unhandled)
    | .stopChild => (.terminating, .unhandled)
    | .other => (.terminating, .unhandled)
  | .stopped =>
    match event with
    | .userTerminated _ | .hookTerminated _ | .hookDone _ => (.stopped, .ignore)
    | .registerHook _ _ | .stopChild | .other => (.stopped, .unhandled)

/-- Phase reached after processing a sequence of events. -/
def after : Phase → List Event → Phase
  | phase, [] => phase
  | phase, event :: rest => after (transition phase event).1 rest

/-- Number of times `stopLoggersAndSelf` fires across an event trace. -/
def stopCount : Phase → List Event → Nat
  | _, [] => 0
  | phase, event :: rest =>
    let (next, action) := transition phase event
    (if action == .stopLoggersAndSelf then 1 else 0) + stopCount next rest

/-- Number of times `notifyHooks` fires across an event trace. -/
def notifyCount : Phase → List Event → Nat
  | _, [] => 0
  | phase, event :: rest =>
    let (next, action) := transition phase event
    (if action == .notifyHooks then 1 else 0) + notifyCount next rest

end SystemGuardianHooks.Spec
