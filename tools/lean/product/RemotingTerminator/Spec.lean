/-
The phases of the remoting shutdown translated from the Quint model
`crates/remote/kernel/specs/interface/remoting_terminator_contract.qnt` (#453).

What is translated:

| `remoting_terminator_contract.qnt` | here |
|---|---|
| `Phase` | `Phase` |
| `installedIn`, `toldToEnd`, `answered`, `transportEnded`, `unhandled` | `step` |
| `transportWaitsForDaemon`, `systemWaitsForTransport` | `plan` |

Pekko v2.0.0, `remote/src/main/scala/org/apache/pekko/remote/RemoteActorRefProvider.scala:60-106`.
An event without a `case` in the current state stays there with a warning (`FSM.scala:766-772`).
-/

namespace RemotingTerminator.Spec

/-- `TerminatorState` (`RemoteActorRefProvider.scala:60-65`). -/
inductive Phase where
  | uninitialized
  | idle
  | waitDaemonShutdown
  | waitTransportShutdown
  | finished
  deriving DecidableEq, Repr

/-- The messages that the state functions match (`RemoteActorRefProvider.scala:76,82,90,97,102`). -/
inductive Event where
  | internals
  | terminationHook
  | terminationHookDone
  | done
  | failure
  | other
  deriving DecidableEq, Repr

/-- What a state function does (`RemoteActorRefProvider.scala:77,84,92,98-100,103-105`). -/
inductive Effect where
  | register
  | notifyDaemon
  | shutDownTransport
  | complete (failed : Bool)
  | unhandled
  deriving DecidableEq, Repr

/-- One message in one state (`RemoteActorRefProvider.scala:75-106`). -/
def step (phase : Phase) (event : Event) : Phase × Effect :=
  if phase = .uninitialized ∧ event = .internals then (.idle, .register)
  else if phase = .idle ∧ event = .terminationHook then (.waitDaemonShutdown, .notifyDaemon)
  else if phase = .waitDaemonShutdown ∧ event = .terminationHookDone then
    (.waitTransportShutdown, .shutDownTransport)
  else if phase = .waitTransportShutdown ∧ event = .done then (.finished, .complete false)
  else if phase = .waitTransportShutdown ∧ event = .failure then (.finished, .complete true)
  else (phase, .unhandled)

/-- What the actor does about `events`, one after the other, without the unhandled ones. -/
def effects (phase : Phase) : List Event → List Effect
  | [] => []
  | event :: rest =>
    match step phase event with
    | (next, .unhandled) => effects next rest
    | (next, effect) => effect :: effects next rest

/-- What is left to do from `phase` on, in the one order that is allowed: first the hook, then
the daemon, then the transport, then the answer to the guardian. -/
def plan (failed : Bool) : Phase → List Effect
  | .uninitialized => [.register, .notifyDaemon, .shutDownTransport, .complete failed]
  | .idle => [.notifyDaemon, .shutDownTransport, .complete failed]
  | .waitDaemonShutdown => [.shutDownTransport, .complete failed]
  | .waitTransportShutdown => [.complete failed]
  | .finished => []

end RemotingTerminator.Spec
