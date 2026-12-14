import HeavyQueueGuard
/-
The ask pipe-and-timeout state machine, translated from the Quint model
`crates/fraktor-actor/specs/ask_pipe_timeout.qnt` (#1703, #164), which is checked by
Quint Verify and replayed against the Rust code by
`crates/fraktor-actor-kernel/src/kernel/pattern/ask_pipe_timeout_mbt_test.rs`.

The Quint model follows Pekko v2.0.0:
* `PipeToSupport.scala` L31-36 (a successful result is sent as it is and a
  failed one as `Status.Failure`, once, whether piped before or after completion,
  dispatched on the execution context rather than synchronously on the observer
  thread, #164)
* `AskSupport.scala` L379, L725, L727-745 (an ask completes once: with the
  first reply, or with `AskTimeoutException` at its deadline)
* `LightArrayRevolverScheduler.scala` L188-210 (terminating the asked actor's
  system drops a pending timeout so the ask never expires, while a later reply
  still completes it, #1452)

What is translated:

| `ask_pipe_timeout.qnt` | here |
|---|---|
| `Outcome` (`Pending \| Replied \| Failed \| TimedOut`) | `Outcome` |
| `Piped` (`{ piped, queued, replies, failures }`) | `Piped` |
| `PipeState` | `PipeState` |
| `unpiped`, `init` | `unpiped`, `initState` |
| `isFailureOutcome`, `deliver`, `drain`, `pipe`, `complete` | `isFailureOutcome`, `deliver`, `drain`, `pipe`, `complete` |
| `pipeFirst`, `pipeSecond`, `reply`, `failReply`, `expire`, `look`, `dispatch`, `terminate` | `pipeFirst`, `pipeSecond`, `reply`, `failReply`, `expire`, `look`, `dispatch`, `terminate` |
| `received`, `invariant` | `received`, `invariant` |
-/

namespace AskPipeTimeout.Spec

/-- The ask's settlement outcome (`Outcome` in `ask_pipe_timeout.qnt`). -/
inductive Outcome where
  | pending
  | replied
  | failed
  | timedOut
  deriving DecidableEq, Repr

/-- Delivery counts for one recipient (`Piped` in `ask_pipe_timeout.qnt`). -/
structure Piped where
  piped : Bool
  queued : Nat
  replies : Nat
  failures : Nat
  deriving DecidableEq, Repr

/-- Full state of the ask and its two piped recipients (`PipeState`). -/
structure PipeState where
  outcome : Outcome
  first : Piped
  second : Piped
  systemTerminated : Bool
  observerDeliveries : Nat
  deriving DecidableEq, Repr

/-- Initial unpiped recipient (`unpiped`). -/
def unpiped : Piped :=
  { piped := false, queued := 0, replies := 0, failures := 0 }

/-- Initial state (`init`). -/
def initState : PipeState :=
  { outcome := .pending
    first := unpiped
    second := unpiped
    systemTerminated := false
    observerDeliveries := 0 }

/-- Whether the reply failed or the ask timed out (`isFailureOutcome`). -/
def isFailureOutcome (outcome : Outcome) : Bool :=
  outcome == .failed || outcome == .timedOut

/-- What a recipient gets when the ask completes with `outcome` (`deliver`). -/
def deliver (p : Piped) (outcome : Outcome) : Piped :=
  if outcome == .replied then { p with replies := p.replies + 1 }
  else if outcome == .failed then { p with failures := p.failures + 1 }
  else if outcome == .timedOut then { p with queued := p.queued + 1 }
  else p

/-- Drains queued timeout deliveries on the dispatcher (`drain`). -/
def drain (p : Piped) : Piped :=
  { p with failures := p.failures + p.queued, queued := 0 }

/-- A pipe to a completed ask sends its result or queues timeout delivery (`pipe`). -/
def pipe (p : Piped) (outcome : Outcome) : Piped :=
  if p.piped then p
  else if outcome == .pending then { p with piped := true }
  else deliver { p with piped := true } outcome

/-- The ask completes once; recipients piped to before it get the result (`complete`). -/
def complete (r : PipeState) (outcome : Outcome) : PipeState :=
  if r.outcome != .pending then r
  else
    { r with
      outcome := outcome
      first := if r.first.piped then deliver r.first outcome else r.first
      second := if r.second.piped then deliver r.second outcome else r.second }

/-- Transition `pipeFirst` (guard: `not(s.first.piped)`). -/
def pipeFirst (s : PipeState) : PipeState :=
  { s with first := pipe s.first s.outcome }

/-- Transition `pipeSecond` (guard: `not(s.second.piped)`). -/
def pipeSecond (s : PipeState) : PipeState :=
  { s with second := pipe s.second s.outcome }

/-- Transition `reply`. -/
def reply (s : PipeState) : PipeState :=
  complete s .replied

/-- Transition `failReply`. -/
def failReply (s : PipeState) : PipeState :=
  complete s .failed

/-- Transition `expire` (guard: `s.outcome != TimedOut`). -/
def expire (s : PipeState) : PipeState :=
  if s.systemTerminated then s else complete s .timedOut

/-- Transition `look` (guard: `s.outcome != TimedOut`). -/
def look (s : PipeState) : PipeState :=
  if s.systemTerminated then s else complete s .timedOut

/-- Transition `dispatch` (guard: `s.first.queued > 0 or s.second.queued > 0`). -/
def dispatch (s : PipeState) : PipeState :=
  { s with first := drain s.first, second := drain s.second }

/-- Transition `terminate` (guard: `not(s.systemTerminated)`). -/
def terminate (s : PipeState) : PipeState :=
  { s with systemTerminated := true }

/-- Each piped recipient gets one message of the matching kind after settlement (`received`). -/
def received (p : Piped) (outcome : Outcome) : Prop :=
  p.replies + p.failures + p.queued = (if p.piped && outcome != .pending then 1 else 0) ∧
  p.failures + p.queued = (if p.piped && isFailureOutcome outcome then 1 else 0) ∧
  (p.queued = 0 ∨ outcome = .timedOut) ∧
  p.replies = (if p.piped && outcome == .replied then 1 else 0)

/-- State invariant (`invariant`). -/
def invariant (s : PipeState) : Prop :=
  received s.first s.outcome ∧ received s.second s.outcome ∧ s.observerDeliveries = 0

end AskPipeTimeout.Spec
