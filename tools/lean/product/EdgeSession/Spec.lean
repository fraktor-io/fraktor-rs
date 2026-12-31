/- Pure specification predicates and transition table for `fraktor-edge-domain` (#2065). -/
import EdgeSession.Types
import EdgeSession.Funs

namespace EdgeSession.Spec

open fraktor_edge_domain
open accept.edge_accept_failure accept.edge_accept_retry
open edge_credit_budget edge_reconnect_backoff
open session.edge_session_state session.edge_session_event session.edge_session_error
open offline.edge_offline_policy offline.edge_outbound_decision
open sequence.edge_sequence sequence.edge_inbound_sequence sequence.edge_ask_sequence
open wire.edge_payload_progress

/-- `REST` of `edge_accept_failure_contract.qnt`: the steps of time that a rest takes. -/
def acceptRestSteps : Nat := 2

/-- A step of time in milliseconds, as the replay of `edge_accept_failure_contract.qnt` plays it: longer
than half a rest, and shorter than a whole one. -/
def acceptStepMillis : Nat := 60

/-- `retryAfter` of `edge_accept_failure_contract.qnt`: only `AbortsNext` has the retry `AtOnce`. -/
def RetriesAtOnce (failure : EdgeAcceptFailure) : Prop := failure = .ConnectionAborted

/-- A rest of `millis` ends in the step `REST` and not before, as `withTime` of
`edge_accept_failure_contract.qnt` counts it down. -/
def EndsWithLastStep (millis : Nat) : Prop :=
  acceptStepMillis * (acceptRestSteps - 1) < millis ∧ millis ≤ acceptStepMillis * acceptRestSteps

/-- `RestTotal verdict failures rest`: a gateway that follows `verdict` rests for `rest` milliseconds in all
when it meets `failures` one after the other. -/
inductive RestTotal (verdict : EdgeAcceptFailure → Aeneas.Std.Result EdgeAcceptRetry) :
    List EdgeAcceptFailure → Nat → Prop
  | none : RestTotal verdict [] 0
  | atOnce {failure : EdgeAcceptFailure} {later : List EdgeAcceptFailure} {rest : Nat} :
      Aeneas.Std.WP.spec (verdict failure) (· = .AtOnce) →
      RestTotal verdict later rest → RestTotal verdict (failure :: later) rest
  | afterRest {failure : EdgeAcceptFailure} {later : List EdgeAcceptFailure} {rest : Nat}
      (millis : Aeneas.Std.U32) :
      Aeneas.Std.WP.spec (verdict failure) (· = .AfterRest millis) →
      RestTotal verdict later rest → RestTotal verdict (failure :: later) (millis.val + rest)

/-- How many of `failures` are failures of the listener, which the gateway reports. -/
def reportCount : List EdgeAcceptFailure → Nat
  | [] => 0
  | .Listener :: later => reportCount later + 1
  | .ConnectionAborted :: later => reportCount later

/-- Credit budget invariant: available credits never exceed the configured capacity. -/
def CreditBudgetInvariant (b : EdgeCreditBudget) : Prop :=
  b.available.val ≤ b.capacity.val

/-- Backoff invariant (`deadlineBounded` of `edge_session.qnt`): the delay stays between the minimum
and the maximum. -/
def BackoffInvariant (b : EdgeReconnectBackoff) : Prop :=
  b.min_millis.val ≤ b.delay_millis.val ∧ b.delay_millis.val ≤ b.max_millis.val

/-- Distance from `older` to `newer`, walking forward on the circle of 32-bit numbers. -/
def forwardDistance (newer older : EdgeSequence) : Nat :=
  (newer.val + (2 ^ 32 - older.val)) % 2 ^ 32

/-- `newer` lies ahead of `older` by less than half the circle. -/
def Newer (newer older : EdgeSequence) : Prop :=
  0 < forwardDistance newer older ∧ forwardDistance newer older < 2 ^ 31

/-- `leftQueue` of `edge_ask_replies_contract.qnt`: how many messages have left the queue. -/
def leftQueue (allAccepted inQueue : Int) : Int := max 0 (allAccepted - inQueue)

/-- `evictedNumber` of `edge_ask_replies_contract.qnt`, where -1 stands for no message. -/
def evictedNumber (allAccepted inQueue : Int) : Int := leftQueue allAccepted inQueue - 1

/-- `expectsAnswer` of `edge_ask_replies_contract.qnt`. -/
def ExpectsAnswer (number sent : Int) (ended : Bool) (first : Int) : Prop :=
  number < sent ∧ (ended = false ∨ first ≤ number)

/-- The queue as a list: the `inQueue` messages accepted last, the oldest one first. -/
def waitingNumbers (allAccepted inQueue : Nat) : List Nat :=
  List.range' (allAccepted - inQueue) inQueue

/-- An entry of `asks` in `edge_ask_replies_contract.qnt` that is `waiting`. -/
structure AskSlot where
  number : Aeneas.Std.U64
  target : Int
  ended : Bool

/-- Whether the extracted `EdgeAskSequence::expects_answer` lets `slot` get an answer of `actor`, as in
`candidates` of `edge_ask_replies_contract.qnt`. -/
noncomputable def isCandidate (s : EdgeAskSequence) (actor : Int) (sent : Aeneas.Std.U64)
    (slot : AskSlot) : Bool :=
  open Classical in
  decide (slot.target = actor ∧
    Aeneas.Std.WP.spec (EdgeAskSequence.expects_answer s slot.number sent slot.ended) (· = true))

/-- `answeredBy` of `edge_ask_replies_contract.qnt` as `PendingAsks::take_answered` finds it: the first
candidate among the asks, which are kept in the order in which they were accepted. -/
noncomputable def answeredBy (s : EdgeAskSequence) (actor : Int) (sent : Aeneas.Std.U64)
    (slots : List AskSlot) : Option AskSlot :=
  slots.find? (isCandidate s actor sent)

/-- Decision table of `tellActive` and `tellOffline` for one message. -/
def decideSpec (policy : EdgeOfflinePolicy) (state : EdgeSessionState)
    (credits queued capacity : Nat) : EdgeOutboundDecision :=
  match state with
  | .Active => if queued = 0 ∧ 0 < credits then .Send else .Backpressure
  | _ =>
    if queued < capacity then .Queue
    else if capacity = 0 then .DropNewest
    else match policy with
      | .DropNewest => .DropNewest
      | .DropOldest => .EvictOldest

/-- Queue length after a decision is carried out. -/
def queuedAfter (queued : Nat) : EdgeOutboundDecision → Nat
  | .Queue => queued + 1
  | .EvictOldest => queued - 1 + 1
  | _ => queued

/-- Decision table of `takeNext` in `edge_frame_stream.qnt` for the payload of one frame. -/
def progressSpec (limit announced arrived : Nat) : EdgePayloadProgress :=
  if limit < announced then .TooLarge
  else if arrived < announced then .Incomplete
  else .Complete

/-- Pure transition table mirroring `EdgeSessionTransition::next_state` and `edge_session.qnt`. -/
def nextStateSpec (state : EdgeSessionState) (event : EdgeSessionEvent) :
    Aeneas.Std.core.result.Result EdgeSessionState EdgeSessionError :=
  match state, event with
  | .Disconnected, .ConnectRequested => .Ok .Connecting
  | .Connecting, .LinkOpened => .Ok .Handshaking
  | .Connecting, .LinkClosed => .Ok .Reconnecting
  | .Handshaking, .HandshakeAccepted => .Ok .Active
  | .Handshaking, .HandshakeRejected => .Ok .Disconnected
  | .Handshaking, .LinkClosed => .Ok .Reconnecting
  | .Active, .LinkClosed => .Ok .Reconnecting
  | .Reconnecting, .BackoffElapsed => .Ok .Connecting
  | s, e => .Err (.InvalidTransition s e)

/-- Reachability relation for the edge session state machine. -/
inductive SessionReachable : EdgeSessionState → Prop
  | disconnected : SessionReachable .Disconnected
  | step {s s' : EdgeSessionState} {e : EdgeSessionEvent} :
      SessionReachable s →
      session.edge_session_transition.EdgeSessionTransition.next_state s e =
        Aeneas.Std.Result.ok (Aeneas.Std.core.result.Result.Ok s') →
      SessionReachable s'

end EdgeSession.Spec
