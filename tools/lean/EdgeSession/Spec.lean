/- Pure specification predicates and transition table for `fraktor-edge-domain` (#2065). -/
import EdgeSession.Types
import EdgeSession.Funs

namespace EdgeSession.Spec

open fraktor_edge_domain
open edge_credit_budget edge_reconnect_backoff
open session.edge_session_state session.edge_session_event session.edge_session_error
open offline.edge_offline_policy offline.edge_outbound_decision
open sequence.edge_sequence sequence.edge_inbound_sequence
open wire.edge_payload_progress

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
