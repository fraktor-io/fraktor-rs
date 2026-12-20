/- Pure specification predicates and transition table for `fraktor-edge-domain` (#2065). -/
import EdgeSession.Types
import EdgeSession.Funs

namespace EdgeSession.Spec

open fraktor_edge_domain
open edge_credit_budget session.edge_session_state session.edge_session_event
open session.edge_session_error

/-- Credit budget invariant: available credits never exceed the configured capacity. -/
def CreditBudgetInvariant (b : EdgeCreditBudget) : Prop :=
  b.available.val ≤ b.capacity.val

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
