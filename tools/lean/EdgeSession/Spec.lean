/- Pure specification predicates for `fraktor-edge-domain` (#2065). -/
import EdgeSession.Types
import EdgeSession.Funs

namespace EdgeSession.Spec

open fraktor_edge_domain
open edge_credit_budget session.edge_session_state session.edge_session_event

/-- Credit budget invariant: available credits never exceed the configured capacity. -/
def CreditBudgetInvariant (b : EdgeCreditBudget) : Prop :=
  b.available.val ≤ b.capacity.val

/-- Reachability relation for the edge session state machine. -/
inductive SessionReachable : EdgeSessionState → Prop
  | disconnected : SessionReachable .Disconnected
  | step {s s' : EdgeSessionState} {e : EdgeSessionEvent} :
      SessionReachable s →
      session.edge_session_transition.EdgeSessionTransition.next_state s e =
        Aeneas.Std.Result.ok (Aeneas.Std.core.result.Result.Ok s') →
      SessionReachable s'

end EdgeSession.Spec
