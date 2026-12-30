/-
The `before` and `after` predicates of
`crates/actor/domain/specs/interface/io_socket_option_contract.qnt` identify each
hook independently. Option values do not occur in the domain of the decision.
-/
import IoSocketOption.Funs
import IoSocketOption.Spec

namespace IoSocketOption.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain IoSocketOption.Spec
open io.inet_option_kind io.socket_option_kind io.socket_option_phase

/-- The corresponding Inet.SO name (Pekko v2.0.0 Inet.scala:110-169). -/
def inetName : InetOptionKind → Setting
  | .ReceiveBufferSize => .receiveBufferSize
  | .ReuseAddress => .reuseAddress
  | .ReusePort => .reusePort
  | .SendBufferSize => .sendBufferSize
  | .TrafficClass => .trafficClass

/-- Tcp.SO forwards Internet names and adds three of its own (Tcp.scala:67-103). -/
def socketName : SocketOptionKind → Setting
  | .Inet k => inetName k
  | .KeepAlive => .keepAlive
  | .OobInline => .oobInline
  | .TcpNoDelay => .tcpNoDelay

/-- Both directions matter. No option may be applied by the wrong hook or missed by its own. -/
def correctHooks (s : Setting) (p : SocketOptionPhase) : Prop :=
  (p = .BeforeBind ↔ before s) ∧ (p = .AfterConnect ↔ after s)

/- Informal: every Internet option selects exactly the hook it overrides (Inet.scala:117-169). -/
theorem inet_phase_refines (k : InetOptionKind) :
    InetOptionKind.phase k ⦃ p => correctHooks (inetName k) p ⦄ := by
  cases k <;> simp [InetOptionKind.phase, WP.spec_ok, correctHooks, inetName, before, after]

/- Informal: every option accepted by TCP has the hooks of its name, including all
   forwarded Internet options (Inet.scala:117-169 and Tcp.scala:67-103). -/
theorem socket_phase_refines (k : SocketOptionKind) :
    SocketOptionKind.phase k ⦃ p => correctHooks (socketName k) p ⦄ := by
  cases k with
  | Inet opt => exact inet_phase_refines opt
  | _ => simp [SocketOptionKind.phase, WP.spec_ok, correctHooks, socketName, before, after]

end IoSocketOption.Proofs
