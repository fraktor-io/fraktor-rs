/-
`crates/actor/domain/specs/interface/io_socket_option_contract.qnt` checks
`validBufferSize` at construction. The `before` and `after` predicates of
`hooks` select each option independently of its payload.
-/
import IoSocketOption.Funs
import IoSocketOption.Spec

namespace IoSocketOption.Proofs

open Aeneas Aeneas.Std Result fraktor_actor_domain IoSocketOption.Spec
open io.inet_option_kind io.socket_option_kind io.socket_option_phase

/- Inet.scala:117-121,155-157 in Pekko v2.0.0 passes the requested size unchanged
   to the socket. Split on the sign to cover all Int inputs, including zero. -/
theorem buffer_size_refines (bytes : I32) :
    io.socket_buffer_size.socket_buffer_size bytes
      ⦃ result => (result = some bytes ↔ validBufferSize bytes.val) ∧
                   (result = none ↔ bytes.val ≤ 0) ⦄ := by
  unfold io.socket_buffer_size.socket_buffer_size
  split <;> simp [WP.spec_ok, validBufferSize] <;> scalar_tac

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

/- The filter selects exactly the overriding options in Inet.scala:117-169 and
   Tcp.scala:76-102. Compare both requested phases with the proved hook sets. -/
theorem applies_in_refines (k : SocketOptionKind) (phase : SocketOptionPhase) :
    SocketOptionKind.applies_in k phase ⦃ selected =>
      selected = true ↔ match phase with
        | .BeforeBind => before (socketName k)
        | .AfterConnect => after (socketName k) ⦄ := by
  unfold SocketOptionKind.applies_in
  step with socket_phase_refines as ⟨actual, hooks⟩
  cases actual <;> cases phase <;>
    simp [correctHooks, SocketOptionPhase.Insts.CoreCmpPartialEqSocketOptionPhase.eq,
      SocketOptionPhase.read_discriminant, WP.spec_ok] at hooks ⊢ <;> tauto

end IoSocketOption.Proofs
