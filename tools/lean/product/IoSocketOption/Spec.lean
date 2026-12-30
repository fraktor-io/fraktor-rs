/-
Socket buffer sizes and hook sets in `crates/actor/domain/specs/interface/io_socket_option_contract.qnt`.
Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/io/, commit 9fbd2283b1cf701c90a1223bf621942c191db61f.
-/
namespace IoSocketOption.Spec

/-- Both buffer options require at least one byte (Inet.scala:117-121,155-157). -/
def validBufferSize (bytes : Int) : Prop := 1 ≤ bytes

/-- The standard option names in Inet.scala:110-169 and Tcp.scala:67-103. -/
inductive Setting where
  | receiveBufferSize | reuseAddress | reusePort | sendBufferSize | trafficClass
  | keepAlive | oobInline | tcpNoDelay

open Setting

/-- Overrides both beforeServerSocketBind and beforeConnect (Inet.scala:117-147). -/
def before (s : Setting) : Prop :=
  s ∈ [receiveBufferSize, reuseAddress, reusePort]

/-- Overrides afterConnect (Inet.scala:155-169 and Tcp.scala:76-102). -/
def after (s : Setting) : Prop :=
  s ∈ [sendBufferSize, trafficClass, keepAlive, oobInline, tcpNoDelay]

end IoSocketOption.Spec
