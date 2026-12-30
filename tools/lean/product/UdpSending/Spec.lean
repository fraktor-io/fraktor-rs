/-
The place for the datagram that a socket has not sent yet, translated from `withSend`, `attempted` and
`withWritable` of the Quint contracts `crates/actor/kernel/specs/interface/udp_transfer_contract.qnt` and
`crates/actor/kernel/specs/interface/udp_connected_contract.qnt`, which cite Pekko v2.0.0
(9fbd2283b1cf701c90a1223bf621942c191db61f) at each declaration. The paths below are under
`actor/src/main/scala/org/apache/pekko/io/`.
-/
namespace UdpSending.Spec

/-- What a socket does with a datagram that it is offered. -/
inductive Offer where
  | take | acknowledge | refuse
  deriving DecidableEq

/-- `withSend`: a socket that waits refuses every datagram, and only then an empty one is acknowledged
without a send (`WithUdpSend.scala:47-53`, `UdpConnection.scala:116-122`). -/
def answer (isWaiting isEmpty : Bool) : Offer :=
  if isWaiting then .refuse else if isEmpty then .acknowledge else .take

/-- How often a socket asks the host to take one datagram: a socket without a peer asks at once and once
more when the host has room (`WithUdpSend.scala:95-111`), and a connected one asks once
(`UdpConnection.scala:150-167`). -/
def tries (hasPeer : Bool) : Nat := if hasPeer then 1 else 2

/-- The end of a datagram whose tries the host answers with `answers` in turn. `some true` is an
acknowledgement, `some false` is a failure, and `none` is a datagram that still waits. -/
def ending (tries : Nat) (answers : List Bool) : Option Bool :=
  if true ∈ answers.take tries then some true
  else if tries ≤ answers.length then some false
  else none

end UdpSending.Spec
