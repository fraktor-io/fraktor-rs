/-
The length before a DNS message on a TCP connection, and the messages in the bytes that have come. Both are
translated from Pekko v2.0.0 (9fbd2283b1cf701c90a1223bf621942c191db61f). The paths below are under
`actor/src/main/scala/org/apache/pekko/io/dns/internal/`. The behavior is `withPieces` of
`crates/actor/kernel/specs/interface/tcp_dns_client_contract.qnt`, with bytes in the place of pieces.
-/
namespace DnsTcpFrame.Spec

/-- `encodeLength` (`TcpDnsClient.scala:107-108`): the unsigned values of the two bytes. -/
def encodeLength (length : Nat) : List Nat := [(length >>> 8) &&& 0xFF, length &&& 0xFF]

/-- `decodeLength` (`TcpDnsClient.scala:110`): `readShortBE(0) & 0xFFFF` of two unsigned bytes. -/
def decodeLength (high low : Nat) : Nat := (high <<< 8 ||| low) &&& 0xFFFF

/-- What the client does with all the bytes that it has (`TcpDnsClient.scala:65-82`): `none` when it keeps
them, or the bytes that it reads the response from, with the bytes that it tells itself, if there are any. -/
def received : List Nat → Option (List Nat × Option (List Nat))
  | high :: low :: rest =>
    if rest.length < decodeLength high low then none
    else some (rest, if rest.length > decodeLength high low then some (rest.drop (decodeLength high low)) else none)
  | _ => none

end DnsTcpFrame.Spec
