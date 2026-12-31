/-
What a selector waits for and what it tells of, translated from two Quint models that cite Pekko v2.0.0
(9fbd2283b1cf701c90a1223bf621942c191db61f) at each declaration: `enabledWait` and `toldInOrder` of
`crates/actor/kernel/specs/interface/io_selection_contract.qnt`, and `readable` and `accepted` of
`crates/actor/adaptor-std/specs/boundary/std_io_selector_boundary.qnt`. The paths below are under
`actor/src/main/scala/org/apache/pekko/io/`.

The two models have no connect that goes on. The rule for it comes from `TcpOutgoingConnection.scala:54-128`.
-/
namespace SelectorInterest.Spec

/-- `OP_READ`, `OP_WRITE`, `OP_ACCEPT` and `OP_CONNECT` of a `SelectionKey`. -/
inductive Interest where
  | read | write | accept | connect

/-- The two things that a host can say about a socket: something came in, or something can go out. -/
inductive Side where
  | input | output

/-- How a host shows that an interest is ready. A connection that waits for its accept came in, and a socket
whose connect has ended can send. -/
def sideOf : Interest → Side
  | .read | .accept => .input
  | .write | .connect => .output

/-- The requests of a socket. `connecting` is `none` for a socket that does not connect, and says otherwise
whether the owner waits for the end of the connect. -/
structure Requests where
  connecting : Option Bool
  accept : Bool
  read : Bool
  write : Bool

/-- The `interestOps` of the socket. A connect enables `OP_CONNECT` alone (`TcpOutgoingConnection.scala:114`).
The owner enables the others after `finishConnect` (`TcpOutgoingConnection.scala:120-128`), so they rest until
then. An interest is enabled by its request and by nothing else (`SelectionHandler.scala:243-250,282-288`). -/
def enabled (r : Requests) : Interest → Bool
  | .connect => r.connecting == some true
  | .accept => r.connecting == none && r.accept
  | .read => r.connecting == none && r.read
  | .write => r.connecting == none && r.write

/-- The `readyOps` of the socket: the enabled interests that the host shows as ready
(`SelectionHandler.scala:171`). -/
def readyOps (r : Requests) (ready : Side → Bool) (i : Interest) : Bool :=
  enabled r i && ready (sideOf i)

/-- What the owner of a socket is told. -/
inductive Message where
  | readable | writable | acceptable | connectable

/-- `readyOps match` (`SelectionHandler.scala:174-180`): the first two cases ask for exactly one operation, a
write comes before a read, and an accept comes before a connect. -/
def messages (ops : Interest → Bool) : List Message :=
  match ops .read, ops .write, ops .accept, ops .connect with
  | true, false, false, false => [.readable]
  | false, true, false, false => [.writable]
  | true, true, false, false => [.writable, .readable]
  | _, _, true, _ => [.acceptable]
  | _, _, false, true => [.connectable]
  | false, false, false, false => []

end SelectorInterest.Spec
