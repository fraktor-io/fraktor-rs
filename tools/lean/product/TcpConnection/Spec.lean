/-
How a TCP connection reads, writes and ends, translated from the Quint contract
`crates/actor/kernel/specs/interface/tcp_connection_contract.qnt`, which cites Pekko v2.0.0 at each
declaration. Counts are natural numbers here, so none wraps around. `io/` is
`actor/src/main/scala/org/apache/pekko/io/`.
-/

namespace TcpConnection.Spec

/-- `End`: the event that `handleClose` gets (`io/TcpConnection.scala:315-344`). -/
inductive End where
  | close
  | abort
  | peer

/-- `Phase`: the behaviors `connecting`, `waitingForRegistration`, `connected`, `closingWithPendingWrite`
and `unregistering` (`io/TcpOutgoingConnection.scala:120`, `io/TcpConnection.scala:74,110,126,210`). -/
inductive Phase where
  | connecting
  | awaitingRegister
  | open
  | draining (reason : End)
  | closing

/-- What a connection does with an end. -/
inductive EndAnswer where
  | ignore
  | drain
  | closeNow

/-- The behaviors that have a case for an end: a connect that is not decided and a socket that closes have
none (`io/TcpOutgoingConnection.scala:120-147`, `io/TcpConnection.scala:210-216`), and a connection that
drains has none for `Close` (`io/TcpConnection.scala:126-148`). -/
def Hears : Phase → End → Prop
  | .connecting, _ => False
  | .closing, _ => False
  | .draining _, .close => False
  | _, _ => True

/-- `ending`: only an end that is no abort waits for the pending write (`io/TcpConnection.scala:316-343`). -/
def Ends (phase : Phase) (reason : End) (isPending : Prop) (answer : EndAnswer) (after : Phase) : Prop :=
  (¬ Hears phase reason → answer = .ignore ∧ after = phase) ∧
  (Hears phase reason → reason ≠ .abort ∧ isPending → answer = .drain ∧ after = .draining reason) ∧
  (Hears phase reason → ¬ (reason ≠ .abort ∧ isPending) → answer = .closeNow ∧ after = .closing)

/-- `pendingWrite` in bytes, `writingSuspended` and whether `interestedInResume` has somebody
(`io/TcpConnection.scala:50-54`). -/
structure Writing where
  left : Nat
  isSuspended : Bool
  hasWaiter : Bool

/-- `writePending` (`io/TcpConnection.scala:69`). -/
def IsPending (w : Writing) : Prop := 0 < w.left

/-- What a writer hears of a write (`io/TcpConnection.scala:169-182`). -/
inductive OfferAnswer where
  | accept
  | refuseFull
  | refuseSuspended

/-- `withWrite`: the suspension is asked for first, then the pending write. Only the second refusal starts a
suspension, and only with `useResumeWriting` (`io/TcpConnection.scala:170-182`). -/
def Offers (w : Writing) (useResume : Bool) (answer : OfferAnswer) (after : Writing) : Prop :=
  (w.isSuspended = true → answer = .refuseSuspended ∧ after = w) ∧
  (w.isSuspended = false → IsPending w →
    answer = .refuseFull ∧ after = { w with isSuspended := useResume }) ∧
  (w.isSuspended = false → ¬ IsPending w → answer = .accept ∧ after = w)

/-- What the sender of `ResumeWriting` hears (`io/TcpConnection.scala:196-199`). -/
inductive ResumeAnswer where
  | resumed
  | later
  | refuse

/-- `withResume` (`io/TcpConnection.scala:195-199`). -/
def Resumes (w : Writing) (answer : ResumeAnswer) (after : Writing) : Prop :=
  after.left = w.left ∧ after.isSuspended = false ∧
  (¬ IsPending w → answer = .resumed ∧ after.hasWaiter = w.hasWaiter) ∧
  (IsPending w → w.hasWaiter = false → answer = .later ∧ after.hasWaiter = true) ∧
  (IsPending w → w.hasWaiter = true → answer = .refuse ∧ after.hasWaiter = true)

/-- What follows a part that was read (`io/TcpConnection.scala:275-290`). -/
inductive ReadAnswer where
  | again
  | wait

/-- `maxBufferSpace` (`io/TcpConnection.scala:268`). -/
def space (buffer left : Nat) : Nat := Nat.min buffer left

/-- `innerRead` in push mode: a part that fills its space is followed by another one while the limit is not
used up (`io/TcpConnection.scala:265-290`). -/
def Reads (buffer left bytes : Nat) (answer : ReadAnswer) (after : Nat) : Prop :=
  (0 < left ∧ bytes = space buffer left → answer = .again ∧ after + bytes = left) ∧
  (¬ (0 < left ∧ bytes = space buffer left) → answer = .wait ∧ after = left)

/-- `count` connections were accepted in this turn, of `limit` at most
(`acceptAllPending`, `io/TcpListener.scala:135-152`). -/
def InTurn (limit left count : Nat) : Prop := left + count = limit ∧ (count = 0 ∨ 0 < left)

end TcpConnection.Spec
