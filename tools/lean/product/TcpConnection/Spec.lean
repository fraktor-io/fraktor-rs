/-
How a TCP connection reads, writes and ends, and how a listener accepts, translated from the Quint contracts
`tcp_connection_contract.qnt` and `tcp_pull_mode_contract.qnt` in `crates/actor/kernel/specs/interface/`,
which cite Pekko v2.0.0 at each declaration. Counts are natural numbers here, so none wraps around. `io/` is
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

/-- What follows a part that was read: another part, the interest in `OP_READ`, or nothing before the next
`ResumeReading` (`io/TcpConnection.scala:275-300`). -/
inductive ReadAnswer where
  | again
  | wait
  | stop

/-- `maxBufferSpace` (`io/TcpConnection.scala:268`). -/
def space (buffer left : Nat) : Nat := Nat.min buffer left

/-- `innerRead`, and `drained` and `pulled` of the contracts. In push mode, a part that fills its space is
followed by another one while the limit is not used up. In pull mode, one part ends the turn, and the
connection asks for more only when nothing was there (`io/TcpConnection.scala:265-300`). -/
def Reads (isPull : Prop) (buffer left bytes : Nat) (answer : ReadAnswer) (after : Nat) : Prop :=
  (0 < left ∧ bytes = space buffer left →
    (¬ isPull → answer = .again) ∧ (isPull → answer = .stop) ∧ after + bytes = left) ∧
  (¬ (0 < left ∧ bytes = space buffer left) →
    (isPull ∧ 0 < bytes → answer = .stop) ∧ (¬ (isPull ∧ 0 < bytes) → answer = .wait) ∧ after = left)

/-- `pullMode` and `readingSuspended` (`io/TcpConnection.scala:53`). -/
structure Reading where
  isPull : Bool
  isSuspended : Bool

/-- `registered`: a connection in push mode reads whatever it heard before, and one in pull mode only when
somebody has resumed it (`io/TcpConnection.scala:88-97`). -/
def ReadsAtRegistration (r : Reading) : Prop := r.isPull = true → r.isSuspended = false

/-- Where the listener is with the one request that the host can have. In Pekko, the interest in `OP_ACCEPT`
and a run of `acceptAllPending` take these places (`io/TcpListener.scala:104-111,135-152`). -/
inductive Turn where
  | idle
  | asked
  | cancelling
  | arrived
  | taking

/-- Credit left for the current accept turn (`io/TcpListener.scala:64,109-111,135-152`).
`replacedZero` distinguishes an explicit non-positive `ResumeAccepting` replacement in push mode
from normal batch exhaustion (`remaining 0`). -/
inductive Credit where
  | remaining (left : Nat)
  | replacedZero

/-- Numeric credit remaining for the current turn. -/
def creditLeft : Credit → Nat
  | .remaining n => n
  | .replacedZero => 0

/-- `acceptLimit` (`io/TcpListener.scala:64`). `batch` has `batch-accept-limit` in push mode. -/
structure Accepting where
  batch : Option Nat
  credit : Credit
  turn : Turn

/-- The connections that the listener may accept on the current turn. In push mode, normal batch
exhaustion refills to at least one, whereas an explicit non-positive `ResumeAccepting` replacement
yields zero for the current turn (`io/TcpListener.scala:109-111,135-152`). -/
def available (a : Accepting) : Nat :=
  match a.batch, a.credit with
  | none, c => creditLeft c
  | some _, .replacedZero => 0
  | some limit, .remaining 0 => Nat.max 1 limit
  | some _, .remaining n => n

/-- What a listener does next. -/
inductive AcceptAnswer where
  | take
  | try
  | wait
  | cancel

/-- `accepting`: a listener takes a connection when `available` has a place for it. In pull mode,
zero credit cancels a pending wait and holds any arrival until resumed. In push mode, an explicit
non-positive replacement accepts nothing on the current turn, restores the default batch, and rearms
readiness for the next turn (`io/TcpListener.scala:104-111,135-152`). -/
def Advances (a : Accepting) (answer : Option AcceptAnswer) (after : Accepting) : Prop :=
  after.batch = a.batch ∧
  (a.turn = .cancelling → answer = none ∧ after = a) ∧
  (a.turn = .asked → a.batch = none ∧ creditLeft a.credit = 0 →
    answer = some .cancel ∧ after = { a with turn := .cancelling }) ∧
  (a.turn = .asked → ¬ (a.batch = none ∧ creditLeft a.credit = 0) →
    answer = none ∧ after = a) ∧
  (a.turn = .arrived → 0 < available a →
    answer = some .take ∧ after.turn = .taking ∧ after.credit = .remaining (available a - 1)) ∧
  (a.turn = .arrived → available a = 0 → a.batch = none →
    answer = none ∧ after = a) ∧
  (a.turn = .arrived → a.credit = .replacedZero → ∀ limit, a.batch = some limit →
    answer = some .wait ∧ after = { a with turn := .asked, credit := .remaining (Nat.max 1 limit) }) ∧
  (a.turn = .taking → 0 < creditLeft a.credit →
    answer = some .try ∧ after = { a with turn := .asked }) ∧
  (a.turn = .taking → creditLeft a.credit = 0 → a.batch = none →
    answer = none ∧ after = { a with turn := .idle }) ∧
  (a.turn = .taking → creditLeft a.credit = 0 → ∀ limit, a.batch = some limit →
    answer = some .wait ∧ after = { a with turn := .asked, credit := .remaining (Nat.max 1 limit) }) ∧
  (a.turn = .idle → a.batch = none ∧ creditLeft a.credit = 0 →
    answer = none ∧ after = a) ∧
  (a.turn = .idle → a.credit = .replacedZero → ∀ limit, a.batch = some limit →
    answer = some .wait ∧ after = { a with turn := .asked }) ∧
  (a.turn = .idle → (a.batch = none ∧ 0 < creditLeft a.credit ∨
    (∃ limit, a.batch = some limit) ∧ a.credit ≠ .replacedZero) →
    answer = some .wait ∧ after = { a with turn := .asked, credit := .remaining (available a) })

end TcpConnection.Spec
