import Aeneas
/-
The causes whose stack trace `Logging.stackTraceFor` leaves out, stated from Pekko v2.0.0
`actor/src/main/scala/org/apache/pekko/event/Logging.scala:1165-1174`: `null` and `Error.NoCause`
print nothing, and a cause that is a `NoStackTrace` prints its class and its message alone.

Pekko tests the class of a `Throwable`. Here a cause is known by a text, the name of its type or its
`Debug` text, so the class is read from the text first.
-/

namespace LogStackTrace.Spec

open Aeneas.Std

/-- The classes without a stack trace: `Error.NoCause` (`event/Logging.scala:869`),
`ActorKilledException` (`actor/Actor.scala:177`) with the name of its value in Rust,
`DeathPactException` (`actor/Actor.scala:281-284`) and `AskTimeoutException`
(`pattern/AskSupport.scala:39`). -/
def noStackTraceClasses : List String :=
  ["NoCause", "ActorKilledException", "ActorKilledError", "DeathPactException", "AskTimeoutException"]

/-- The code points of `text`, which are its bytes for the ASCII names above. -/
def codes (text : String) : List Nat := text.toList.map Char.toNat

/-- A colon, which separates the segments of a path. -/
def isColon (byte : U8) : Bool := decide (byte.val = 58)

/-- A byte of a path: an ASCII letter, a digit, `_`, `:`, or a part of a character beyond ASCII. -/
def isPathByte (byte : U8) : Bool :=
  decide ((97 ≤ byte.val ∧ byte.val ≤ 122) ∨ (65 ≤ byte.val ∧ byte.val ≤ 90) ∨
    (48 ≤ byte.val ∧ byte.val ≤ 58) ∨ byte.val = 95 ∨ 128 ≤ byte.val)

/-- The class that `cause` names: the last segment of the path that it starts with, without the
colons at the end of the path. -/
def className (cause : List U8) : List U8 :=
  (((cause.takeWhile isPathByte).reverse.dropWhile isColon).takeWhile (fun b => !isColon b)).reverse

/-- Whether `cause` names a class without a stack trace. -/
def isNoStackTrace (cause : List U8) : Bool :=
  decide ((className cause).map (·.val) ∈ noStackTraceClasses.map codes)

/-- Where a failure without a recorded type name comes from, as `defaultDecider` tells failures apart
(`actor/FaultHandling.scala:218-223`). -/
inductive Origin where
  | initialization
  | kill
  | unhandledTerminated
  | receive
  | restart
  | nonException

/-- The exceptions of Pekko whose value the kernel recognises. -/
inductive Value where
  | actorKilled
  | deathPact
  | askTimeout
  | unknown

/-- The exception that Pekko itself raises: `ActorInitializationException`
(`actor/Actor.scala:198-199`), `ActorKilledException` (`actor/Actor.scala:177`),
`DeathPactException` (`actor/Actor.scala:282-284`) and `PostRestartException`
(`actor/Actor.scala:247-251`). In the other cases the actor raised a value of its own. -/
def raisedByPekko : Origin → Option String
  | .initialization => some "ActorInitializationException"
  | .kill => some "ActorKilledException"
  | .unhandledTerminated => some "DeathPactException"
  | .restart => some "PostRestartException"
  | .receive | .nonException => none

/-- The class of the value that the actor raised (`actor/Actor.scala:177,282-284`,
`pattern/AskSupport.scala:39`). -/
def classOfValue : Value → Option String
  | .actorKilled => some "ActorKilledException"
  | .deathPact => some "DeathPactException"
  | .askTimeout => some "AskTimeoutException"
  | .unknown => none

/-- The class of the `Throwable`: what Pekko raises stands around the value of the actor. -/
def failureClass (origin : Origin) (value : Value) : Option String :=
  (raisedByPekko origin).or (classOfValue value)

/-- Whether `Logging.stackTraceFor` leaves out the stack trace of a failure
(`event/Logging.scala:1165-1174`): its class, by the recorded name or else by `failureClass`, is one
of `noStackTraceClasses`. A class that nothing tells is `case other`, which has a stack trace. -/
def leavesOut (typeName : Option (List U8)) (origin : Origin) (value : Value) : Bool :=
  match typeName with
  | some recorded => isNoStackTrace recorded
  | none => (failureClass origin value).any (fun cls => decide (cls ∈ noStackTraceClasses))

end LogStackTrace.Spec
