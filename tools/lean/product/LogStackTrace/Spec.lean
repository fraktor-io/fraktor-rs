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

end LogStackTrace.Spec
