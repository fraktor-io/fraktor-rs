import Aeneas
/-
The causes whose stack trace a log event leaves out, translated from the Quint contract
`crates/actor/kernel/specs/interface/log_stack_trace_contract.qnt`, which cites Pekko v2.0.0 at each
declaration. `Throwable.isNoStackTrace` is the membership in `NO_STACK_TRACE`, `noStackTraceClasses`
are the classes of Pekko in it, `raisedByPekko` and `classOfValue` have the names of the contract,
`failureClass` is `causeOf`, and `leavesOut` is `stackTraceFor` with the answer `ClassAndMessage`.

The kernel tells two more cases apart than an actor can bring about, so the contract has no step for
them. `Origin.nonException` is the fall-through of `defaultDecider` (`actor/FaultHandling.scala:218-223`),
where the value decides as for `receive`. `Value.deathPact` is a `DeathPactException` as a value.
-/

namespace LogStackTrace.Spec

open Aeneas.Std

/-- The classes without a stack trace: `ActorKilledException` (`actor/Actor.scala:177`),
`DeathPactException` (`actor/Actor.scala:282-284`) and `AskTimeoutException`
(`pattern/AskSupport.scala:39`). `Error.NoCause` is none of them: `stackTraceFor` compares the object
itself before it looks at the class (`event/Logging.scala:1166`), so a cause that is only called
`NoCause` is `case other` (#3939). -/
def noStackTraceClasses : List String :=
  ["ActorKilledException", "DeathPactException", "AskTimeoutException"]

/-- The code points of `text`, which are its bytes for the ASCII names above. -/
def codes (text : String) : List Nat := text.toList.map Char.toNat

/-- Whether `text` is exactly the name of a class without a stack trace. -/
def isNoStackTrace (text : List U8) : Bool :=
  decide (text.map (·.val) ∈ noStackTraceClasses.map codes)

/-- Where a failure comes from, as `defaultDecider` tells failures apart
(`actor/FaultHandling.scala:218-223`). -/
inductive Origin where
  | initialization
  | kill
  | unhandledTerminated
  | receive
  | restart
  | nonException

/-- What the kernel knows of the value that the actor raised: one of the exceptions of Pekko, an
exception of the application that mixes in `NoStackTrace` as `MyCause` does (`LoggerSpec.scala:331`),
or anything else. -/
inductive Value where
  | actorKilled
  | deathPact
  | askTimeout
  | applicationNoStackTrace
  | unknown

/-- A `Throwable` as `stackTraceFor` sees it: a class of Pekko by its name, or a class of the
application, of which only matters whether it mixes in `NoStackTrace`. -/
inductive Throwable where
  | pekko (className : String)
  | application (mixesInNoStackTrace : Bool)

/-- The type test `case _: NoStackTrace` (`event/Logging.scala:1167`). -/
def Throwable.isNoStackTrace : Throwable → Bool
  | .pekko className => decide (className ∈ noStackTraceClasses)
  | .application mixesInNoStackTrace => mixesInNoStackTrace

/-- The name of a class of Pekko. The kernel knows none of an application. -/
def Throwable.pekkoName : Throwable → Option String
  | .pekko className => some className
  | .application _ => none

/-- The exception that Pekko itself raises: `ActorInitializationException`
(`actor/Actor.scala:198-199`), `ActorKilledException` (`actor/Actor.scala:177`),
`DeathPactException` (`actor/Actor.scala:282-284`) and `PostRestartException`
(`actor/Actor.scala:247-251`). In the other cases the actor raised a value of its own. -/
def raisedByPekko : Origin → Option Throwable
  | .initialization => some (.pekko "ActorInitializationException")
  | .kill => some (.pekko "ActorKilledException")
  | .unhandledTerminated => some (.pekko "DeathPactException")
  | .restart => some (.pekko "PostRestartException")
  | .receive | .nonException => none

/-- The class of the value that the actor raised (`actor/Actor.scala:177,282-284`,
`pattern/AskSupport.scala:39`, `LoggerSpec.scala:331`). -/
def classOfValue : Value → Throwable
  | .actorKilled => .pekko "ActorKilledException"
  | .deathPact => .pekko "DeathPactException"
  | .askTimeout => .pekko "AskTimeoutException"
  | .applicationNoStackTrace => .application true
  | .unknown => .application false

/-- The class of the `Throwable`: what Pekko raises stands around the value of the actor. -/
def failureClass (origin : Origin) (value : Value) : Throwable :=
  (raisedByPekko origin).getD (classOfValue value)

/-- Whether `Logging.stackTraceFor` leaves out the stack trace of a failure
(`event/Logging.scala:1165-1174`): its `failureClass` is a `NoStackTrace`. Every other class is
`case other`, which has a stack trace. -/
def leavesOut (origin : Origin) (value : Value) : Bool :=
  (failureClass origin value).isNoStackTrace

end LogStackTrace.Spec
