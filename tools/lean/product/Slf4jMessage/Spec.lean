/-
The message `Slf4jLogger` hands on for a log event, as the tracing logger writes it and as the
typed testkit converts and matches it (#1408), with the throwable that both hand on (#3877, #3931). Translated from the Quint models
`crates/actor/bundle/specs/interface/tracing_logger_message_contract.qnt` (replayed against `TracingLogger` by
`crates/actor/bundle/tests/tracing_logger_message_mbt_test.rs`) and
`crates/actor-testkit-typed/bundle/specs/interface/logging_event_message_contract.qnt` (replayed against
`LoggingEvent::from_log_event` and `LoggingTestKit::matches` by
`crates/actor-testkit-typed/bundle/tests/quint_replays/logging_event_message_mbt_test.rs`). The models name the lines
of Pekko v2.0.0 they follow (`Slf4jLogger.scala:94-128`, `TestAppender.scala:104`,
`LoggingTestKitImpl.scala:64-74`).

What is translated:

| `.qnt`                                   | here                                     |
|------------------------------------------|------------------------------------------|
| `Level`, `Text`, `Cause`, `Event`        | the types of the same names              |
| tracing `Logged`, `slf4jMessage`, `written`, `logged` | `Tracing.Logged`, `Tracing.slf4jMessage`, `Tracing.written`, `Tracing.logged` |
| tracing `presentMessageIsLogged` ...     | `Tracing.PresentMessageIsLogged` ...     |
| typed `Contains`, `Pattern`, `Custom`, `Filter` | `Typed.Needle`, `Typed.Pattern`, `Typed.Custom`, `Typed.Kit` |
| typed `converted`, `orEmpty`, `containsText`, `patternMatches`, `customHolds`, `matches` | `Typed.converted`, `Typed.orEmpty`, `Typed.containsText`, `Typed.patternMatches`, `Typed.customHolds`, `Typed.kitMatches` |
| typed `presentMessageIsKept` ...         | `Typed.PresentMessageIsKept` ...         |
| typed `CauseName`                        | not translated: `converted` and `thrown` do not read it (#3939) |
| tracing and typed `Throwable`, `thrown`  | `Option Text`, `Typed.thrown`: `none` is `NoThrowable`, `some message` is `Thrown` |
-/

namespace Slf4jMessage.Spec

inductive Level where
  | error
  | warning
  | info
  | debug
  deriving DecidableEq, Repr

/-- `missing` is Pekko's null. -/
inductive Text where
  | missing
  | boom
  | empty
  | null
  deriving DecidableEq, Repr

/-- `absent`: no cause; `noCause`: `Error.NoCause` itself; `real`: any other, whatever its name is. -/
inductive Cause where
  | absent
  | noCause
  | real
  deriving DecidableEq, Repr

structure Event where
  level : Level
  message : Text
  cause : Cause
  causeMessage : Text
  deriving DecidableEq, Repr

namespace Tracing

inductive Logged where
  | boom
  | empty
  | null
  deriving DecidableEq, Repr

def slf4jMessage (event : Event) : Text :=
  match event.level with
  | .error => if event.message ≠ .missing then event.message
      else if event.cause = .real then event.causeMessage else .missing
  | .warning => if event.message ≠ .missing then event.message
      else if event.cause ≠ .absent then event.causeMessage else .missing
  | .info => event.message
  | .debug => event.message

/-- The tracing model has no `"null"` text of its own; a null one is written as `null`. -/
def written : Text → Logged
  | .missing => .null
  | .boom => .boom
  | .empty => .empty
  | .null => .null

def logged (event : Event) : Logged := written (slf4jMessage event)

def PresentMessageIsLogged (event : Event) : Prop :=
  event.message ≠ .missing → logged event = written event.message

def ErrorTakesRealCauseMessage (event : Event) : Prop :=
  event.level = .error → event.message = .missing →
    logged event = (if event.cause = .real then written event.causeMessage else .null)

def WarningTakesAnyCauseMessage (event : Event) : Prop :=
  event.level = .warning → event.message = .missing →
    logged event = (if event.cause ≠ .absent then written event.causeMessage else .null)

def InfoAndDebugWriteNull (event : Event) : Prop :=
  (event.level = .info ∨ event.level = .debug) → event.message = .missing → logged event = .null

end Tracing

namespace Typed

inductive Needle where
  | anyText
  | containsEmpty
  | containsNull
  | containsBoom
  deriving DecidableEq, Repr

/-- `^$` and `^null$`. -/
inductive Pattern where
  | anyPattern
  | onlyEmpty
  | onlyNull
  deriving DecidableEq, Repr

inductive Custom where
  | noCustom
  | isMissing
  | isEmpty
  | isNull
  deriving DecidableEq, Repr

structure Kit where
  needle : Needle
  pattern : Pattern
  custom : Custom
  deriving DecidableEq, Repr

def converted (event : Event) : Text :=
  match event.level with
  | .error => if event.message ≠ .missing then event.message
      else if event.cause = .real then event.causeMessage else .missing
  | .warning => if event.message ≠ .missing then event.message
      else if event.cause ≠ .absent then event.causeMessage else .missing
  | .info => if event.message = .missing then .null else event.message
  | .debug => if event.message = .missing then .null else event.message

/-- The throwable of an event in both models, by its message (`Slf4jLogger.scala:94-128`). -/
def thrown (event : Event) : Option Text :=
  match event.level with
  | .error => if event.cause = .real then some event.causeMessage else none
  | .warning => if event.cause ≠ .absent then some event.causeMessage else none
  | .info => none
  | .debug => none

/-- `messageOrEmpty`. -/
def orEmpty (text : Text) : Text := if text = .missing then .empty else text

def containsText (text : Text) : Needle → Bool
  | .anyText => true
  | .containsEmpty => true
  | .containsNull => orEmpty text = .null
  | .containsBoom => orEmpty text = .boom

def patternMatches (text : Text) : Pattern → Bool
  | .anyPattern => true
  | .onlyEmpty => orEmpty text = .empty
  | .onlyNull => orEmpty text = .null

def customHolds (text : Text) : Custom → Bool
  | .noCustom => true
  | .isMissing => text = .missing
  | .isEmpty => text = .empty
  | .isNull => text = .null

/-- `matches` in the model (a Lean keyword). -/
def kitMatches (kit : Kit) (text : Text) : Bool :=
  containsText text kit.needle && patternMatches text kit.pattern && customHolds text kit.custom

def PresentMessageIsKept (event : Event) : Prop :=
  event.message ≠ .missing → converted event = event.message

def ErrorTakesRealCauseMessage (event : Event) : Prop :=
  event.level = .error → event.message = .missing →
    converted event = (if event.cause = .real then event.causeMessage else .missing)

def WarningTakesAnyCauseMessage (event : Event) : Prop :=
  event.level = .warning → event.message = .missing →
    converted event = (if event.cause ≠ .absent then event.causeMessage else .missing)

def InfoAndDebugFormatNull (event : Event) : Prop :=
  (event.level = .info ∨ event.level = .debug) → event.message = .missing → converted event = .null

def ThrowableKeepsTheCauseMessage (event : Event) : Prop :=
  (event.level = .error ∨ event.level = .warning) → event.cause = .real → thrown event = some event.causeMessage

def OnlyAnErrorHidesNoCause (event : Event) : Prop :=
  event.cause = .noCause →
    (event.level = .error → thrown event = none) ∧
    (event.level = .warning → thrown event = some event.causeMessage)

def NoThrowableWithoutCause (event : Event) : Prop :=
  event.cause = .absent → thrown event = none

/-- The model gives no cause to an info or a debug event, so there it is a case of
`noThrowableWithoutCause`; here it holds for any cause (`Slf4jLogger.scala:120-128`). -/
def InfoAndDebugHaveNoThrowable (event : Event) : Prop :=
  (event.level = .info ∨ event.level = .debug) → thrown event = none

def TextAndPatternReadMissingAsEmpty (event : Event) (kit : Kit) : Prop :=
  converted event = .missing →
    containsText (converted event) kit.needle = containsText .empty kit.needle ∧
    patternMatches (converted event) kit.pattern = patternMatches .empty kit.pattern ∧
    customHolds (converted event) kit.custom = (kit.custom = .noCustom ∨ kit.custom = .isMissing)

end Typed

/-- The name of the logger of an event. `Logger.apply(logClass, logSource)` takes the class of the source,
and the text of the source when it has no class (`Slf4jLogger.scala:51-54`). `setLoggerName` of a typed
actor replaces both (`actor/typed/internal/ActorContextImpl.scala:184-187`). -/
def loggerName {Name : Type} (ownName logClass : Option Name) (logSource : Name) : Name :=
  ownName.getD (logClass.getD logSource)

/-- The names of the values that `withMdc` puts in the MDC itself, in the order of `Slf4jLogger.scala:145-152`. -/
def mdcKeys : List String :=
  ["pekkoSource", "sourceThread", "pekkoTimestamp", "sourceActorSystem", "pekkoAddress", "pekkoUid"]

end Slf4jMessage.Spec
