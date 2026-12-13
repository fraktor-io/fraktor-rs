import HeavyQueueGuard
/-
Whether an `EventFilter` eventMatches a log event, translated from the Quint model
`crates/fraktor-testkit/specs/event_filter_match.qnt` (#1408), which is checked by
Quint Verify and replayed against `EventFilter::apply`
(`crates/fraktor-testkit/src/event_filter/event_filter_value.rs`) by
`crates/fraktor-testkit/src/event_filter/event_filter_match_mbt_test.rs`.
The model names the lines of Pekko v2.0.0
`testkit/src/main/scala/org/apache/pekko/testkit/TestEventListener.scala` it follows
(150-157, 332-337).

What is translated:

| `event_filter_match.qnt`                  | here                                  |
|-------------------------------------------|---------------------------------------|
| `Level`, `Text`, `Source`, `Cause`, ...   | the inductive types of the same names |
| `Filter`, `Event`                         | `Filter`, `Event`                     |
| `noStackTrace`, `rendered`, `textMatches`, `sourceMatches`, `causeMatches`, `isError`, `fastThrow` | the defs of the same names |
| `matches` (a Lean keyword)                | `eventMatches`                        |
| `Prefix`                                  | `Mode.startsWith`                     |
| `levelMustAgree`                          | `LevelMustAgree`                      |
| `causeTypeComesFirst`                     | `CauseTypeComesFirst`                 |
| `noStackTraceWithoutMessagesMatches`      | `NoStackTraceWithoutMessagesMatches`  |
| `ordinaryCauseWithoutMessagesReadsNull`   | `OrdinaryCauseWithoutMessagesReadsNull` |
| `missingMessageReadsAsNull`               | `MissingMessageReadsAsNull`           |
| `emptyIsNotMissing`                       | `EmptyIsNotMissing`                   |
-/

namespace EventFilterMatch.Spec

inductive Level where
  | error
  | warning
  deriving DecidableEq, Repr

inductive Text where
  | missing
  | boom
  | null
  | empty
  deriving DecidableEq, Repr

inductive Source where
  | subject
  | other
  deriving DecidableEq, Repr

inductive FilterSource where
  | anySource
  | onlySubject
  | onlyOther
  deriving DecidableEq, Repr

inductive Cause where
  | noCause
  | killed
  | illegalState
  deriving DecidableEq, Repr

inductive FilterCause where
  | anyCause
  | isNoCause
  | isKilled
  | isIllegalState
  deriving DecidableEq, Repr

inductive Mode where
  | exact
  | startsWith
  | anyText
  deriving DecidableEq, Repr

structure Event where
  level : Level
  source : Source
  message : Text
  cause : Cause
  causeMessage : Text
  deriving DecidableEq, Repr

structure Filter where
  level : Level
  source : FilterSource
  cause : FilterCause
  mode : Mode
  text : Text
  deriving DecidableEq, Repr

def noStackTrace : Cause → Bool
  | .noCause => true
  | .killed => true
  | .illegalState => false

/-- `EventFilter.doMatch`: a `null` message is compared as `"null"`. -/
def rendered (text : Text) : Text :=
  if text = .missing then .null else text

def textMatches (filter : Filter) (text : Text) : Bool :=
  match filter.mode with
  | .anyText => true
  | .exact => rendered text == filter.text
  | .startsWith => filter.text == .empty || rendered text == filter.text

def sourceMatches (filter : Filter) (event : Event) : Bool :=
  match filter.source with
  | .anySource => true
  | .onlySubject => event.source == .subject
  | .onlyOther => event.source == .other

def causeMatches (filter : Filter) (event : Event) : Bool :=
  match filter.cause with
  | .anyCause => true
  | .isNoCause => true
  | .isKilled => event.cause == .killed
  | .isIllegalState => event.cause == .illegalState

def isError : Level → Bool
  | .error => true
  | .warning => false

def fastThrow (event : Event) : Bool :=
  event.message == .missing && event.causeMessage == .missing && noStackTrace event.cause

/-- `ErrorFilter.eventMatches` (TestEventListener.scala:332-337). -/
def eventMatches (filter : Filter) (event : Event) : Bool :=
  filter.level == event.level &&
  (!isError filter.level || causeMatches filter event) &&
  ((isError filter.level && fastThrow event) ||
    (sourceMatches filter event &&
      (textMatches filter event.message || (isError filter.level && textMatches filter event.causeMessage))))

def LevelMustAgree (filter : Filter) (event : Event) : Prop :=
  eventMatches filter event = true → filter.level = event.level

def CauseTypeComesFirst (filter : Filter) (event : Event) : Prop :=
  isError filter.level = true → causeMatches filter event = false → eventMatches filter event = false

def NoStackTraceWithoutMessagesMatches (filter : Filter) (event : Event) : Prop :=
  filter.level = event.level → isError filter.level = true → causeMatches filter event = true →
    fastThrow event = true → eventMatches filter event = true

def OrdinaryCauseWithoutMessagesReadsNull (filter : Filter) (event : Event) : Prop :=
  filter.level = event.level → isError filter.level = true → causeMatches filter event = true →
    event.message = .missing → event.causeMessage = .missing → noStackTrace event.cause = false →
    eventMatches filter event = (sourceMatches filter event && textMatches filter .null)

def MissingMessageReadsAsNull (filter : Filter) (event : Event) : Prop :=
  isError event.level = false → event.message = .missing →
    eventMatches filter event = eventMatches filter { event with message := .null }

def EmptyIsNotMissing (filter : Filter) (event : Event) : Prop :=
  filter.mode = .exact → filter.text = .null → event.message = .empty →
    event.causeMessage ≠ .missing → event.causeMessage ≠ .null → eventMatches filter event = false

end EventFilterMatch.Spec
