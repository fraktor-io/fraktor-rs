/-
Whether an `EventFilter` eventMatches a log event, translated from the Quint model
`crates/actor-testkit/bundle/specs/interface/event_filter_match_contract.qnt` (#1408, #3939), which is checked by
Quint Verify and replayed against `EventFilter::apply`
(`crates/actor-testkit/bundle/src/event_filter/event_filter_impl.rs`) by
`crates/actor-testkit/bundle/src/event_filter_match_mbt_test.rs`.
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
| `aClassAcceptsItselfAlone`                | `AClassAcceptsItselfAlone`            |
| `anAskTimeoutIsEachOfItsClasses`          | `AnAskTimeoutIsEachOfItsClasses`      |
| `aParentAcceptsItsSubclassesAlone`        | `AParentAcceptsItsSubclassesAlone`    |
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

/-- `noCause` is `Error.NoCause`; `calledNoCause` is a class of an application with its name. -/
inductive Cause where
  | noCause
  | calledNoCause
  | killed
  | illegalState
  | askTimeout
  deriving DecidableEq, Repr

inductive FilterCause where
  | anyCause
  | isNoCause
  | isCalledNoCause
  | isKilled
  | isIllegalState
  | isAskTimeout
  | isTimeout
  | isException
  | isNoStackTrace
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
  | .calledNoCause => false
  | .killed => true
  | .illegalState => false
  | .askTimeout => true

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
  | .isCalledNoCause => event.cause == .calledNoCause
  | .isKilled => event.cause == .killed
  | .isIllegalState => event.cause == .illegalState
  | .isAskTimeout => event.cause == .askTimeout
  | .isTimeout => event.cause == .askTimeout
  | .isException => event.cause == .killed || event.cause == .illegalState || event.cause == .askTimeout
  | .isNoStackTrace => noStackTrace event.cause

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

/-- A filter for a class other than that of `Error.NoCause` matches no other cause
(TestEventListener.scala:334). -/
def AClassAcceptsItselfAlone (filter : Filter) (event : Event) : Prop :=
  isError filter.level = true → eventMatches filter event = true →
    (filter.cause = .isCalledNoCause → event.cause = .calledNoCause) ∧
    (filter.cause = .isKilled → event.cause = .killed) ∧
    (filter.cause = .isIllegalState → event.cause = .illegalState) ∧
    (filter.cause = .isAskTimeout → event.cause = .askTimeout)

/-- `class AskTimeoutException(..) extends TimeoutException(message) with NoStackTrace`
(AskSupport.scala:39): a filter for any of its classes takes it where the source and the text
match. -/
def AnAskTimeoutIsEachOfItsClasses (filter : Filter) (event : Event) : Prop :=
  isError filter.level = true → isError event.level = true →
    (filter.cause = .isAskTimeout ∨ filter.cause = .isTimeout ∨ filter.cause = .isException ∨
      filter.cause = .isNoStackTrace) →
    event.cause = .askTimeout → sourceMatches filter event = true →
    textMatches filter event.message = true → eventMatches filter event = true

/-- A filter for a class above others takes no cause outside of it (TestEventListener.scala:334). -/
def AParentAcceptsItsSubclassesAlone (filter : Filter) (event : Event) : Prop :=
  isError filter.level = true → eventMatches filter event = true →
    (filter.cause = .isTimeout → event.cause = .askTimeout) ∧
    (filter.cause = .isException → event.cause ≠ .noCause ∧ event.cause ≠ .calledNoCause) ∧
    (filter.cause = .isNoStackTrace → event.cause ≠ .calledNoCause ∧ event.cause ≠ .illegalState)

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
