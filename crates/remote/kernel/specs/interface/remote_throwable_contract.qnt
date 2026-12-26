// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What `Done` and a failure are on the wire of the serializer for small messages, and what a failure
// that arrives is read as: its own type, or the replacement that keeps its text.
//
// The classes are those of the spec: one with a constructor for a cause, one without, the replacement
// itself, which has neither constructor, one that only the disabled Java serializer takes, and one that
// the receiver does not have. The texts are left out: a replay checks them.
//
// Left out: a cause below the bound on nesting, which is one more cause that cannot be read.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:36-124, remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:67-71, remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:60-115, remote/src/main/protobuf/ContainerFormats.proto:59-93
// spec: remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:52-107, remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:121, remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:187-207
// Differences: none.
module remote_throwable_contract {
  // fraktor-added: bound of the calls in one run of the model.
  pure val MAX_CALLS = 6

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:44-84
  pure val CLASSES: Set[Class] = Set(TestException, TimeoutException, Replacement, IllegalStateException, Stranger)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:44-84
  type Class = TestException | TimeoutException | Replacement | IllegalStateException | Stranger

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/protobuf/ContainerFormats.proto:59-73
  type Cause = NoCause | CausedBy(Class) | CausedByNoFailure | CausedByUnreadable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/protobuf/ContainerFormats.proto:69-93
  type Defect = Intact | WithoutClassName | WithoutSerializer | WithoutLineNumber

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/protobuf/ContainerFormats.proto:69-74
  type Frame = { class: Class, cause: Cause, defect: Defect }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:326-332
  type Wire = Empty | DoneFrame | ThrowableFrame(Frame)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:80-109
  type Name = NameOf(Class) | UnknownName

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:68-110
  type Outcome =
    | Idle
    | ReadDone
    | Rebuilt({ class: Class, cause: Cause })
    | Replaced(Name)
    | Refused

  // fraktor-added: the bytes on their way, those that were read last, and what they were read as.
  type State = { wire: Wire, read: Wire, outcome: Outcome, calls: int }

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: nothing is on its way.
  pure val initial: State = { wire: Empty, read: Empty, outcome: Idle, calls: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:44-46
  pure def isBound(c: Class): bool = c.in(Set(TestException, TimeoutException, Replacement))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:77
  pure def isKnown(c: Class): bool = c != Stranger

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:97
  pure def takesText(c: Class): bool = c.in(Set(TestException, TimeoutException))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:93-95
  pure def takesCause(c: Class): bool = c == TestException

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:68-91
  pure def enclosed(cause: Cause): Cause =
    match cause {
      | CausedBy(c) => if (isBound(c)) cause else CausedBy(Replacement)
      | _ => cause
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:36-56
  pure def written(c: Class, cause: Cause): Wire =
    ThrowableFrame({ class: c, cause: enclosed(cause), defect: Intact })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:72-110
  pure def replacedBy(c: Class): Outcome =
    Replaced(if (isKnown(c) and not(isBound(c))) UnknownName else NameOf(c))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:91-98
  pure def causeIsRead(cause: Cause): bool =
    match cause {
      | CausedBy(_) => true
      | _ => false
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:72-110
  pure def rebuiltFrom(frame: Frame): Outcome =
    if (not(isBound(frame.class))) replacedBy(frame.class)
    else if (frame.cause == NoCause and takesText(frame.class)) Rebuilt({ class: frame.class, cause: NoCause })
    else if (causeIsRead(frame.cause) and takesCause(frame.class))
      Rebuilt({ class: frame.class, cause: enclosed(frame.cause) })
    else replacedBy(frame.class)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:68-70
  pure def outcomeOf(wire: Wire): Outcome =
    match wire {
      | Empty => Idle
      | DoneFrame => ReadDone
      | ThrowableFrame(frame) => if (frame.defect == Intact) rebuiltFrom(frame) else Refused
    }

  // fraktor-added: the bytes are read, with `outcome`.
  pure def readAs(s: State, outcome: Outcome): State =
    { wire: Empty, read: s.wire, outcome: outcome, calls: s.calls + 1 }

  // fraktor-added: the failure on its way satisfies `condition`.
  pure def carries(s: State, condition: Frame => bool): bool =
    match s.wire {
      | ThrowableFrame(frame) => condition(frame)
      | _ => false
    }

  // fraktor-added: the bytes that are put on the way.
  pure def sent(s: State, wire: Wire): State = { ...s, wire: wire, outcome: Idle, calls: s.calls + 1 }

  // fraktor-added: nothing is on its way.
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:71
  action writeDone: bool = all { state.calls < MAX_CALLS, state.wire == Empty, state' = sent(state, DoneFrame) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:36-56
  action write(c: Class, cause: Cause): bool = all {
    state.calls < MAX_CALLS,
    state.wire == Empty,
    cause == NoCause or takesCause(c),
    state' = sent(state, written(c, cause)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/protobuf/ContainerFormats.proto:69-93
  action arrive(c: Class, cause: Cause, defect: Defect): bool = all {
    state.calls < MAX_CALLS,
    state.wire == Empty,
    state' = sent(state, ThrowableFrame({ class: c, cause: cause, defect: defect })),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/MiscMessageSerializer.scala:433-439
  action read: bool = all {
    state.calls < MAX_CALLS,
    state.wire != Empty,
    state' = readAs(state, outcomeOf(state.wire)),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet ownClass = Set(TestException, TimeoutException).oneOf()
    nondet ownCause = CLASSES.map(k => CausedBy(k)).union(Set(NoCause)).oneOf()
    nondet c = CLASSES.oneOf()
    nondet cause = CLASSES.map(k => CausedBy(k)).union(Set(NoCause, CausedByNoFailure, CausedByUnreadable)).oneOf()
    nondet defect = Set(Intact, WithoutClassName, WithoutSerializer, WithoutLineNumber).oneOf()
    any { writeDone, write(ownClass, ownCause), arrive(c, cause, defect), read }
  }

  // fraktor-added: negative control, a reader that fails for a class it does not have.
  action mutantReadRefusesStrangers: bool = all {
    state.calls < MAX_CALLS,
    carries(state, f => f.defect == Intact and f.class == Stranger),
    state' = readAs(state, Refused),
  }

  // fraktor-added: negative control, a reader that rebuilds a class without a serializer.
  action mutantReadBuildsUnbound: bool = all {
    state.calls < MAX_CALLS,
    carries(state, f => f.defect == Intact and f.class == IllegalStateException and f.cause == NoCause),
    state' = readAs(state, Rebuilt({ class: IllegalStateException, cause: NoCause })),
  }

  // fraktor-added: negative control, a replacement that names a class without a serializer.
  action mutantReadNamesUnbound: bool = all {
    state.calls < MAX_CALLS,
    carries(state, f => f.defect == Intact and f.class == IllegalStateException),
    state' = readAs(state, Replaced(NameOf(IllegalStateException))),
  }

  // fraktor-added: negative control, a reader that leaves out a cause that the class does not take.
  action mutantReadDropsCause: bool = all {
    state.calls < MAX_CALLS,
    carries(state, f => f.defect == Intact and f.class == TimeoutException and f.cause != NoCause),
    state' = readAs(state, Rebuilt({ class: TimeoutException, cause: NoCause })),
  }

  // fraktor-added: negative control, a reader that fails when the cause does.
  action mutantReadFailsWithCause: bool = all {
    state.calls < MAX_CALLS,
    carries(state, f => f.defect == Intact and f.class == TestException and f.cause.in(Set(CausedByNoFailure, CausedByUnreadable))),
    state' = readAs(state, Refused),
  }

  // fraktor-added: negative control, a reader that replaces a failure whose bytes lack a field.
  action mutantReadReplacesMalformed: bool = all {
    state.calls < MAX_CALLS,
    carries(state, f => f.defect.in(Set(WithoutSerializer, WithoutLineNumber))),
    state' = readAs(state, Replaced(UnknownName)),
  }

  // fraktor-added: negative control, a writer that leaves the cause to a serializer that is disabled.
  action mutantWriteKeepsCause(cause: Cause): bool = all {
    state.calls < MAX_CALLS,
    state.wire == Empty,
    enclosed(cause) != cause,
    state' = sent(state, ThrowableFrame({ class: TestException, cause: cause, defect: Intact })),
  }

  // fraktor-added: the walks of `mutantReadRefusesStrangers`.
  action mutantStepReadRefusesStrangers: bool = {
    nondet c = CLASSES.oneOf()
    nondet cause = Set(NoCause, CausedBy(TestException), CausedByNoFailure, CausedByUnreadable).oneOf()
    nondet defect = Set(Intact, WithoutSerializer, WithoutLineNumber).oneOf()
    any { arrive(c, cause, defect), read, mutantReadRefusesStrangers }
  }

  // fraktor-added: the walks of `mutantReadBuildsUnbound`.
  action mutantStepReadBuildsUnbound: bool = {
    nondet c = CLASSES.oneOf()
    nondet cause = Set(NoCause, CausedBy(TestException), CausedByNoFailure, CausedByUnreadable).oneOf()
    nondet defect = Set(Intact, WithoutSerializer, WithoutLineNumber).oneOf()
    any { arrive(c, cause, defect), read, mutantReadBuildsUnbound }
  }

  // fraktor-added: the walks of `mutantReadNamesUnbound`.
  action mutantStepReadNamesUnbound: bool = {
    nondet c = CLASSES.oneOf()
    nondet cause = Set(NoCause, CausedBy(TestException), CausedByNoFailure, CausedByUnreadable).oneOf()
    nondet defect = Set(Intact, WithoutSerializer, WithoutLineNumber).oneOf()
    any { arrive(c, cause, defect), read, mutantReadNamesUnbound }
  }

  // fraktor-added: the walks of `mutantReadDropsCause`.
  action mutantStepReadDropsCause: bool = {
    nondet c = CLASSES.oneOf()
    nondet cause = Set(NoCause, CausedBy(TestException), CausedByNoFailure, CausedByUnreadable).oneOf()
    nondet defect = Set(Intact, WithoutSerializer, WithoutLineNumber).oneOf()
    any { arrive(c, cause, defect), read, mutantReadDropsCause }
  }

  // fraktor-added: the walks of `mutantReadFailsWithCause`.
  action mutantStepReadFailsWithCause: bool = {
    nondet c = CLASSES.oneOf()
    nondet cause = Set(NoCause, CausedBy(TestException), CausedByNoFailure, CausedByUnreadable).oneOf()
    nondet defect = Set(Intact, WithoutSerializer, WithoutLineNumber).oneOf()
    any { arrive(c, cause, defect), read, mutantReadFailsWithCause }
  }

  // fraktor-added: the walks of `mutantReadReplacesMalformed`.
  action mutantStepReadReplacesMalformed: bool = {
    nondet c = CLASSES.oneOf()
    nondet cause = Set(NoCause, CausedBy(TestException), CausedByNoFailure, CausedByUnreadable).oneOf()
    nondet defect = Set(Intact, WithoutSerializer, WithoutLineNumber).oneOf()
    any { arrive(c, cause, defect), read, mutantReadReplacesMalformed }
  }

  // fraktor-added: the walks of `mutantWriteKeepsCause`.
  action mutantStepWriteKeepsCause: bool = {
    nondet ownClass = Set(TestException).oneOf()
    nondet ownCause = CLASSES.map(k => CausedBy(k)).oneOf()
    any { write(ownClass, ownCause), read, mutantWriteKeepsCause(ownCause) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:75-88
  val onlyBoundClassesAreRebuilt: bool =
    match state.outcome {
      | Rebuilt(failure) => isBound(failure.class) and takesText(failure.class)
      | _ => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:68-70
  val onlyMalformedBytesAreRefused: bool =
    match state.read {
      | ThrowableFrame(frame) => state.wire == Empty implies (state.outcome == Refused iff frame.defect != Intact)
      | _ => state.outcome != Refused
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:91-104
  val noCauseIsLost: bool =
    match state.outcome {
      | Rebuilt(failure) => failure.cause == NoCause implies carries({ ...state, wire: state.read }, f => f.cause == NoCause)
      | _ => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:80-88
  val replacementsHideUnboundClasses: bool =
    match state.outcome {
      | Replaced(name) => name != NameOf(IllegalStateException)
      | _ => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:68-110
  val invariant: bool = and {
    onlyBoundClassesAreRebuilt,
    onlyMalformedBytesAreRefused,
    noCauseIsLost,
    replacementsHideUnboundClasses,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:121
  run doneTest = init
    .then(writeDone).expect(state.wire == DoneFrame and invariant)
    .then(read).expect(state.outcome == ReadDone and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:100-104
  run failuresKeepTheirTypeTest = init
    .then(write(TestException, NoCause)).then(read)
    .expect(state.outcome == Rebuilt({ class: TestException, cause: NoCause }) and invariant)
    .then(write(TestException, CausedBy(TestException))).then(read)
    .expect(state.outcome == Rebuilt({ class: TestException, cause: CausedBy(TestException) }) and invariant)
    .then(write(TimeoutException, NoCause)).then(read)
    .expect(state.outcome == Rebuilt({ class: TimeoutException, cause: NoCause }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:260-271
  run causeWithoutSerializerIsReplacedTest = init
    .then(write(TestException, CausedBy(IllegalStateException))).then(read)
    .expect(state.outcome == Rebuilt({ class: TestException, cause: CausedBy(Replacement) }) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:72-110
  run failuresAreReplacedTest = init
    .then(arrive(Stranger, NoCause, Intact)).then(read)
    .expect(state.outcome == Replaced(NameOf(Stranger)) and invariant)
    .then(arrive(IllegalStateException, NoCause, Intact)).then(read)
    .expect(state.outcome == Replaced(UnknownName) and invariant)
    .then(arrive(TimeoutException, CausedBy(TestException), Intact)).then(read)
    .expect(state.outcome == Replaced(NameOf(TimeoutException)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:91-109
  run unreadableCauseIsNoErrorTest = init
    .then(arrive(TestException, CausedByNoFailure, Intact)).then(read)
    .expect(state.outcome == Replaced(NameOf(TestException)) and invariant)
    .then(arrive(TestException, CausedByUnreadable, Intact)).then(read)
    .expect(state.outcome == Replaced(NameOf(TestException)) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:68-70
  run malformedBytesAreRefusedTest = init
    .then(arrive(TestException, NoCause, WithoutClassName)).then(read).expect(state.outcome == Refused and invariant)
    .then(arrive(Stranger, NoCause, WithoutLineNumber)).then(read).expect(state.outcome == Refused and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadRefusesStrangersTest = init.then(arrive(Stranger, NoCause, Intact)).then(mutantReadRefusesStrangers).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadBuildsUnboundTest = init.then(arrive(IllegalStateException, NoCause, Intact)).then(mutantReadBuildsUnbound).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadNamesUnboundTest = init.then(arrive(IllegalStateException, NoCause, Intact)).then(mutantReadNamesUnbound).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadDropsCauseTest = init.then(arrive(TimeoutException, CausedBy(TestException), Intact)).then(mutantReadDropsCause).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadFailsWithCauseTest = init.then(arrive(TestException, CausedByUnreadable, Intact)).then(mutantReadFailsWithCause).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadReplacesMalformedTest = init.then(arrive(TestException, NoCause, WithoutLineNumber)).then(mutantReadReplacesMalformed).expect(not(invariant))
}
