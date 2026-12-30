// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which serializer a message of remoting has when the settings replace or remove the rows of
// `serialization-bindings` that remoting brings.
//
// - A row of remoting is more specific than the one of `java.io.Serializable`, so it wins.
// - The alias `none` removes a row, and only that row. The class still has the serializer of
//   `java.io.Serializable` when its values are serializable for the JVM.
// - A class that no row covers has no serializer.
// - A failure is a `java.lang.Throwable`, and remoting binds that class to the Java serializer, which is
//   disabled. A failure without a row of its own has that one, whatever `java.io.Serializable` is bound to.
//
// A failure crosses the wire in another message, such as `Status.Failure`. When only the Java serializer
// takes it, `ThrowableNotSerializableException` crosses the wire instead. A failure that arrives by its name
// is rebuilt only when another serializer takes its class.
//
// `ArteryMessage` is the row of the control messages, which have no rows of their own. Every other row
// has one setting here, because the rows do not depend on each other. The rows of the failures have a setting
// of their own, except that of the replacement, which can then be there without them. Left out: the texts, the
// causes and the frames of a failure (`remote_throwable_contract.qnt`).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:317-347, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:462-476, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:510-523, remote/src/main/resources/reference.conf:30-112, actor/src/main/resources/reference.conf:863-866, remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:36-80, remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:60-94, remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:72-110
// spec: actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:214-228, actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:248-258, remote/src/test/scala/org/apache/pekko/remote/serialization/ArteryMessageSerializerSpec.scala:43-71, remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:187-299
// Differences: `StatusReply` stands for the replies of two Rust types, not of every type argument.
//
// CAUTION (2026-12-31, #3757): the JVM erases the type argument of `StatusReply[T]`, so in Pekko the row of the
// class covers a reply of every `T`. Rust makes a type of its own out of each `StatusReply<T>`. The row covers
// `StatusReply<Message>`, the default form, and `StatusReply<StatusReplyAck>`, the type of `StatusReply::ack`. A
// reply of any other `T` has no row in the built-in bindings of remoting, whatever the settings of this model say.
// An application can register its own serializer for such a type (`SerializationSetup`). This model has no such reply.
// Recorded in `docs/pekko-differences/3757-status-reply-type-argument.yaml`.
module remote_serializer_fallback_contract {
  // fraktor-added: a system without settings.
  pure val DEFAULTS: Settings =
    { artery: Reference, failures: Reference, others: Reference, throwable: Reference, serializable: Reference }

  // The failures that remoting binds, `AskTimeoutException`, which extends one of them, and
  // `IllegalStateException`, which stands for one of the application and has no row.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:65-71
  pure val FAILURES: Set[Class] = Set(
    ActorInitializationException, ActorKilledException, InvalidActorNameException, InvalidMessageException,
    TimeoutException, AskTimeoutException, ThrowableNotSerializableException, IllegalStateException,
  )

  // The messages that a walk asks for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:31-97
  pure val CLASSES: Set[Class] = Set(
    Flush, FlushAck, ArteryHeartbeatRsp, SystemMessage, GeneratedMessage, Identify, Address, Optional,
    StatusReply,
  ).union(FAILURES)

  // `Address` and `Identify` are case classes, which the Scala compiler makes serializable.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:31-97
  type Class = Flush | FlushAck | ArteryHeartbeatRsp | SystemMessage | GeneratedMessage | Identify
    | Address | Optional | StatusReply | ActorInitializationException | ActorKilledException
    | InvalidActorNameException | InvalidMessageException | TimeoutException | AskTimeoutException
    | ThrowableNotSerializableException | IllegalStateException

  // What the settings say of a row: nothing, the alias `none`, or the serializer for byte arrays, which
  // stands for one that the application chose.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:463-466
  type Setting = Reference | Removed | ToBytes

  // `OfRemoting` is the serializer that the row of remoting names. `Java` stands for
  // `DisabledJavaSerializer`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:863-866
  type Serializer = OfRemoting | Java | Bytes

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:299-303
  type Answer = NotAsked | NotSerializable | Found(Serializer) | Arrives(Class) | Refused | Rebuilt
    | Replaced(Name)

  // The name of the class that a replacement tells of.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:80-109
  type Name = ItsName | UnknownName

  // The serializer of a class, a failure in another message on its way to a peer, or the bytes of a failure
  // from a peer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:60-94
  type Question = Lookup | Enclosing | Receiving

  // `artery` is the setting for `ArteryMessage`, `failures` that for the rows of the failures but the
  // replacement, `others` that for every other row of remoting, `throwable` that for `java.lang.Throwable`,
  // and `serializable` that for `java.io.Serializable`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:462-466
  type Settings = {
    artery: Setting, failures: Setting, others: Setting, throwable: Setting, serializable: Setting,
  }

  // fraktor-added: the last question, the class it was about, and its answer.
  type State = { settings: Settings, question: Question, asked: Class, answer: Answer }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:36-80
  pure def isArteryMessage(c: Class): bool = c.in(Set(Flush, FlushAck, ArteryHeartbeatRsp))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:112
  pure def isFailure(c: Class): bool = c.in(FAILURES)

  // The exceptions with a constructor for a text alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:97
  pure def takesText(c: Class): bool =
    not(c.in(Set(ActorInitializationException, ThrowableNotSerializableException)))

  // `StatusReply` extends nothing, and `java.util.Optional` is no `java.io.Serializable`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/StatusReply.scala:39
  pure def isSerializable(c: Class): bool = not(c.in(Set(Optional, StatusReply)))

  // A class without a row is like one whose row is removed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:35-71
  pure def rowOf(settings: Settings, c: Class): Setting =
    if (isArteryMessage(c)) settings.artery
    else if (c == IllegalStateException) Removed
    else if (isFailure(c) and c != ThrowableNotSerializableException) settings.failures
    else settings.others

  // The binding that a row leaves, whose serializer is `reference` without a setting.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:463-466
  pure def bindingOf(setting: Setting, reference: Serializer): Answer = match setting {
    | Reference => Found(reference)
    | Removed => NotSerializable
    | ToBytes => Found(Bytes)
  }

  // The binding of `java.io.Serializable` comes last, because it is a supertype of `java.lang.Throwable` too.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:317-324
  pure def serializerFor(settings: Settings, c: Class): Answer = {
    val own = bindingOf(rowOf(settings, c), OfRemoting)
    if (own != NotSerializable) own
    else if (isFailure(c) and settings.throwable != Removed) bindingOf(settings.throwable, Java)
    else if (isSerializable(c)) bindingOf(settings.serializable, Java)
    else NotSerializable
  }

  // What crosses the wire for a failure in another message. The serializer for byte arrays takes no failure.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:66-91
  pure def enclosedAs(settings: Settings, c: Class): Answer = match serializerFor(settings, c) {
    | Found(serializer) =>
      if (serializer == OfRemoting) Arrives(c)
      else if (serializer == Java and serializerFor(settings, ThrowableNotSerializableException) == Found(OfRemoting))
        Arrives(ThrowableNotSerializableException)
      else Refused
    | _ => NotSerializable
  }

  // What the bytes of a failure that names its class are read as. A lookup that fails keeps the name.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:77-109
  pure def receivedAs(settings: Settings, c: Class): Answer = match serializerFor(settings, c) {
    | Found(serializer) =>
      if (serializer == Java) Replaced(UnknownName) else if (takesText(c)) Rebuilt else Replaced(ItsName)
    | _ => Replaced(ItsName)
  }

  // Only the default rows name the Java serializer, and that of `java.lang.Throwable` comes first.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:112
  pure def onlyJavaTakes(settings: Settings, failure: Class): bool = and {
    rowOf(settings, failure) == Removed,
    settings.throwable == Reference or (settings.throwable == Removed and settings.serializable == Reference),
  }

  // `none` for a failure, for `java.lang.Throwable` and for `java.io.Serializable`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:463-466
  pure def nothingTakes(settings: Settings, failure: Class): bool = and {
    rowOf(settings, failure) == Removed,
    settings.throwable == Removed,
    settings.serializable == Removed,
  }

  // The start of an actor system with settings for the five kinds of rows.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:462-476
  action init: bool = {
    nondet artery = Set(Reference, Removed, ToBytes).oneOf()
    nondet failures = Set(Reference, Removed, ToBytes).oneOf()
    nondet others = Set(Reference, Removed, ToBytes).oneOf()
    nondet throwable = Set(Reference, Removed, ToBytes).oneOf()
    nondet serializable = Set(Reference, Removed, ToBytes).oneOf()
    startWith({
      artery: artery, failures: failures, others: others, throwable: throwable, serializable: serializable,
    })
  }

  // fraktor-added: a start with the given settings.
  action startWith(settings: Settings): bool =
    state' = { settings: settings, question: Lookup, asked: Flush, answer: NotAsked }

  // fraktor-added: the next question and its answer.
  action answered(question: Question, class: Class, answer: Answer): bool =
    state' = { ...state, question: question, asked: class, answer: answer }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:317-324
  action lookupOf(class: Class): bool = answered(Lookup, class, serializerFor(state.settings, class))

  // A message with a failure, such as `Status.Failure`, is written and read again.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:60-94
  action encloseFailure(failure: Class): bool = answered(Enclosing, failure, enclosedAs(state.settings, failure))

  // The bytes of a failure arrive, with its class and a text.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:72-110
  action receiveFailure(failure: Class): bool = answered(Receiving, failure, receivedAs(state.settings, failure))

  // fraktor-added: a lookup of any class.
  action lookup: bool = {
    nondet class = CLASSES.oneOf()
    lookupOf(class)
  }

  // fraktor-added: any failure is enclosed.
  action enclose: bool = {
    nondet failure = FAILURES.oneOf()
    encloseFailure(failure)
  }

  // fraktor-added: any failure arrives.
  action receive: bool = {
    nondet failure = FAILURES.oneOf()
    receiveFailure(failure)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { lookup, enclose, receive }

  // fraktor-added: negative control, a control message whose row is removed has no serializer, whatever
  // `java.io.Serializable` is bound to.
  action mutantNoneEndsTheSearch: bool = {
    nondet class = CLASSES.filter(c => isArteryMessage(c)).oneOf()
    all {
      state.settings.artery == Removed,
      state.settings.serializable != Removed,
      answered(Lookup, class, NotSerializable),
    }
  }

  // fraktor-added: negative control, the same for the other classes that are serializable, without the failures.
  action mutantNoneEndsTheSearchOfOthers: bool = {
    nondet class = CLASSES.filter(c => isSerializable(c) and not(isArteryMessage(c)) and not(isFailure(c))).oneOf()
    all {
      state.settings.others == Removed,
      state.settings.serializable != Removed,
      answered(Lookup, class, NotSerializable),
    }
  }

  // fraktor-added: negative control, a class that is not serializable also has the serializer of
  // `java.io.Serializable`.
  action mutantEveryClassFallsBack: bool = {
    nondet class = CLASSES.filter(c => not(isSerializable(c))).oneOf()
    all {
      state.settings.others == Removed,
      state.settings.serializable != Removed,
      answered(Lookup, class, bindingOf(state.settings.serializable, Java)),
    }
  }

  // fraktor-added: negative control, the alias `none` has no effect.
  action mutantNoneKeepsTheRow: bool = {
    nondet class = CLASSES.oneOf()
    all {
      rowOf(state.settings, class) == Removed,
      answered(Lookup, class, Found(OfRemoting)),
    }
  }

  // fraktor-added: negative control, the binding of the supertype takes a class that has a row.
  action mutantSupertypeFirst: bool = {
    nondet class = CLASSES.filter(c => isSerializable(c)).oneOf()
    all {
      rowOf(state.settings, class) == Reference,
      state.settings.serializable == ToBytes,
      answered(Lookup, class, Found(Bytes)),
    }
  }

  // fraktor-added: negative control, the binding of `java.io.Serializable` takes a failure that the row of
  // `java.lang.Throwable` binds to the Java serializer.
  action mutantSerializableTakesFailures: bool = {
    nondet class = FAILURES.oneOf()
    all {
      rowOf(state.settings, class) == Removed,
      state.settings.throwable == Reference,
      state.settings.serializable == ToBytes,
      answered(Lookup, class, Found(Bytes)),
    }
  }

  // fraktor-added: negative control, remoting has no row for `java.lang.Throwable`, and a failure without a row
  // of its own has no serializer.
  action mutantThrowableHasNoRow: bool = {
    nondet class = FAILURES.oneOf()
    all {
      rowOf(state.settings, class) == Removed,
      state.settings.throwable == Reference,
      answered(Lookup, class, NotSerializable),
    }
  }

  // fraktor-added: negative control, the disabled Java serializer is asked to write an enclosed failure.
  action mutantJavaWritesFailures: bool = {
    nondet failure = FAILURES.oneOf()
    all {
      onlyJavaTakes(state.settings, failure),
      state.settings.others == Reference,
      answered(Enclosing, failure, Refused),
    }
  }

  // fraktor-added: negative control, an enclosed failure is replaced although the lookup fails.
  action mutantUnboundIsReplaced: bool = {
    nondet failure = FAILURES.oneOf()
    all {
      nothingTakes(state.settings, failure),
      answered(Enclosing, failure, Arrives(ThrowableNotSerializableException)),
    }
  }

  // fraktor-added: negative control, a failure that arrives is rebuilt although only the Java serializer takes it.
  action mutantJavaIsAnySerializer: bool = {
    nondet failure = FAILURES.filter(c => takesText(c)).oneOf()
    all {
      onlyJavaTakes(state.settings, failure),
      answered(Receiving, failure, Rebuilt),
    }
  }

  // fraktor-added: negative control, the replacement of a failure that no serializer takes hides its name.
  action mutantUnboundHasNoName: bool = {
    nondet failure = FAILURES.oneOf()
    all {
      nothingTakes(state.settings, failure),
      answered(Receiving, failure, Replaced(UnknownName)),
    }
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepNoneEndsTheSearch: bool = any { step, mutantNoneEndsTheSearch }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepNoneEndsTheSearchOfOthers: bool = any { step, mutantNoneEndsTheSearchOfOthers }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepEveryClassFallsBack: bool = any { step, mutantEveryClassFallsBack }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepNoneKeepsTheRow: bool = any { step, mutantNoneKeepsTheRow }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSupertypeFirst: bool = any { step, mutantSupertypeFirst }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSerializableTakesFailures: bool = any { step, mutantSerializableTakesFailures }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepThrowableHasNoRow: bool = any { step, mutantThrowableHasNoRow }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepJavaWritesFailures: bool = any { step, mutantJavaWritesFailures }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepUnboundIsReplaced: bool = any { step, mutantUnboundIsReplaced }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepJavaIsAnySerializer: bool = any { step, mutantJavaIsAnySerializer }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepUnboundHasNoName: bool = any { step, mutantUnboundHasNoName }

  // fraktor-added: the last question was a lookup.
  val isLookedUp: bool = state.question == Lookup and state.answer != NotAsked

  // Only its own row gives a class a serializer of remoting, and the binding of a supertype never takes
  // such a class.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:248-252
  val ownRowWins: bool = isLookedUp implies
    (state.answer == Found(OfRemoting) iff rowOf(state.settings, state.asked) == Reference)

  // `none` removes one row, and the class still has its supertypes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:317-324
  val noneLeavesTheSupertype: bool = and {
    isLookedUp,
    rowOf(state.settings, state.asked) == Removed,
    isSerializable(state.asked),
    state.settings.serializable != Removed,
  } implies state.answer.in(Set(Found(Java), Found(Bytes)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:254-258
  val unboundHasNoSerializer: bool = and {
    isLookedUp,
    rowOf(state.settings, state.asked) == Removed,
    isFailure(state.asked) implies state.settings.throwable == Removed,
    not(isSerializable(state.asked)) or state.settings.serializable == Removed,
  } implies state.answer == NotSerializable

  // Only the default rows of `java.io.Serializable` and of `java.lang.Throwable` name the Java serializer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:863-866
  val javaIsTheDefaultFallback: bool = state.answer == Found(Java) implies
    if (isFailure(state.asked)) onlyJavaTakes(state.settings, state.asked)
    else state.settings.serializable == Reference

  // The binding of `java.io.Serializable` never takes a failure that the row of `java.lang.Throwable` binds.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:99-112
  val throwableRowTakesFailures: bool = and {
    isLookedUp,
    isFailure(state.asked),
    rowOf(state.settings, state.asked) == Removed,
    state.settings.throwable != Removed,
  } implies state.answer == (if (state.settings.throwable == Reference) Found(Java) else Found(Bytes))

  // An enclosed failure that only the Java serializer takes still crosses the wire.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:69-83
  val javaIsReplaced: bool = and {
    state.question == Enclosing,
    onlyJavaTakes(state.settings, state.asked),
    state.settings.others == Reference,
  } implies state.answer == Arrives(ThrowableNotSerializableException)

  // Nothing is replaced for another reason.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:66-69
  val onlyJavaIsReplaced: bool = and {
    state.answer == Arrives(ThrowableNotSerializableException),
    state.asked != ThrowableNotSerializableException,
  } implies onlyJavaTakes(state.settings, state.asked)

  // The replacement of a failure that arrives hides the name of its class exactly when only the Java serializer
  // takes the class.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ThrowableSupport.scala:80-109
  val onlyJavaHidesTheName: bool = state.question == Receiving implies
    (state.answer == Replaced(UnknownName) iff onlyJavaTakes(state.settings, state.asked))

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    ownRowWins,
    noneLeavesTheSupertype,
    unboundHasNoSerializer,
    javaIsTheDefaultFallback,
    throwableRowTakesFailures,
    javaIsReplaced,
    onlyJavaIsReplaced,
    onlyJavaHidesTheName,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ArteryMessageSerializerSpec.scala:63-66
  run controlMessagesHaveTheRowOfTheirParentTest =
    startWith({ ...DEFAULTS, artery: Reference, others: Removed, serializable: ToBytes })
      .then(lookupOf(Flush)).expect(invariant and state.answer == Found(OfRemoting))
      .then(lookupOf(FlushAck)).expect(invariant and state.answer == Found(OfRemoting))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:463-466
  run noneOnArteryMessageLeavesSerializableTest =
    startWith({ ...DEFAULTS, artery: Removed, others: Reference, serializable: ToBytes })
      .then(lookupOf(Flush)).expect(invariant and state.answer == Found(Bytes))
      .then(lookupOf(ArteryHeartbeatRsp)).expect(invariant and state.answer == Found(Bytes))
      .then(lookupOf(Address)).expect(invariant and state.answer == Found(OfRemoting))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:863-866
  run noneOnArteryMessageLeavesTheJavaSerializerTest =
    startWith({ ...DEFAULTS, artery: Removed, others: Removed, serializable: Reference })
      .then(lookupOf(Flush)).expect(invariant and state.answer == Found(Java))
      .then(lookupOf(StatusReply)).expect(invariant and state.answer == NotSerializable)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:254-258
  run noneOnBothLeavesNoSerializerTest =
    startWith({ ...DEFAULTS, artery: Removed, others: Removed, serializable: Removed })
      .then(lookupOf(Flush)).expect(invariant and state.answer == NotSerializable)
      .then(lookupOf(Identify)).expect(invariant and state.answer == NotSerializable)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:99-112
  run failuresHaveTheRowOfThrowableTest =
    startWith({ ...DEFAULTS, failures: Removed, serializable: ToBytes })
      .then(lookupOf(TimeoutException)).expect(invariant and state.answer == Found(Java))
      .then(lookupOf(AskTimeoutException)).expect(invariant and state.answer == Found(Java))
      .then(lookupOf(IllegalStateException)).expect(invariant and state.answer == Found(Java))
      .then(lookupOf(ThrowableNotSerializableException)).expect(invariant and state.answer == Found(OfRemoting))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:463-466
  run noneOnThrowableLeavesSerializableTest =
    startWith({ ...DEFAULTS, throwable: Removed, serializable: ToBytes })
      .then(lookupOf(IllegalStateException)).expect(invariant and state.answer == Found(Bytes))
      .then(encloseFailure(IllegalStateException)).expect(invariant and state.answer == Refused)
      .then(receiveFailure(IllegalStateException)).expect(invariant and state.answer == Rebuilt)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/MiscMessageSerializerSpec.scala:289-299
  run aFailureWithoutARowIsReplacedTest =
    startWith({ ...DEFAULTS, serializable: Removed })
      .then(encloseFailure(IllegalStateException))
      .expect(invariant and state.answer == Arrives(ThrowableNotSerializableException))
      .then(encloseFailure(TimeoutException)).expect(invariant and state.answer == Arrives(TimeoutException))
      .then(receiveFailure(IllegalStateException)).expect(invariant and state.answer == Replaced(UnknownName))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:66
  run aFailureThatNothingTakesIsNoReplacementTest =
    startWith({ ...DEFAULTS, throwable: Removed, serializable: Removed })
      .then(encloseFailure(IllegalStateException)).expect(invariant and state.answer == NotSerializable)
      .then(receiveFailure(IllegalStateException)).expect(invariant and state.answer == Replaced(ItsName))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/WrappedPayloadSupport.scala:77-79
  run theReplacementNeedsASerializerTest =
    startWith({ ...DEFAULTS, others: Removed })
      .then(encloseFailure(IllegalStateException)).expect(invariant and state.answer == Refused)

  // fraktor-added: the negative control breaks the contract.
  run mutantNoneEndsTheSearchTest =
    startWith({ ...DEFAULTS, artery: Removed, others: Reference, serializable: ToBytes })
      .then(mutantNoneEndsTheSearch).expect(not(noneLeavesTheSupertype))

  // fraktor-added: the negative control breaks the contract.
  run mutantNoneEndsTheSearchOfOthersTest =
    startWith({ ...DEFAULTS, artery: Reference, others: Removed, serializable: Reference })
      .then(mutantNoneEndsTheSearchOfOthers).expect(not(noneLeavesTheSupertype))

  // fraktor-added: the negative control breaks the contract.
  run mutantEveryClassFallsBackTest =
    startWith({ ...DEFAULTS, artery: Reference, others: Removed, serializable: ToBytes })
      .then(mutantEveryClassFallsBack).expect(not(unboundHasNoSerializer))

  // fraktor-added: the negative control breaks the contract.
  run mutantNoneKeepsTheRowTest =
    startWith({ ...DEFAULTS, artery: Removed, others: Removed, serializable: ToBytes })
      .then(mutantNoneKeepsTheRow).expect(not(ownRowWins))

  // fraktor-added: the negative control breaks the contract.
  run mutantSupertypeFirstTest =
    startWith({ ...DEFAULTS, artery: Reference, others: Reference, serializable: ToBytes })
      .then(mutantSupertypeFirst).expect(not(ownRowWins))

  // fraktor-added: the negative control breaks the contract.
  run mutantSerializableTakesFailuresTest =
    startWith({ ...DEFAULTS, failures: Removed, serializable: ToBytes })
      .then(mutantSerializableTakesFailures).expect(not(throwableRowTakesFailures))

  // fraktor-added: the negative control breaks the contract.
  run mutantThrowableHasNoRowTest =
    startWith({ ...DEFAULTS, failures: Removed, serializable: ToBytes })
      .then(mutantThrowableHasNoRow).expect(not(throwableRowTakesFailures))

  // fraktor-added: the negative control breaks the contract.
  run mutantJavaWritesFailuresTest =
    startWith({ ...DEFAULTS, failures: Removed, serializable: ToBytes })
      .then(mutantJavaWritesFailures).expect(not(javaIsReplaced))

  // fraktor-added: the negative control breaks the contract.
  run mutantUnboundIsReplacedTest =
    startWith({ ...DEFAULTS, failures: Removed, throwable: Removed, serializable: Removed })
      .then(mutantUnboundIsReplaced).expect(not(onlyJavaIsReplaced))

  // fraktor-added: the negative control breaks the contract.
  run mutantJavaIsAnySerializerTest =
    startWith({ ...DEFAULTS, failures: Removed, serializable: ToBytes })
      .then(mutantJavaIsAnySerializer).expect(not(onlyJavaHidesTheName))

  // fraktor-added: the negative control breaks the contract.
  run mutantUnboundHasNoNameTest =
    startWith({ ...DEFAULTS, failures: Removed, throwable: Removed, serializable: Removed })
      .then(mutantUnboundHasNoName).expect(not(onlyJavaHidesTheName))
}
