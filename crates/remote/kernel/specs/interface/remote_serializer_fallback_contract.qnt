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
//
// `ArteryMessage` is the row of the control messages, which have no rows of their own. Every other row
// has one setting here, because the rows do not depend on each other. Left out: the failures, for which
// remoting brings the row of `java.lang.Throwable` as well.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:317-347, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:462-476, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:510-523, remote/src/main/resources/reference.conf:30-97, actor/src/main/resources/reference.conf:863-866, remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:36-80
// spec: actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:214-228, actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:248-258, remote/src/test/scala/org/apache/pekko/remote/serialization/ArteryMessageSerializerSpec.scala:43-71
// Differences: none.
module remote_serializer_fallback_contract {
  // The messages that a walk asks for.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:31-97
  pure val CLASSES: Set[Class] = Set(
    Flush, FlushAck, ArteryHeartbeatRsp, SystemMessage, GeneratedMessage, Identify, Address, Optional,
    StatusReply,
  )

  // `Address` and `Identify` are case classes, which the Scala compiler makes serializable.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:31-97
  type Class = Flush | FlushAck | ArteryHeartbeatRsp | SystemMessage | GeneratedMessage | Identify
    | Address | Optional | StatusReply

  // What the settings say of a row: nothing, the alias `none`, or the serializer for byte arrays, which
  // stands for one that the application chose.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:463-466
  type Setting = Reference | Removed | ToBytes

  // `OfRemoting` is the serializer that the row of remoting names. `Java` stands for
  // `DisabledJavaSerializer`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:863-866
  type Serializer = OfRemoting | Java | Bytes

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:299-303
  type Answer = NotAsked | NotSerializable | Found(Serializer)

  // `artery` is the setting for `ArteryMessage`, `others` that for every other row of remoting, and
  // `serializable` that for `java.io.Serializable`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:462-466
  type Settings = { artery: Setting, others: Setting, serializable: Setting }

  // fraktor-added: `asked` and `answer` tell of the last lookup.
  type State = { settings: Settings, asked: Class, answer: Answer }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/Control.scala:36-80
  pure def isArteryMessage(c: Class): bool = c.in(Set(Flush, FlushAck, ArteryHeartbeatRsp))

  // `StatusReply` extends nothing, and `java.util.Optional` is no `java.io.Serializable`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/pattern/StatusReply.scala:39
  pure def isSerializable(c: Class): bool = not(c.in(Set(Optional, StatusReply)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:35
  pure def rowOf(settings: Settings, c: Class): Setting =
    if (isArteryMessage(c)) settings.artery else settings.others

  // The binding that a row leaves, whose serializer is `reference` without a setting.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:463-466
  pure def bindingOf(setting: Setting, reference: Serializer): Answer = match setting {
    | Reference => Found(reference)
    | Removed => NotSerializable
    | ToBytes => Found(Bytes)
  }

  // The binding of `java.io.Serializable` comes last, because it is the supertype.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:317-324
  pure def serializerFor(settings: Settings, c: Class): Answer = {
    val own = bindingOf(rowOf(settings, c), OfRemoting)
    if (own != NotSerializable) own
    else if (isSerializable(c)) bindingOf(settings.serializable, Java)
    else NotSerializable
  }

  // The start of an actor system with settings for the three kinds of rows.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:462-476
  action init: bool = {
    nondet artery = Set(Reference, Removed, ToBytes).oneOf()
    nondet others = Set(Reference, Removed, ToBytes).oneOf()
    nondet serializable = Set(Reference, Removed, ToBytes).oneOf()
    startWith({ artery: artery, others: others, serializable: serializable })
  }

  // fraktor-added: a start with the given settings.
  action startWith(settings: Settings): bool =
    state' = { settings: settings, asked: Flush, answer: NotAsked }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:317-324
  action lookupOf(class: Class): bool =
    state' = { ...state, asked: class, answer: serializerFor(state.settings, class) }

  // fraktor-added: a lookup of any class.
  action lookup: bool = {
    nondet class = CLASSES.oneOf()
    lookupOf(class)
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { lookup }

  // fraktor-added: negative control, a control message whose row is removed has no serializer, whatever
  // `java.io.Serializable` is bound to.
  action mutantNoneEndsTheSearch: bool = {
    nondet class = CLASSES.filter(c => isArteryMessage(c)).oneOf()
    all {
      state.settings.artery == Removed,
      state.settings.serializable != Removed,
      state' = { ...state, asked: class, answer: NotSerializable },
    }
  }

  // fraktor-added: negative control, the same for the other classes that are serializable.
  action mutantNoneEndsTheSearchOfOthers: bool = {
    nondet class = CLASSES.filter(c => isSerializable(c) and not(isArteryMessage(c))).oneOf()
    all {
      state.settings.others == Removed,
      state.settings.serializable != Removed,
      state' = { ...state, asked: class, answer: NotSerializable },
    }
  }

  // fraktor-added: negative control, a class that is not serializable also has the serializer of
  // `java.io.Serializable`.
  action mutantEveryClassFallsBack: bool = {
    nondet class = CLASSES.filter(c => not(isSerializable(c))).oneOf()
    all {
      state.settings.others == Removed,
      state.settings.serializable != Removed,
      state' = { ...state, asked: class, answer: bindingOf(state.settings.serializable, Java) },
    }
  }

  // fraktor-added: negative control, the alias `none` has no effect.
  action mutantNoneKeepsTheRow: bool = {
    nondet class = CLASSES.oneOf()
    all {
      rowOf(state.settings, class) == Removed,
      state' = { ...state, asked: class, answer: Found(OfRemoting) },
    }
  }

  // fraktor-added: negative control, the binding of the supertype takes a class that has a row.
  action mutantSupertypeFirst: bool = {
    nondet class = CLASSES.filter(c => isSerializable(c)).oneOf()
    all {
      rowOf(state.settings, class) == Reference,
      state.settings.serializable == ToBytes,
      state' = { ...state, asked: class, answer: Found(Bytes) },
    }
  }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepNoneEndsTheSearch: bool = any { lookup, mutantNoneEndsTheSearch }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepNoneEndsTheSearchOfOthers: bool = any { lookup, mutantNoneEndsTheSearchOfOthers }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepEveryClassFallsBack: bool = any { lookup, mutantEveryClassFallsBack }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepNoneKeepsTheRow: bool = any { lookup, mutantNoneKeepsTheRow }

  // fraktor-added: the walks that a negative control is in.
  action mutantStepSupertypeFirst: bool = any { lookup, mutantSupertypeFirst }

  // Only its own row gives a class a serializer of remoting, and the binding of a supertype never takes
  // such a class.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:248-252
  val ownRowWins: bool = state.answer != NotAsked implies
    (state.answer == Found(OfRemoting) iff rowOf(state.settings, state.asked) == Reference)

  // `none` removes one row, and the class still has its supertypes.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:317-324
  val noneLeavesTheSupertype: bool = and {
    state.answer != NotAsked,
    rowOf(state.settings, state.asked) == Removed,
    isSerializable(state.asked),
    state.settings.serializable != Removed,
  } implies state.answer.in(Set(Found(Java), Found(Bytes)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:254-258
  val unboundHasNoSerializer: bool = and {
    state.answer != NotAsked,
    rowOf(state.settings, state.asked) == Removed,
    not(isSerializable(state.asked)) or state.settings.serializable == Removed,
  } implies state.answer == NotSerializable

  // Only the default row of `java.io.Serializable` names the Java serializer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:863-866
  val javaIsTheDefaultFallback: bool = state.answer == Found(Java) implies
    state.settings.serializable == Reference

  // fraktor-added: every rule of the contract.
  val invariant: bool = and {
    ownRowWins,
    noneLeavesTheSupertype,
    unboundHasNoSerializer,
    javaIsTheDefaultFallback,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ArteryMessageSerializerSpec.scala:63-66
  run controlMessagesHaveTheRowOfTheirParentTest =
    startWith({ artery: Reference, others: Removed, serializable: ToBytes })
      .then(lookupOf(Flush)).expect(invariant and state.answer == Found(OfRemoting))
      .then(lookupOf(FlushAck)).expect(invariant and state.answer == Found(OfRemoting))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:463-466
  run noneOnArteryMessageLeavesSerializableTest =
    startWith({ artery: Removed, others: Reference, serializable: ToBytes })
      .then(lookupOf(Flush)).expect(invariant and state.answer == Found(Bytes))
      .then(lookupOf(ArteryHeartbeatRsp)).expect(invariant and state.answer == Found(Bytes))
      .then(lookupOf(Address)).expect(invariant and state.answer == Found(OfRemoting))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/resources/reference.conf:863-866
  run noneOnArteryMessageLeavesTheJavaSerializerTest =
    startWith({ artery: Removed, others: Removed, serializable: Reference })
      .then(lookupOf(Flush)).expect(invariant and state.answer == Found(Java))
      .then(lookupOf(StatusReply)).expect(invariant and state.answer == NotSerializable)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/serialization/SerializeSpec.scala:254-258
  run noneOnBothLeavesNoSerializerTest =
    startWith({ artery: Removed, others: Removed, serializable: Removed })
      .then(lookupOf(Flush)).expect(invariant and state.answer == NotSerializable)
      .then(lookupOf(Identify)).expect(invariant and state.answer == NotSerializable)

  // fraktor-added: the negative control breaks the contract.
  run mutantNoneEndsTheSearchTest =
    startWith({ artery: Removed, others: Reference, serializable: ToBytes })
      .then(mutantNoneEndsTheSearch).expect(not(noneLeavesTheSupertype))

  // fraktor-added: the negative control breaks the contract.
  run mutantNoneEndsTheSearchOfOthersTest =
    startWith({ artery: Reference, others: Removed, serializable: Reference })
      .then(mutantNoneEndsTheSearchOfOthers).expect(not(noneLeavesTheSupertype))

  // fraktor-added: the negative control breaks the contract.
  run mutantEveryClassFallsBackTest =
    startWith({ artery: Reference, others: Removed, serializable: ToBytes })
      .then(mutantEveryClassFallsBack).expect(not(unboundHasNoSerializer))

  // fraktor-added: the negative control breaks the contract.
  run mutantNoneKeepsTheRowTest =
    startWith({ artery: Removed, others: Removed, serializable: ToBytes })
      .then(mutantNoneKeepsTheRow).expect(not(ownRowWins))

  // fraktor-added: the negative control breaks the contract.
  run mutantSupertypeFirstTest =
    startWith({ artery: Reference, others: Reference, serializable: ToBytes })
      .then(mutantSupertypeFirst).expect(not(ownRowWins))
}
