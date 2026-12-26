// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which messages the Protobuf serializer writes and reads: the manifest of a received message comes
// off the wire, and only an allowed class gets to its parser.
//
// The configuration is that of the spec, with a class that is allowed by a binding alone, and one whose
// listed parent is two levels up. The bytes are left out: a parser reads them or fails.
//
// Left out: a parser of another type and a class whose initializer fails (ProtobufSerializerSpec.scala:180-195,
// 211-218), which a Rust type cannot have.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:82-217, actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:204-240
// spec: remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala:81-220
// Differences: none.
module remote_protobuf_serializer_contract {
  // fraktor-added: bound of the calls in one run of the model.
  pure val MAX_CALLS = 6

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala:29-79
  pure val CLASSES: Set[Class] = Set(
    MyMessage, GeneratedMessage, AnotherMessage, AnotherMessage2, AnotherInterface, ThrowingParseMessage,
    MaliciousMessage, Runnable, NestedMessage, LegacyMessage, LegacyBase, LegacyRoot, Text
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala:29-79
  type Class =
    | MyMessage
    | GeneratedMessage
    | AnotherMessage
    | AnotherMessage2
    | AnotherInterface
    | ThrowingParseMessage
    | MaliciousMessage
    | Runnable
    | NestedMessage
    | LegacyMessage
    | LegacyBase
    | LegacyRoot
    | Text

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:216-236
  type Manifest = NoManifest | UnknownName | Named(Class)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:132-177
  type Outcome =
    | Idle
    | Written(Class)
    | WriterMissing(Class)
    | WriterFailed(Class)
    | Parsed(Class)
    | ParserFailed(Class)
    | ParserMissing(Class)
    | Refused(Class)
    | ManifestMissing
    | ClassNotFound

  // fraktor-added: what the caller, the parsers and the log see. `warnings` counts the security warnings.
  type State = { outcome: Outcome, parsed: Set[Class], warnings: int, calls: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:115-128
  pure val initial: State = { outcome: Idle, parsed: Set(), warnings: 0, calls: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala:81-94
  pure def isListed(c: Class): bool =
    c.in(Set(GeneratedMessage, AnotherMessage, AnotherInterface, ThrowingParseMessage))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala:53-79
  pure def parents(c: Class): Set[Class] =
    match c {
      | MyMessage => Set(GeneratedMessage)
      | AnotherMessage2 => Set(AnotherInterface)
      | NestedMessage => Set(AnotherMessage2)
      | LegacyMessage => Set(LegacyBase)
      | LegacyBase => Set(LegacyRoot)
      | _ => Set()
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:306-370
  pure def ancestors(c: Class): Set[Class] = parents(c).union(parents(c).map(p => parents(p)).flatten())

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:201-208
  pure def isBound(c: Class): bool =
    Set(c).union(ancestors(c)).exists(a => a.in(Set(GeneratedMessage, LegacyRoot)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:210-216
  pure def hasListedName(c: Class): bool = isListed(c) or parents(c).exists(p => isListed(p))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:194-199
  pure def isAllowed(c: Class): bool = hasListedName(c) or isBound(c)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:41-73
  pure def isMessage(c: Class): bool =
    c.in(Set(MyMessage, AnotherMessage, AnotherMessage2, ThrowingParseMessage, MaliciousMessage, NestedMessage,
      LegacyMessage))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:153-166
  pure def written(s: State, c: Class): State = {
    val outcome =
      if (not(isMessage(c))) WriterMissing(c) else if (c == ThrowingParseMessage) WriterFailed(c) else Written(c)
    { ...s, outcome: outcome, calls: s.calls + 1 }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:132-146
  pure def parses(s: State, c: Class): State = {
    ...s,
    outcome: if (c == ThrowingParseMessage) ParserFailed(c) else Parsed(c),
    parsed: s.parsed.union(Set(c)),
    calls: s.calls + 1,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:168-177
  pure def refused(s: State, c: Class): State =
    { ...s, outcome: Refused(c), warnings: s.warnings + 1, calls: s.calls + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:132-177
  pure def readNamed(s: State, c: Class, allowed: bool): State =
    if (not(allowed)) refused(s, c)
    else if (isMessage(c)) parses(s, c)
    else { ...s, outcome: ParserMissing(c), calls: s.calls + 1 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/serialization/Serialization.scala:204-236
  pure def readWith(s: State, manifest: Manifest): State =
    match manifest {
      | NoManifest => { ...s, outcome: ManifestMissing, calls: s.calls + 1 }
      | UnknownName => { ...s, outcome: ClassNotFound, calls: s.calls + 1 }
      | Named(c) => readNamed(s, c, isAllowed(c))
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:115-128
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:153-166
  action write(c: Class): bool = all { state.calls < MAX_CALLS, state' = written(state, c) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:132-151
  action read(manifest: Manifest): bool = all { state.calls < MAX_CALLS, state' = readWith(state, manifest) }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet c = Set(MyMessage, AnotherMessage, ThrowingParseMessage, MaliciousMessage, NestedMessage, Text).oneOf()
    nondet manifest = CLASSES.map(k => Named(k)).union(Set(NoManifest, UnknownName)).oneOf()
    any { write(c), read(manifest) }
  }

  // fraktor-added: negative control, a serializer that parses every message class.
  action mutantReadWithoutAllowList(c: Class): bool = all {
    not(isAllowed(c)) and isMessage(c),
    state' = readNamed(state, c, true),
  }

  // fraktor-added: negative control, an allow list that looks further up than one level.
  action mutantReadListedAncestor(c: Class): bool = all {
    not(isAllowed(c)) and ancestors(c).exists(a => isListed(a)),
    state' = readNamed(state, c, true),
  }

  // fraktor-added: negative control, an allow list that takes the name of the class only.
  action mutantReadIgnoresParents(c: Class): bool = all {
    hasListedName(c) and not(isListed(c)) and not(isBound(c)),
    state' = readNamed(state, c, false),
  }

  // fraktor-added: negative control, an allow list that does not ask for the bindings.
  action mutantReadIgnoresBindings(c: Class): bool = all {
    isBound(c) and not(hasListedName(c)),
    state' = readNamed(state, c, false),
  }

  // fraktor-added: negative control, a refusal without a warning.
  action mutantReadRefusesSilently(c: Class): bool = all {
    not(isAllowed(c)),
    state' = { ...readNamed(state, c, false), warnings: state.warnings },
  }

  // fraktor-added: negative control, a serializer that writes only what it would read.
  action mutantWriteChecksAllowList(c: Class): bool = all {
    isMessage(c),
    not(isAllowed(c)),
    state' = refused(state, c),
  }

  // fraktor-added: the walks of `mutantReadWithoutAllowList`.
  action mutantStepReadWithoutAllowList: bool = {
    nondet c = CLASSES.filter(k => isMessage(k)).oneOf()
    any { write(c), mutantReadWithoutAllowList(c) }
  }

  // fraktor-added: the walks of `mutantReadListedAncestor`.
  action mutantStepReadListedAncestor: bool = {
    nondet c = CLASSES.filter(k => isMessage(k)).oneOf()
    any { write(c), mutantReadListedAncestor(c) }
  }

  // fraktor-added: the walks of `mutantReadIgnoresParents`.
  action mutantStepReadIgnoresParents: bool = {
    nondet c = CLASSES.filter(k => isMessage(k)).oneOf()
    any { write(c), mutantReadIgnoresParents(c) }
  }

  // fraktor-added: the walks of `mutantReadIgnoresBindings`.
  action mutantStepReadIgnoresBindings: bool = {
    nondet c = CLASSES.filter(k => isMessage(k)).oneOf()
    any { write(c), mutantReadIgnoresBindings(c) }
  }

  // fraktor-added: the walks of `mutantReadRefusesSilently`.
  action mutantStepReadRefusesSilently: bool = {
    nondet c = CLASSES.filter(k => isMessage(k)).oneOf()
    any { write(c), mutantReadRefusesSilently(c) }
  }

  // fraktor-added: the walks of `mutantWriteChecksAllowList`.
  action mutantStepWriteChecksAllowList: bool = {
    nondet c = CLASSES.filter(k => isMessage(k)).oneOf()
    any { write(c), mutantWriteChecksAllowList(c) }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:168-177
  val parsersReadOnlyAllowedClasses: bool = state.parsed.forall(c => isAllowed(c) and isMessage(c))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:194-216
  val onlyStrangersAreRefused: bool =
    match state.outcome {
      | Refused(c) => not(isAllowed(c)) and state.warnings > 0
      | _ => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:132-177
  val invariant: bool = and {
    parsersReadOnlyAllowedClasses,
    onlyStrangersAreRefused,
    0 <= state.warnings and state.warnings <= state.calls,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala:118-128
  run roundTripTest = init
    .then(write(MyMessage)).expect(state.outcome == Written(MyMessage) and invariant)
    .then(read(Named(MyMessage))).expect(state.outcome == Parsed(MyMessage) and invariant)
    .then(read(Named(MyMessage))).expect(state.outcome == Parsed(MyMessage) and state.warnings == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala:130-154
  run strangersAreRefusedTest = init
    .then(read(Named(MaliciousMessage))).expect(state.outcome == Refused(MaliciousMessage) and invariant)
    .then(read(Named(Runnable))).expect(state.outcome == Refused(Runnable) and state.warnings == 2 and invariant)
    .then(read(UnknownName)).expect(state.outcome == ClassNotFound and state.warnings == 2 and invariant)
    .then(read(NoManifest)).expect(state.outcome == ManifestMissing and state.parsed == Set() and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala:156-178
  run listedClassesAreReadTest = init
    .then(read(Named(AnotherMessage))).expect(state.outcome == Parsed(AnotherMessage) and invariant)
    .then(read(Named(AnotherMessage2))).expect(state.outcome == Parsed(AnotherMessage2) and invariant)
    .then(read(Named(AnotherInterface))).expect(state.outcome == ParserMissing(AnotherInterface) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:179-216
  run listIsOneLevelAndBindingsAreNotTest = init
    .then(read(Named(NestedMessage))).expect(state.outcome == Refused(NestedMessage) and invariant)
    .then(read(Named(LegacyMessage))).expect(state.outcome == Parsed(LegacyMessage) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/ProtobufSerializerSpec.scala:197-209
  run failuresOfTheTargetTest = init
    .then(read(Named(ThrowingParseMessage)))
    .expect(state.outcome == ParserFailed(ThrowingParseMessage) and invariant)
    .then(write(ThrowingParseMessage)).expect(state.outcome == WriterFailed(ThrowingParseMessage) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/ProtobufSerializer.scala:153-166
  run writingNeedsNoPermissionTest = init
    .then(write(MaliciousMessage)).expect(state.outcome == Written(MaliciousMessage) and invariant)
    .then(write(Text)).expect(state.outcome == WriterMissing(Text) and invariant)

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadWithoutAllowListTest = init.then(mutantReadWithoutAllowList(MaliciousMessage)).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadListedAncestorTest = init.then(mutantReadListedAncestor(NestedMessage)).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadIgnoresParentsTest = init.then(mutantReadIgnoresParents(AnotherMessage2)).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadIgnoresBindingsTest = init.then(mutantReadIgnoresBindings(LegacyMessage)).expect(not(invariant))

  // fraktor-added: the negative control breaks the invariant.
  run mutantReadRefusesSilentlyTest = init.then(mutantReadRefusesSilently(MaliciousMessage)).expect(not(invariant))
}
