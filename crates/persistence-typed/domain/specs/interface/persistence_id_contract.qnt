// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Making a persistence id from its parts, and reading the parts back. Each transition gives the inputs of
// one call, and the state is what a user can read afterwards.
//
// A text is the list of its parts between the default separator `|`, which `Sign` therefore does not have.
// Every text is such a list in one way only. "" is [[]], "|" is [[], []], and "a|" is [[LetterA], []].
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:21-163, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicationId.scala:16-64, persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicaId.scala:19
// spec: persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/PersistenceIdSpec.scala:24-95
// Differences: none.
module persistence_id_contract {
  // fraktor-added: texts that are joined, one of them blank and one for each separator that a text can have.
  pure val INPUTS: Set[List[Part]] = Set([[]], [[LetterA]], [[Space]], [[Hash]], [[LetterA], [LetterB]])

  // `ReplicationId` looks only for the default separator, so blanks and other separators are plain letters to it.
  // fraktor-added: parts of a replication id, one of them empty and one with a default separator.
  pure val REPLICAS: Set[List[Part]] = Set([[]], [[LetterB]], [[LetterA], [LetterB]])

  // fraktor-added: identifiers with zero to three separators, and with empty parts at each place.
  pure val TEXTS: Set[List[Part]] = Set(
    [[]],
    [[Space, Space]],
    [[LetterA]],
    [[LetterA], [LetterB]],
    [[], []],
    [[LetterA], [LetterB], [LetterA]],
    [[LetterA], [LetterB], []],
    [[], [], [LetterA]],
    [[], [], []],
    [[LetterA], [LetterB], [LetterA], []],
    [[LetterA], [LetterB], [LetterA], [LetterB]]
  )

  // fraktor-added: the characters that the parts of the model have.
  type Sign = LetterA | LetterB | Hash | Space

  // fraktor-added: a text without the default separator.
  type Part = List[Sign]

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:60-65
  type Separator = DefaultSeparator | HashSeparator | EmptySeparator

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:61-69
  type Refusal = Accepted | EntityIdRefused | EntityTypeHintRefused | ReplicaIdRefused | BlankRefused

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:123-148
  type Reading = Unreadable | Readable({ entityTypeHint: Part, entityId: List[Part] })

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicationId.scala:18-26
  type Replication = NoReplication | Replicated({ typeName: Part, entityId: Part, replicaId: Part })

  // fraktor-added: what a user can read after a call. Without an identifier `id` is empty.
  type State = {
    id: List[Part],
    refusal: Refusal,
    reading: Reading,
    isReplicationId: bool,
    replication: Replication,
  }

  // fraktor-added: the calls with their inputs, for replay.
  type Action =
    | Init
    | JoinParts({ entityTypeHint: List[Part], entityId: List[Part], separator: Separator })
    | TakeUniqueId({ id: List[Part] })
    | JoinReplica({ typeName: List[Part], entityId: List[Part], replicaId: List[Part] })
    | ChangeReplica({ replicaId: List[Part] })

  // fraktor-added: what a user can read.
  var state: State

  // fraktor-added: names the step and its inputs for replay.
  var lastAction: Action

  // fraktor-added: no call has been made.
  pure val initial: State = {
    id: [],
    refusal: Accepted,
    reading: Unreadable,
    isReplicationId: false,
    replication: NoReplication,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:61-65
  pure def reserves(text: List[Part], separator: Separator): bool =
    match separator {
      | DefaultSeparator => text.length() > 1
      | HashSeparator => text.indices().exists(i => text[i].indices().exists(j => text[i][j] == Hash))
      | EmptySeparator => false
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:159-160
  pure def isBlank(text: List[Part]): bool =
    text.length() == 1 and text[0].indices().forall(i => text[0][i] == Space)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:71
  pure def join(left: List[Part], right: List[Part], separator: Separator): List[Part] = {
    pure val last = left.length() - 1
    pure def glue(middle: Part): List[Part] =
      left.slice(0, last).append(left[last].concat(middle).concat(right[0])).concat(right.slice(1, right.length()))
    match separator {
      | DefaultSeparator => left.concat(right)
      | HashSeparator => glue([Hash])
      | EmptySeparator => glue([])
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:60-72
  pure def refusalOf(hint: List[Part], entityId: List[Part], separator: Separator): Refusal =
    if (entityId.reserves(separator)) EntityIdRefused
    else if (hint.reserves(separator)) EntityTypeHintRefused
    else if (isBlank(join(hint, entityId, separator))) BlankRefused
    else Accepted

  // `split` drops all empty parts at the end.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicationId.scala:18-19
  pure def hasThreeParts(id: List[Part]): bool =
    id.length() > 2 and id[2] != [] and id.indices().forall(i => i > 2 implies id[i] == [])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicationId.scala:18-22
  pure def readReplication(id: List[Part]): Replication =
    if (hasThreeParts(id)) Replicated({ typeName: id[0], entityId: id[1], replicaId: id[2] }) else NoReplication

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:123-145
  pure def readParts(id: List[Part]): Reading =
    if (id.length() == 1) Readable({ entityTypeHint: [], entityId: id })
    else if (id.length() != 3) Readable({ entityTypeHint: id[0], entityId: id.slice(1, id.length()) })
    else if (hasThreeParts(id)) Readable({ entityTypeHint: id[0], entityId: [id[1]] })
    else Unreadable

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:119-121
  pure def identifierOf(id: List[Part]): State = {
    id: id,
    refusal: Accepted,
    reading: readParts(id),
    isReplicationId: id.length() == 3,
    replication: readReplication(id),
  }

  // A refused call makes no identifier.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:61-69
  pure def refusedFor(refusal: Refusal): State = { ...initial, refusal: refusal }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicationId.scala:42-55
  pure def replicaOf(typeName: List[Part], entityId: List[Part], replicaId: List[Part]): State =
    if (typeName.reserves(DefaultSeparator)) refusedFor(EntityTypeHintRefused)
    else if (entityId.reserves(DefaultSeparator)) refusedFor(EntityIdRefused)
    else if (replicaId.reserves(DefaultSeparator)) refusedFor(ReplicaIdRefused)
    else identifierOf([typeName[0], entityId[0], replicaId[0]])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicationId.scala:61-63
  pure def withReplica(replication: Replication, replicaId: List[Part]): State =
    match replication {
      | Replicated(parts) => replicaOf([parts.typeName], [parts.entityId], replicaId)
      | NoReplication => initial
    }

  // fraktor-added: no call has been made.
  action init: bool = all {
    state' = initial,
    lastAction' = Init,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:60-72
  action joinParts(hint: List[Part], entityId: List[Part], separator: Separator): bool = {
    val refusal = refusalOf(hint, entityId, separator)
    all {
      state' = if (refusal == Accepted) identifierOf(join(hint, entityId, separator)) else refusedFor(refusal),
      lastAction' = JoinParts({ entityTypeHint: hint, entityId: entityId, separator: separator }),
    }
  }

  // fraktor-added: nondeterministic wrapper for joinParts in step.
  action stepJoinParts: bool = {
    nondet hint = INPUTS.oneOf()
    nondet entityId = INPUTS.oneOf()
    nondet separator = Set(DefaultSeparator, HashSeparator, EmptySeparator).oneOf()
    joinParts(hint, entityId, separator)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:116-117
  action takeUniqueId(id: List[Part]): bool = all {
    state' = if (isBlank(id)) refusedFor(BlankRefused) else identifierOf(id),
    lastAction' = TakeUniqueId({ id: id }),
  }

  // fraktor-added: nondeterministic wrapper for takeUniqueId in step.
  action stepUniqueId: bool = {
    nondet id = TEXTS.oneOf()
    takeUniqueId(id)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicationId.scala:42-57
  action joinReplica(typeName: List[Part], entityId: List[Part], replicaId: List[Part]): bool = all {
    state' = replicaOf(typeName, entityId, replicaId),
    lastAction' = JoinReplica({ typeName: typeName, entityId: entityId, replicaId: replicaId }),
  }

  // fraktor-added: nondeterministic wrapper for joinReplica in step.
  action stepJoinReplica: bool = {
    nondet typeName = REPLICAS.oneOf()
    nondet entityId = REPLICAS.oneOf()
    nondet replicaId = REPLICAS.oneOf()
    joinReplica(typeName, entityId, replicaId)
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicationId.scala:61-63
  action changeReplica(replicaId: List[Part]): bool = all {
    state.replication != NoReplication,
    state' = withReplica(state.replication, replicaId),
    lastAction' = ChangeReplica({ replicaId: replicaId }),
  }

  // fraktor-added: nondeterministic wrapper for changeReplica in step.
  action stepChangeReplica: bool = {
    nondet replicaId = REPLICAS.oneOf()
    changeReplica(replicaId)
  }

  // The first three calls do not read `state`. From any state they reach what they reach from `initial`, so a walk
  // makes one identifier and then changes its replica, and two steps reach every state.
  // fraktor-added: next-state relation over all calls.
  action step: bool = any {
    all { lastAction == Init, stepJoinParts },
    all { lastAction == Init, stepUniqueId },
    all { lastAction == Init, stepJoinReplica },
    stepChangeReplica,
  }

  // fraktor-added: negative control that checks the entity type hint before the entity id.
  action mutantHintIsCheckedFirst(hint: List[Part], entityId: List[Part]): bool = all {
    state' = refusedFor(if (hint.reserves(DefaultSeparator)) EntityTypeHintRefused else EntityIdRefused),
    lastAction' = JoinParts({ entityTypeHint: hint, entityId: entityId, separator: DefaultSeparator }),
  }

  // fraktor-added: negative control that finds an empty separator in every text.
  action mutantEmptySeparatorIsReserved(hint: List[Part], entityId: List[Part]): bool = all {
    state' = refusedFor(EntityIdRefused),
    lastAction' = JoinParts({ entityTypeHint: hint, entityId: entityId, separator: EmptySeparator }),
  }

  // fraktor-added: negative control that refuses only the empty text.
  action mutantSpacesAreAccepted: bool = all {
    state' = identifierOf([[Space, Space]]),
    lastAction' = TakeUniqueId({ id: [[Space, Space]] }),
  }

  // fraktor-added: negative control that leaves the replica id in the entity id.
  action mutantReplicaStaysInEntityId(id: List[Part]): bool = all {
    state' = { ...identifierOf(id), reading: Readable({ entityTypeHint: id[0], entityId: id.slice(1, id.length()) }) },
    lastAction' = TakeUniqueId({ id: id }),
  }

  // fraktor-added: negative control that reads an identifier whose replica id is empty.
  action mutantEmptyReplicaIsRead(hint: Part, entityId: Part): bool = all {
    state' = { ...identifierOf([hint, entityId, []]), reading: Readable({ entityTypeHint: hint, entityId: [entityId] }) },
    lastAction' = TakeUniqueId({ id: [hint, entityId, []] }),
  }

  // fraktor-added: negative control that counts a separator at the end as the start of a part.
  action mutantLastSeparatorCounts(id: List[Part]): bool = all {
    state' = { ...identifierOf(id), replication: if (id.length() == 3) readReplication(id) else NoReplication },
    lastAction' = TakeUniqueId({ id: id }),
  }

  // fraktor-added: negative control that joins a replica id with a separator in it.
  action mutantReplicaIdIsNotChecked(typeName: Part, entityId: Part, replicaId: List[Part]): bool = all {
    state' = identifierOf([typeName, entityId].concat(replicaId)),
    lastAction' = JoinReplica({ typeName: [typeName], entityId: [entityId], replicaId: replicaId }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:61-69
  val reservedPartsAreRefused: bool =
    match lastAction {
      | JoinParts(parts) => and {
          parts.entityId.reserves(parts.separator) iff state.refusal == EntityIdRefused,
          (parts.entityTypeHint.reserves(parts.separator) and not(parts.entityId.reserves(parts.separator)))
            iff state.refusal == EntityTypeHintRefused,
        }
      | JoinReplica(parts) =>
          [parts.typeName, parts.entityId, parts.replicaId].indices().exists(i =>
            [parts.typeName, parts.entityId, parts.replicaId][i].length() > 1
          ) iff state.refusal != Accepted
      | ChangeReplica(parts) => parts.replicaId.length() > 1 iff state.refusal == ReplicaIdRefused
      | TakeUniqueId(_) => state.refusal == Accepted or state.refusal == BlankRefused
      | Init => state.refusal == Accepted
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:159-160
  val blankIsRefused: bool = state.id != [] implies not(isBlank(state.id))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:123-145
  val partsComeFromTheText: bool =
    match state.reading {
      | Unreadable => state.id == [] or (state.id.length() == 3 and state.id[2] == [])
      | Readable(parts) => and {
          state.id != [],
          state.id.length() == 1 implies parts.entityTypeHint == [],
          state.id.length() > 1 implies parts.entityTypeHint == state.id[0],
          parts.entityId.length() == (if (state.id.length() == 1 or state.id.length() == 3) 1 else state.id.length() - 1),
          state.id.length() == 3 implies state.id[2] != [],
        }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/ReplicationId.scala:18-26
  val replicationHasThreeParts: bool =
    match state.replication {
      | NoReplication => state.id.length() > 2 implies (state.id[2] == [] or (state.id.length() > 3 and state.id[3] != []))
      | Replicated(parts) => and {
          state.id.slice(0, 3) == [parts.typeName, parts.entityId, parts.replicaId],
          parts.replicaId != [],
        }
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/PersistenceIdSpec.scala:61-65
  val joinedPartsComeBack: bool =
    match lastAction {
      | JoinParts(parts) =>
          (parts.separator == DefaultSeparator and state.refusal == Accepted) implies
            state.reading == Readable({ entityTypeHint: parts.entityTypeHint[0], entityId: parts.entityId })
      | JoinReplica(_) => true
      | ChangeReplica(_) => true
      | TakeUniqueId(_) => true
      | Init => true
    }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/PersistenceIdSpec.scala:67-72
  val replicasShareTheirEntity: bool =
    match lastAction {
      | JoinReplica(parts) =>
          (state.refusal == Accepted and parts.replicaId[0] != []) implies
            state.reading == Readable({ entityTypeHint: parts.typeName[0], entityId: parts.entityId })
      | JoinParts(_) => true
      | ChangeReplica(_) => true
      | TakeUniqueId(_) => true
      | Init => true
    }

  // fraktor-added: conjunction of the invariants.
  val invariant: bool = and {
    reservedPartsAreRefused,
    blankIsRefused,
    partsComeFromTheText,
    replicationHasThreeParts,
    joinedPartsComeBack,
    replicasShareTheirEntity,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/PersistenceIdSpec.scala:25-35
  run joinedPartsTest =
    init
      .then(joinParts([[LetterA]], [[LetterB]], DefaultSeparator)).expect(invariant and state.id == [[LetterA], [LetterB]])
      .then(joinParts([[LetterA]], [[LetterB]], HashSeparator)).expect(invariant and state.id == [[LetterA, Hash, LetterB]])
      .then(joinParts([[LetterA]], [[LetterB]], EmptySeparator)).expect(invariant and state.id == [[LetterA, LetterB]])
      .then(joinParts([[]], [[]], DefaultSeparator)).expect(invariant and state.id == [[], []])
      .then(joinParts([[LetterA], [LetterB]], [[LetterB]], HashSeparator))
      .expect(invariant and state.id == [[LetterA], [LetterB, Hash, LetterB]])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/PersistenceIdSpec.scala:37-59
  run reservedPartsTest =
    init
      .then(joinParts([[LetterA], [LetterB]], [[LetterB]], DefaultSeparator)).expect(invariant and state.refusal == EntityTypeHintRefused)
      .then(joinParts([[LetterA]], [[LetterA], [LetterB]], DefaultSeparator)).expect(invariant and state.refusal == EntityIdRefused)
      .then(joinParts([[LetterA], [LetterB]], [[LetterA], [LetterB]], DefaultSeparator)).expect(invariant and state.refusal == EntityIdRefused)
      .then(joinParts([[LetterB, Hash]], [[LetterB]], HashSeparator)).expect(invariant and state.refusal == EntityTypeHintRefused)
      .then(joinParts([[Space]], [[]], EmptySeparator)).expect(invariant and state.refusal == BlankRefused)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/PersistenceIdSpec.scala:61-94
  run readPartsTest =
    init
      .then(takeUniqueId([[LetterA]])).expect(invariant and state.reading == Readable({ entityTypeHint: [], entityId: [[LetterA]] }))
      .then(takeUniqueId([[LetterA], [LetterB]])).expect(invariant and state.reading == Readable({ entityTypeHint: [LetterA], entityId: [[LetterB]] }))
      .then(takeUniqueId([[LetterA], [LetterB], [LetterA]])).expect(invariant and state.reading == Readable({ entityTypeHint: [LetterA], entityId: [[LetterB]] }))
      .then(takeUniqueId([[LetterA], [LetterB], []])).expect(invariant and state.isReplicationId and state.reading == Unreadable)
      .then(takeUniqueId([[LetterA], [LetterB], [LetterA], []])).expect(invariant and not(state.isReplicationId) and state.replication != NoReplication)
      .then(takeUniqueId([[LetterA], [LetterB], [LetterA], [LetterB]])).expect(invariant and state.replication == NoReplication)
      .then(takeUniqueId([[], [], []])).expect(invariant and state.replication == NoReplication)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/main/scala/org/apache/pekko/persistence/typed/PersistenceId.scala:159-160
  run blankIdsTest =
    init
      .then(takeUniqueId([[]])).expect(invariant and state.refusal == BlankRefused)
      .then(takeUniqueId([[Space, Space]])).expect(invariant and state.refusal == BlankRefused)
      .then(takeUniqueId([[], []])).expect(invariant and state.refusal == Accepted)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f persistence-typed/src/test/scala/org/apache/pekko/persistence/typed/PersistenceIdSpec.scala:67-72
  run replicasTest =
    init
      .then(joinReplica([[LetterA]], [[LetterB]], [[LetterA]])).expect(invariant and state.id == [[LetterA], [LetterB], [LetterA]])
      .then(changeReplica([[LetterB]])).expect(invariant and state.id == [[LetterA], [LetterB], [LetterB]])
      .then(changeReplica([[LetterA], [LetterB]])).expect(invariant and state.refusal == ReplicaIdRefused)
      .then(joinReplica([[LetterA], [LetterB]], [[LetterA], [LetterB]], [[LetterB]])).expect(invariant and state.refusal == EntityTypeHintRefused)
      .then(joinReplica([[LetterA]], [[LetterA], [LetterB]], [[LetterA], [LetterB]])).expect(invariant and state.refusal == EntityIdRefused)
      .then(joinReplica([[LetterA]], [[LetterB]], [[]])).expect(invariant and state.reading == Unreadable)

  // fraktor-added: negative control run violating reservedPartsAreRefused.
  run mutantHintIsCheckedFirstTest =
    init
      .then(mutantHintIsCheckedFirst([[LetterA], [LetterB]], [[LetterA], [LetterB]]))
      .expect(not(reservedPartsAreRefused))

  // fraktor-added: negative control run violating reservedPartsAreRefused.
  run mutantEmptySeparatorIsReservedTest =
    init
      .then(mutantEmptySeparatorIsReserved([[LetterA]], [[LetterB]]))
      .expect(not(reservedPartsAreRefused))

  // fraktor-added: negative control run violating blankIsRefused.
  run mutantSpacesAreAcceptedTest =
    init
      .then(mutantSpacesAreAccepted)
      .expect(not(blankIsRefused))

  // fraktor-added: negative control run violating partsComeFromTheText.
  run mutantReplicaStaysInEntityIdTest =
    init
      .then(mutantReplicaStaysInEntityId([[LetterA], [LetterB], [LetterA]]))
      .expect(not(partsComeFromTheText))

  // fraktor-added: negative control run violating partsComeFromTheText.
  run mutantEmptyReplicaIsReadTest =
    init
      .then(mutantEmptyReplicaIsRead([LetterA], [LetterB]))
      .expect(not(partsComeFromTheText))

  // fraktor-added: negative control run violating replicationHasThreeParts.
  run mutantLastSeparatorCountsTest =
    init
      .then(mutantLastSeparatorCounts([[LetterA], [LetterB], [LetterA], []]))
      .expect(not(replicationHasThreeParts))

  // fraktor-added: negative control run violating reservedPartsAreRefused.
  run mutantReplicaIdIsNotCheckedTest =
    init
      .then(mutantReplicaIdIsNotChecked([LetterA], [LetterB], [[LetterA], [LetterB]]))
      .expect(not(reservedPartsAreRefused))
}
