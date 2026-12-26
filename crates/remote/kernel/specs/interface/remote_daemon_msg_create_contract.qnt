// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Which remote deployments `DaemonMsgCreateSerializer` accepts, and how many constructor arguments of the
// peer it reads for them. A refused deployment never reaches the serializers that the peer names.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:117-256, remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:292-315
// spec: remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:93-186
// Differences: none.
module remote_daemon_msg_create_contract {
  // fraktor-added: bound of the length of one repeated field.
  pure val MAX_LENGTH = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:192-215
  pure val NO_PROPS: Props =
    { actorClass: Unlisted, args: 0, manifests: 0, serializerIds: 0, hasManifest: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/classic/RemoteDeploymentAllowListSpec.scala:138-141
  type ActorClass = Listed | Unlisted | NotOnClasspath | ListedNotOnClasspath

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:192-215
  type Props = { actorClass: ActorClass, args: int, manifests: int, serializerIds: int, hasManifest: int }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:117-256
  type Outcome = Waiting | Created | ClassNotFound | NotAllowed | LengthsDiffer

  // fraktor-added: one record for the setting, the last message, and what its receiver sees.
  type State = { allowListEnabled: bool, received: Props, outcome: Outcome, argumentsRead: int }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:268-278
  pure val initial: State = { allowListEnabled: false, received: NO_PROPS, outcome: Waiting, argumentsRead: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:66-79
  pure def written(actorClass: ActorClass, count: int): Props =
    { actorClass: actorClass, args: count, manifests: count, serializerIds: count, hasManifest: count }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:211-215
  pure def writtenByAnOldNode(actorClass: ActorClass, count: int): Props =
    { actorClass: actorClass, args: count, manifests: count, serializerIds: 0, hasManifest: 0 }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:184
  pure def isOnClasspath(actorClass: ActorClass): bool = actorClass == Listed or actorClass == Unlisted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:312-314
  pure def isAllowed(listEnabled: bool, actorClass: ActorClass): bool =
    not(listEnabled) or actorClass == Listed or actorClass == ListedNotOnClasspath

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:194-215
  pure def lengthsAgree(p: Props): bool = and {
    p.manifests == p.args,
    p.serializerIds > 0 implies (p.serializerIds == p.args and p.hasManifest == p.args),
  }

  // fraktor-added: a refusal leaves every argument unread.
  pure def refused(s: State, p: Props, why: Outcome): State =
    { ...s, received: p, outcome: why, argumentsRead: 0 }

  // fraktor-added: the state after a deployment that is carried out with `count` arguments.
  pure def created(s: State, p: Props, count: int): State =
    { ...s, received: p, outcome: Created, argumentsRead: count }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:182-223
  pure def handled(s: State, p: Props): State =
    if (not(isOnClasspath(p.actorClass))) refused(s, p, ClassNotFound)
    else if (not(isAllowed(s.allowListEnabled, p.actorClass))) refused(s, p, NotAllowed)
    else if (not(lengthsAgree(p))) refused(s, p, LengthsDiffer)
    else created(s, p, p.args)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/resources/reference.conf:268-278
  action init: bool = state' = initial

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/RemoteDaemon.scala:297-303
  action configure: bool = {
    nondet listEnabled = Set(false, true).oneOf()
    state' = { ...initial, allowListEnabled: listEnabled }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:132-155
  action receive: bool = {
    nondet actorClass = Set(Listed, Unlisted, NotOnClasspath, ListedNotOnClasspath).oneOf()
    nondet count = 0.to(MAX_LENGTH).oneOf()
    state' = handled(state, written(actorClass, count))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:211-220
  action receiveFromAnOldNode: bool = {
    nondet actorClass = Set(Listed, Unlisted, NotOnClasspath, ListedNotOnClasspath).oneOf()
    nondet count = 0.to(MAX_LENGTH).oneOf()
    state' = handled(state, writtenByAnOldNode(actorClass, count))
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:93-130
  action receiveTampered: bool = {
    nondet actorClass = Set(Listed, Unlisted, NotOnClasspath, ListedNotOnClasspath).oneOf()
    nondet args = 0.to(MAX_LENGTH).oneOf()
    nondet manifests = 0.to(MAX_LENGTH).oneOf()
    nondet serializerIds = 0.to(MAX_LENGTH).oneOf()
    nondet hasManifest = 0.to(MAX_LENGTH).oneOf()
    state' = handled(state, {
      actorClass: actorClass, args: args, manifests: manifests, serializerIds: serializerIds, hasManifest: hasManifest,
    })
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = any { configure, receive, receiveFromAnOldNode, receiveTampered }

  // fraktor-added: negative control, a class that is not listed is created.
  action mutantIgnoresTheAllowList: bool = {
    nondet count = 0.to(MAX_LENGTH).oneOf()
    all {
      state.allowListEnabled,
      state' = created(state, written(Unlisted, count), count),
    }
  }

  // fraktor-added: negative control, the arguments are read before the class is checked.
  action mutantReadsTheArgumentsFirst: bool = {
    nondet count = 1.to(MAX_LENGTH).oneOf()
    all {
      state.allowListEnabled,
      state' = { ...refused(state, written(Unlisted, count), NotAllowed), argumentsRead: count },
    }
  }

  // fraktor-added: negative control, the lengths are checked before the class.
  action mutantChecksTheLengthsFirst: bool = all {
    state.allowListEnabled,
    state' = refused(state, { ...written(Unlisted, 1), serializerIds: 2 }, LengthsDiffer),
  }

  // fraktor-added: negative control, a class that nobody has falls back to one that is there.
  action mutantReplacesAnUnknownClass: bool = {
    nondet count = 0.to(MAX_LENGTH).oneOf()
    state' = created(state, written(ListedNotOnClasspath, count), count)
  }

  // fraktor-added: negative control, the serializer id without an argument is left out.
  action mutantTrimsTheSerializerIds: bool =
    state' = created(state, { ...written(Listed, 1), serializerIds: 2 }, 1)

  // fraktor-added: negative control, the manifest without an argument of an old node is left out.
  action mutantTrimsTheManifests: bool =
    state' = created(state, { ...writtenByAnOldNode(Listed, 1), manifests: 2 }, 1)

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepIgnoresTheAllowList: bool = any { step, mutantIgnoresTheAllowList }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepReadsTheArgumentsFirst: bool = any { step, mutantReadsTheArgumentsFirst }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepChecksTheLengthsFirst: bool = any { step, mutantChecksTheLengthsFirst }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepReplacesAnUnknownClass: bool = any { step, mutantReplacesAnUnknownClass }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepTrimsTheSerializerIds: bool = any { step, mutantTrimsTheSerializerIds }

  // fraktor-added: walks with the negative control of the same name.
  action mutantStepTrimsTheManifests: bool = any { step, mutantTrimsTheManifests }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:147-155
  val refusedReadsNothing: bool = state.outcome != Created implies state.argumentsRead == 0

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:139-145
  val createsOnlyAllowedClasses: bool = state.outcome == Created implies and {
    state.received.actorClass == Listed or state.received.actorClass == Unlisted,
    state.allowListEnabled implies state.received.actorClass == Listed,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:93-137
  val createsWithEveryArgument: bool = state.outcome == Created implies and {
    state.argumentsRead == state.received.args,
    state.received.manifests == state.received.args,
    Set(0, state.received.args).contains(state.received.serializerIds),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:174-186
  val disabledRefusesNoClass: bool = not(state.allowListEnabled) implies state.outcome != NotAllowed

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:186-191
  val classIsJudgedBeforeTheLengths: bool = state.outcome == LengthsDiffer implies
    (state.allowListEnabled implies state.received.actorClass == Listed)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:93-186
  val invariant: bool = and {
    refusedReadsNothing,
    createsOnlyAllowedClasses,
    createsWithEveryArgument,
    disabledRefusesNoClass,
    classIsJudgedBeforeTheLengths,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:132-137
  run listedClassIsCreatedTest = init
    .then(state' = { ...state, allowListEnabled: true })
    .then(state' = handled(state, written(Listed, 1)))
    .expect(state.outcome == Created and state.argumentsRead == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:139-155
  run unlistedClassIsRefusedUnreadTest = init
    .then(state' = { ...state, allowListEnabled: true })
    .then(state' = handled(state, written(Unlisted, 1)))
    .expect(state.outcome == NotAllowed and state.argumentsRead == 0 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:176-185
  run disabledListCreatesAnyClassTest = init
    .then(state' = handled(state, written(Unlisted, 1)))
    .expect(state.outcome == Created and state.argumentsRead == 1 and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:93-109
  run extraSerializerIdIsRefusedTest = init
    .then(state' = handled(state, { ...written(Listed, 1), serializerIds: 2 }))
    .expect(state.outcome == LengthsDiffer and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializerAllowListSpec.scala:111-130
  run extraManifestOfAnOldNodeIsRefusedTest = init
    .then(state' = handled(state, { ...writtenByAnOldNode(Listed, 1), manifests: 2 }))
    .expect(state.outcome == LengthsDiffer and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/classic/RemoteDeploymentAllowListSpec.scala:139
  run listedClassThatIsMissingIsNotFoundTest = init
    .then(state' = { ...state, allowListEnabled: true })
    .then(state' = handled(state, written(ListedNotOnClasspath, 0)))
    .expect(state.outcome == ClassNotFound and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/serialization/DaemonMsgCreateSerializer.scala:211-220
  run propsWithoutArgumentsAreCreatedTest = init
    .then(state' = handled(state, written(Listed, 0)))
    .expect(state.outcome == Created and state.argumentsRead == 0 and invariant)

  // fraktor-added: each negative control breaks the invariant.
  run mutantsBreakTheInvariantTest = init
    .then(mutantTrimsTheSerializerIds).expect(not(invariant))
    .then(mutantTrimsTheManifests).expect(not(invariant))
    .then(mutantReplacesAnUnknownClass).expect(not(invariant))
    .then(state' = { ...initial, allowListEnabled: true })
    .then(mutantIgnoresTheAllowList).expect(not(invariant))
    .then(mutantReadsTheArgumentsFirst).expect(not(invariant))
    .then(mutantChecksTheLengthsFirst).expect(not(invariant))
}
