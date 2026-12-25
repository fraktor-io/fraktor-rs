// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0: Serialization.scala:434-476,534-547, ActorSystem.scala:1203-1241,
// SerializeSpec.scala:298-318,598-614, and SerializationSetupSpec.scala:123-134.
// One arbitrary custom wire ID suffices for the identity comparison: the rule
// depends on the two instances at that ID. Null and bytes have fixed IDs.
// A live factory can check whether the extension is published. An attempt to
// obtain it during creation fails startup immediately instead of waiting
// for Pekko's creation timeout. An unwinding Rust factory returns no system.
module serialization_extension_creation {
  type Phase = Absent | Creating | Ready | Failed | Unwound
  type Failure = NoFailure | DuplicateId | Reentry | FactoryMissing | FactoryPanic
  type Reply = NoLookup | Found | RetainedReentry
  type Verdict = Insert | AlreadySame | Conflict
  type State = {
    phase: Phase,
    owner: int,
    firstClaim: int,
    failure: Failure,
    expectedFailure: Failure,
    reply: Reply
  }

  var state: State

  pure def idVerdict(current: int, candidate: int): Verdict =
    if (current == 0) Insert
    else if (current == candidate) AlreadySame
    else Conflict

  action init = state' = {
    phase: Absent, owner: 0, firstClaim: 0,
    failure: NoFailure, expectedFailure: NoFailure, reply: NoLookup
  }

  action startCreation = all {
    state.phase == Absent,
    state' = { ...state, phase: Creating }
  }

  action registerSerializer(candidate: int): bool = {
    val verdict = idVerdict(state.owner, candidate)
    val conflictsWithFirst = state.firstClaim != 0 and state.firstClaim != candidate
    all {
      state.phase == Creating,
      state' = { ...state,
        firstClaim: if (state.firstClaim == 0) candidate else state.firstClaim,
        owner: if (verdict == Insert) candidate else state.owner,
        phase: if (verdict == Conflict) Failed else Creating,
        failure: if (verdict == Conflict) DuplicateId else NoFailure,
        expectedFailure: if (conflictsWithFirst) DuplicateId else NoFailure
      }
    }
  }

  action factoryAccessesExtension = all {
    state.phase == Creating,
    state.firstClaim == 0,
    state' = { ...state, phase: Failed, failure: Reentry, expectedFailure: Reentry }
  }

  action finishCreation = all {
    state.phase == Creating,
    state' = { ...state, phase: Ready }
  }

  action failCreation = all {
    state.phase == Creating,
    state.firstClaim == 0,
    state' = { ...state, phase: Failed, failure: FactoryMissing, expectedFailure: FactoryMissing }
  }

  action factoryPanics = all {
    state.phase == Creating,
    state.firstClaim == 0,
    state' = { ...state, phase: Unwound, failure: FactoryPanic, expectedFailure: FactoryPanic }
  }

  action lookup = all {
    state.phase == Ready or state.failure == Reentry,
    state' = { ...state, reply: if (state.phase == Ready) Found else RetainedReentry }
  }

  action idle = state' = state

  action step = any {
    startCreation,
    nondet candidate = Set(1, 2).oneOf()
    registerSerializer(candidate),
    factoryAccessesExtension, finishCreation, failCreation, factoryPanics, lookup, idle
  }

  val firstOwnerKept = state.owner == state.firstClaim
  val creationFailureKept = state.failure == state.expectedFailure
  val failedCreationNeverPublished = (state.expectedFailure != NoFailure) implies state.phase.in(Set(Failed, Unwound))
  val lookupAgreesWithCreation =
    (state.reply == Found implies state.phase == Ready) and
    (state.reply == RetainedReentry implies state.failure == Reentry)
  val invariant = all { firstOwnerKept, creationFailureKept, failedCreationNeverPublished, lookupAgreesWithCreation }

  run twoAliasesSameInstanceTest = init.then(startCreation).then(registerSerializer(1)).then(registerSerializer(1))
    .then(finishCreation).then(lookup).expect(state.owner == 1 and state.reply == Found and invariant)

  run duplicateIdTest = init.then(startCreation).then(registerSerializer(1)).then(registerSerializer(2))
    .expect(state.phase == Failed and state.failure == DuplicateId and invariant)

  run reentrantFactoryTest = init.then(startCreation).then(factoryAccessesExtension).then(lookup)
    .expect(state.phase == Failed and state.reply == RetainedReentry and invariant)

  run missingFactoryTest = init.then(startCreation).then(failCreation)
    .expect(state.phase == Failed and state.failure == FactoryMissing and invariant)

  run panickedFactoryTest = init.then(startCreation).then(factoryPanics)
    .expect(state.phase == Unwound and invariant)
}
