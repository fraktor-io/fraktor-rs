// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// What `pekko.actor.debug.unhandled` and `pekko.actor.debug.router-misconfiguration` let a listener of
// the event stream see: a debug event for each message that an actor leaves unhandled, and a warning
// for each actor whose path the deployment gives a router that its `Props` do not name.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/event/Logging.scala:124-190, actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:666-743
// spec: actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala:137-148
// Differences: none.
//
// Left out: the text and the source of both events, and an unhandled message of a logger that has not
// started yet.
module actor_debug_settings_contract {
  // The initial routees of each pool.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  pure val ROUTEES: int = 2

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:666-743
  pure val NOTHING: Seen = { forwarded: 0, warned: 0 }

  // `unhandled` and `misconfiguration` are the two flags, and `logsWarnings` a `pekko.loglevel` that
  // lets a warning through.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:459-460
  type Settings = { unhandled: bool, misconfiguration: bool, logsWarnings: bool }

  // How many debug events for unhandled messages and how many warnings about a router the last step gave
  // the listener.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-173
  type Seen = { forwarded: int, warned: int }

  // `restarted` tells whether the default loggers have been started once more.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:124-190
  type State = { settings: Settings, restarted: bool, seen: Seen }

  // fraktor-added: the one state variable.
  var state: State

  // The debug events of one unhandled message. A second start finds the name of the forwarder taken and
  // leaves the first one alone.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-176
  pure def forwards(settings: Settings): int = if (settings.unhandled) 1 else 0

  // The warnings for `actors` actors. Only `Props` without a router are looked at.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:675-685
  pure def warnings(settings: Settings, inCode: bool, inConfig: bool, actors: int): int =
    if (settings.misconfiguration and settings.logsWarnings and inConfig and not(inCode)) actors else 0

  // fraktor-added: the start of a named run.
  action initWith(settings: Settings): bool = state' = { settings: settings, restarted: false, seen: NOTHING }

  // fraktor-added: what a step gives the listener.
  action sees(forwarded: int, warned: int): bool =
    state' = { ...state, seen: { forwarded: forwarded, warned: warned } }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorSystem.scala:459-460
  action init: bool = {
    nondet unhandled = Set(true, false).oneOf()
    nondet misconfiguration = Set(true, false).oneOf()
    nondet logsWarnings = Set(true, false).oneOf()
    initWith({ unhandled: unhandled, misconfiguration: misconfiguration, logsWarnings: logsWarnings })
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:124-190
  action startLoggersAgain: bool = state' = { ...state, restarted: true, seen: NOTHING }

  // An actor gets a message that it does not handle.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-173
  action leaveUnhandled: bool = sees(forwards(state.settings), 0)

  // An actor is created whose `Props` name a router if `inCode`, below a path whose deployment does if
  // `inConfig`.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:675-685
  action createActor(inCode: bool, inConfig: bool): bool = sees(0, warnings(state.settings, inCode, inConfig, 1))

  // A pool is created, and the deployment names a router for the paths of its routees.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/routing/RoutedActorCell.scala:114-130
  action createPool: bool = sees(0, warnings(state.settings, false, true, ROUTEES))

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet inCode = Set(true, false).oneOf()
    nondet inConfig = Set(true, false).oneOf()
    any { startLoggersAgain, leaveUnhandled, createActor(inCode, inConfig), createPool }
  }

  // fraktor-added: negative control, a forwarder that starts whatever the setting says.
  action mutantForwardsWithoutTheSetting: bool = all {
    not(state.settings.unhandled),
    sees(1, 0),
  }

  // fraktor-added: next-state relation with `mutantForwardsWithoutTheSetting`.
  action mutantForwardsWithoutTheSettingStep: bool = any { step, mutantForwardsWithoutTheSetting }

  // fraktor-added: negative control, a second start of the loggers that adds a second forwarder.
  action mutantForwardsTwice: bool = all {
    state.settings.unhandled,
    state.restarted,
    sees(2, 0),
  }

  // fraktor-added: next-state relation with `mutantForwardsTwice`.
  action mutantForwardsTwiceStep: bool = any { step, mutantForwardsTwice }

  // fraktor-added: negative control, a warning whatever the setting says.
  action mutantWarnsWithoutTheSetting: bool = all {
    not(state.settings.misconfiguration),
    state.settings.logsWarnings,
    sees(0, 1),
  }

  // fraktor-added: next-state relation with `mutantWarnsWithoutTheSetting`.
  action mutantWarnsWithoutTheSettingStep: bool = any { step, mutantWarnsWithoutTheSetting }

  // fraktor-added: negative control, a warning about a router that the `Props` name as well.
  action mutantWarnsOfARouterInCode: bool = all {
    state.settings.misconfiguration,
    state.settings.logsWarnings,
    sees(0, 1),
  }

  // fraktor-added: next-state relation with `mutantWarnsOfARouterInCode`.
  action mutantWarnsOfARouterInCodeStep: bool = any { step, mutantWarnsOfARouterInCode }

  // fraktor-added: negative control, a pool whose routees nobody looks at.
  action mutantPoolIsNotChecked: bool = all {
    state.settings.misconfiguration,
    state.settings.logsWarnings,
    sees(0, 0),
  }

  // fraktor-added: next-state relation with `mutantPoolIsNotChecked`.
  action mutantPoolIsNotCheckedStep: bool = any { step, mutantPoolIsNotChecked }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-165
  val forwardsOnlyWithTheSetting: bool = state.seen.forwarded > 0 implies state.settings.unhandled

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:173-176
  val forwardsAtMostOnce: bool = state.seen.forwarded <= 1

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:677-684
  val warnsOnlyWithTheSetting: bool =
    state.seen.warned > 0 implies (state.settings.misconfiguration and state.settings.logsWarnings)

  // fraktor-added: entry point for bounded verification.
  val invariant: bool = and { forwardsOnlyWithTheSetting, forwardsAtMostOnce, warnsOnlyWithTheSetting }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/event/EventStreamSpec.scala:137-148
  run anUnhandledMessageIsForwardedOnceTest =
    initWith({ unhandled: true, misconfiguration: false, logsWarnings: true })
      .then(leaveUnhandled).expect(state.seen == { forwarded: 1, warned: 0 } and invariant)
      .then(startLoggersAgain).then(leaveUnhandled).expect(state.seen == { forwarded: 1, warned: 0 } and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/event/Logging.scala:164-165
  run nothingIsForwardedByDefaultTest =
    initWith({ unhandled: false, misconfiguration: false, logsWarnings: true })
      .then(startLoggersAgain).then(leaveUnhandled).expect(state.seen == NOTHING and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:675-685
  run onlyARouterThatTheCodeLacksIsWarnedOfTest =
    initWith({ unhandled: false, misconfiguration: true, logsWarnings: true })
      .then(createActor(false, true)).expect(state.seen.warned == 1)
      .then(createActor(true, true)).expect(state.seen == NOTHING)
      .then(createActor(false, false)).expect(state.seen == NOTHING)
      .then(createActor(true, false)).expect(state.seen == NOTHING)
      .then(createPool).expect(state.seen.warned == ROUTEES and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/actor/ActorRefProvider.scala:677-684
  run noWarningWithoutTheSettingOrTheLevelTest =
    initWith({ unhandled: false, misconfiguration: false, logsWarnings: true })
      .then(createActor(false, true)).expect(state.seen == NOTHING and invariant)
      .then(createPool).expect(state.seen == NOTHING and invariant)
      .then(initWith({ unhandled: false, misconfiguration: true, logsWarnings: false }))
      .then(createActor(false, true)).expect(state.seen == NOTHING and invariant)
      .then(createPool).expect(state.seen == NOTHING and invariant)

  // fraktor-added: each negative control ends elsewhere than the rule that it breaks.
  run mutantsPartFromTheRulesTest =
    initWith({ unhandled: false, misconfiguration: false, logsWarnings: true })
      .then(mutantForwardsWithoutTheSetting).expect(not(forwardsOnlyWithTheSetting))
      .then(mutantWarnsWithoutTheSetting).expect(not(warnsOnlyWithTheSetting))
      .then(initWith({ unhandled: true, misconfiguration: true, logsWarnings: true }))
      .then(startLoggersAgain).then(mutantForwardsTwice).expect(not(forwardsAtMostOnce))
      .then(mutantWarnsOfARouterInCode).expect(state.seen.warned != warnings(state.settings, true, true, 1))
      .then(mutantPoolIsNotChecked).expect(state.seen.warned != warnings(state.settings, false, true, ROUTEES))
}
