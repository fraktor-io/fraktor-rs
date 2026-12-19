// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Stashing and unstashing a custom termination message registered via
// `context.watchWith` (#1837, GAP-DW-010).
//
// Correspondence with Apache Pekko v2.0.0:
//
// | Model action      | Pekko v2.0.0 source                                          | fraktor-actor                        |
// |-------------------|--------------------------------------------------------------|--------------------------------------|
// | watchWith         | dungeon/DeathWatch.scala:52-66 (watchWith)                   | ActorContext::watch_with             |
// | startStashing     | DeathWatchSpec.scala:98-101 (WatchWithVerifier)              | stashing mode on the watcher         |
// | startStashing1    | DeathWatchSpec.scala:310-311 (StartStashing(1))              | stashing mode with countdown = 1     |
// | sendUserMsg       | Stash.scala:181-189 (stash)                                  | ActorContext::stash                  |
// | stopTarget        | dungeon/DeathWatch.scala:82-116 (receivedTerminated,         | received_terminated rewriting        |
// |                   | watchedActorTerminated: currentMessage.copy(custom))         | current_message before receive       |
// | unstashAll        | Stash.scala:226-251 (unstashAll)                             | ActorContext::unstash_all            |
//
// In Pekko v2.0.0 (`DeathWatch.scala:82-94`), `receivedTerminated` removes the
// subject from `terminatedQueued` and replaces `currentMessage` with the
// registered custom message before calling `receiveMessage(customTermination)`.
// Because `stash()` saves `actorCell.currentMessage`, rewriting `currentMessage`
// ensures the custom message is stashed as a normal user message and delivered
// after `unstashAll()`. Without that rewrite (Akka #29101), `stash()` stashes
// the raw `Terminated` envelope, and `unstashAll()` re-registers
// `terminatedQueuedFor(actor, None)` via `enqueueFirst`, delivering raw
// `Terminated` instead of the registered custom message.
module watch_with_stash {
  type Msg = CustomMsg | UserMsg | TerminatedMsg
  type Action = Init | WatchWith | StartStashing | StartStashing1 | SendUserMsg | StopTarget | UnstashAll
  type WatchStashState = {
    watching: bool,
    targetAlive: bool,
    stashing: bool,
    stashedCount: int,
    delivered: List[Msg],
  }

  var s: WatchStashState
  var stashed: List[Msg]
  var stashedCustom: int
  var stashedUser: int
  var stashedTerminated: int
  var deliveredCustom: int
  var deliveredUser: int
  var deliveredTerminated: int
  var autoUnstash: bool
  var customExpected: bool
  var userSent: int
  var lastAction: Action

  action init: bool = all {
    s' = { watching: false, targetAlive: true, stashing: false, stashedCount: 0, delivered: [] },
    stashed' = [],
    stashedCustom' = 0,
    stashedUser' = 0,
    stashedTerminated' = 0,
    deliveredCustom' = 0,
    deliveredUser' = 0,
    deliveredTerminated' = 0,
    autoUnstash' = false,
    customExpected' = false,
    userSent' = 0,
    lastAction' = Init,
  }

  action watchWith: bool = all {
    s.targetAlive,
    not(s.watching),
    s' = { ...s, watching: true },
    stashed' = stashed,
    stashedCustom' = stashedCustom,
    stashedUser' = stashedUser,
    stashedTerminated' = stashedTerminated,
    deliveredCustom' = deliveredCustom,
    deliveredUser' = deliveredUser,
    deliveredTerminated' = deliveredTerminated,
    autoUnstash' = autoUnstash,
    customExpected' = customExpected,
    userSent' = userSent,
    lastAction' = WatchWith,
  }

  action startStashing: bool = all {
    not(s.stashing),
    s' = { ...s, stashing: true },
    stashed' = stashed,
    stashedCustom' = stashedCustom,
    stashedUser' = stashedUser,
    stashedTerminated' = stashedTerminated,
    deliveredCustom' = deliveredCustom,
    deliveredUser' = deliveredUser,
    deliveredTerminated' = deliveredTerminated,
    autoUnstash' = false,
    customExpected' = customExpected,
    userSent' = userSent,
    lastAction' = StartStashing,
  }

  action startStashing1: bool = all {
    not(s.stashing),
    s.stashedCount == 0,
    s' = { ...s, stashing: true },
    stashed' = stashed,
    stashedCustom' = stashedCustom,
    stashedUser' = stashedUser,
    stashedTerminated' = stashedTerminated,
    deliveredCustom' = deliveredCustom,
    deliveredUser' = deliveredUser,
    deliveredTerminated' = deliveredTerminated,
    autoUnstash' = true,
    customExpected' = customExpected,
    userSent' = userSent,
    lastAction' = StartStashing1,
  }

  action sendUserMsg: bool = all {
    userSent < 2,
    userSent' = userSent + 1,
    if (s.stashing) {
      val nextStashed = stashed.append(UserMsg)
      if (autoUnstash) all {
        s' = {
          ...s,
          stashing: false,
          stashedCount: 0,
          delivered: s.delivered.concat(nextStashed),
        },
        stashed' = [],
        stashedCustom' = 0,
        stashedUser' = 0,
        stashedTerminated' = 0,
        deliveredCustom' = deliveredCustom + stashedCustom,
        deliveredUser' = deliveredUser + stashedUser + 1,
        deliveredTerminated' = deliveredTerminated + stashedTerminated,
        autoUnstash' = false,
      } else all {
        s' = { ...s, stashedCount: s.stashedCount + 1 },
        stashed' = nextStashed,
        stashedCustom' = stashedCustom,
        stashedUser' = stashedUser + 1,
        stashedTerminated' = stashedTerminated,
        deliveredCustom' = deliveredCustom,
        deliveredUser' = deliveredUser,
        deliveredTerminated' = deliveredTerminated,
        autoUnstash' = autoUnstash,
      }
    } else all {
      s' = { ...s, delivered: s.delivered.append(UserMsg) },
      stashed' = stashed,
      stashedCustom' = stashedCustom,
      stashedUser' = stashedUser,
      stashedTerminated' = stashedTerminated,
      deliveredCustom' = deliveredCustom,
      deliveredUser' = deliveredUser + 1,
      deliveredTerminated' = deliveredTerminated,
      autoUnstash' = autoUnstash,
    },
    customExpected' = customExpected,
    lastAction' = SendUserMsg,
  }

  action stopTargetWith(rewriteCurrentMessage: bool): bool = all {
    s.targetAlive,
    if (not(s.watching)) all {
      s' = { ...s, targetAlive: false },
      stashed' = stashed,
      stashedCustom' = stashedCustom,
      stashedUser' = stashedUser,
      stashedTerminated' = stashedTerminated,
      deliveredCustom' = deliveredCustom,
      deliveredUser' = deliveredUser,
      deliveredTerminated' = deliveredTerminated,
      autoUnstash' = autoUnstash,
      customExpected' = customExpected,
    } else {
      val envelope = if (rewriteCurrentMessage) CustomMsg else TerminatedMsg
      val addedCustom = if (rewriteCurrentMessage) 1 else 0
      val addedTerminated = if (rewriteCurrentMessage) 0 else 1
      all {
        customExpected' = true,
        if (s.stashing) {
          val nextStashed = stashed.append(envelope)
          if (autoUnstash) all {
            s' = {
              ...s,
              watching: false,
              targetAlive: false,
              stashing: false,
              stashedCount: 0,
              delivered: s.delivered.concat(nextStashed),
            },
            stashed' = [],
            stashedCustom' = 0,
            stashedUser' = 0,
            stashedTerminated' = 0,
            deliveredCustom' = deliveredCustom + stashedCustom + addedCustom,
            deliveredUser' = deliveredUser + stashedUser,
            deliveredTerminated' = deliveredTerminated + stashedTerminated + addedTerminated,
            autoUnstash' = false,
          } else all {
            s' = {
              ...s,
              watching: false,
              targetAlive: false,
              stashedCount: s.stashedCount + 1,
            },
            stashed' = nextStashed,
            stashedCustom' = stashedCustom + addedCustom,
            stashedUser' = stashedUser,
            stashedTerminated' = stashedTerminated + addedTerminated,
            deliveredCustom' = deliveredCustom,
            deliveredUser' = deliveredUser,
            deliveredTerminated' = deliveredTerminated,
            autoUnstash' = autoUnstash,
          }
        } else all {
          s' = {
            ...s,
            watching: false,
            targetAlive: false,
            delivered: s.delivered.append(CustomMsg),
          },
          stashed' = stashed,
          stashedCustom' = stashedCustom,
          stashedUser' = stashedUser,
          stashedTerminated' = stashedTerminated,
          deliveredCustom' = deliveredCustom + 1,
          deliveredUser' = deliveredUser,
          deliveredTerminated' = deliveredTerminated,
          autoUnstash' = autoUnstash,
        },
      }
    },
    userSent' = userSent,
    lastAction' = StopTarget,
  }

  action stopTarget: bool = stopTargetWith(true)

  /// Negative control (Akka #29101): `receivedTerminated` does not rewrite
  /// `currentMessage` to the custom termination message before `receiveMessage`.
  action stopTargetBugKeepsTerminated: bool = stopTargetWith(false)

  action unstashAll: bool = all {
    s.stashing,
    s' = {
      ...s,
      stashing: false,
      stashedCount: 0,
      delivered: s.delivered.concat(stashed),
    },
    stashed' = [],
    stashedCustom' = 0,
    stashedUser' = 0,
    stashedTerminated' = 0,
    deliveredCustom' = deliveredCustom + stashedCustom,
    deliveredUser' = deliveredUser + stashedUser,
    deliveredTerminated' = deliveredTerminated + stashedTerminated,
    autoUnstash' = false,
    customExpected' = customExpected,
    userSent' = userSent,
    lastAction' = UnstashAll,
  }

  action step: bool = any {
    watchWith,
    startStashing,
    startStashing1,
    sendUserMsg,
    stopTarget,
    unstashAll,
  }

  val stashedCountMatches: bool = all {
    s.stashedCount == stashed.length(),
    s.stashedCount == stashedCustom + stashedUser + stashedTerminated,
  }

  val deliveredLengthMatches: bool =
    s.delivered.length() == deliveredCustom + deliveredUser + deliveredTerminated

  val notStashingMeansEmptyStash: bool = not(s.stashing) implies s.stashedCount == 0

  val noRawTerminatedInStash: bool = stashedTerminated == 0

  val noRawTerminatedDelivered: bool = deliveredTerminated == 0

  val customMsgConserved: bool =
    if (customExpected) all {
      stashedCustom + deliveredCustom == 1,
      not(s.stashing) implies deliveredCustom == 1,
    } else stashedCustom + deliveredCustom == 0

  val userMsgsConserved: bool = stashedUser + deliveredUser == userSent

  val deadTargetNotWatched: bool = not(s.targetAlive) implies not(s.watching)

  val invariant: bool = all {
    stashedCountMatches,
    deliveredLengthMatches,
    notStashingMeansEmptyStash,
    noRawTerminatedInStash,
    noRawTerminatedDelivered,
    customMsgConserved,
    userMsgsConserved,
    deadTargetNotWatched,
  }

  run watchWithCustomMessageTest = init
    .then(watchWith)
    .then(stopTarget)
    .expect(s.delivered == [CustomMsg] and not(s.watching) and not(s.targetAlive) and invariant)

  run stashWatchWithAutoUnstashTest = init
    .then(watchWith)
    .then(startStashing1)
    .then(stopTarget)
    .expect(s.delivered == [CustomMsg] and not(s.stashing) and s.stashedCount == 0 and invariant)

  run stashWatchWithThenUnstashAllTest = init
    .then(watchWith)
    .then(startStashing)
    .then(stopTarget)
    .expect(s.stashedCount == 1 and s.delivered == [] and invariant)
    .then(unstashAll)
    .expect(s.delivered == [CustomMsg] and s.stashedCount == 0 and not(s.stashing) and invariant)

  run stashUserAndWatchWithPreservesOrderTest = init
    .then(watchWith)
    .then(startStashing)
    .then(sendUserMsg)
    .then(stopTarget)
    .expect(s.stashedCount == 2 and s.delivered == [] and invariant)
    .then(unstashAll)
    .expect(s.delivered == [UserMsg, CustomMsg] and s.stashedCount == 0 and invariant)

  run stopWithoutWatchDeliversNothingTest = init
    .then(startStashing)
    .then(stopTarget)
    .then(unstashAll)
    .expect(s.delivered == [] and not(s.targetAlive) and invariant)

  // Negative control (Akka #29101): failing to replace `currentMessage` before
  // `receiveMessage` stashes `Terminated`, and `unstashAll()` re-registers it
  // with `None` so raw `Terminated` is delivered instead of `CustomMsg`.
  run bugStashesRawTerminatedOnAutoUnstashTest = init
    .then(watchWith)
    .then(startStashing1)
    .then(stopTargetBugKeepsTerminated)
    .expect(s.delivered == [TerminatedMsg] and not(noRawTerminatedDelivered) and not(customMsgConserved) and not(invariant))

  run bugStashesRawTerminatedUntilUnstashAllTest = init
    .then(watchWith)
    .then(startStashing)
    .then(stopTargetBugKeepsTerminated)
    .expect(not(noRawTerminatedInStash) and not(customMsgConserved))
    .then(unstashAll)
    .expect(s.delivered == [TerminatedMsg] and not(noRawTerminatedDelivered) and not(customMsgConserved) and not(invariant))
}
