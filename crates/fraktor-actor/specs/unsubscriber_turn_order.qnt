// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl
//
// unsubscriber_turn_order: a Terminated that reaches the event stream's
// unsubscriber while a Register sent to it before the death is not handled
// yet (Issue #1429, Pekko v2.0.0 event/EventStream.scala:59-65 and
// event/EventStreamUnsubscriber.scala:39-65).
//
// Pekko's `subscribe` tells the unsubscriber actor a Register at once, and the
// actor takes it in its own turn: it publishes `watching`, then watches. A
// DeathWatchNotification is a system message the actor handles only between
// turns (dispatch/Mailbox.scala:262-294). A subscriber that subscribes again
// and then stops therefore sees the `watching` record of that Register before
// the records its Terminated produces: `unsubscribe ..., because it was
// terminated`, `unsubscribing ... from all channels` and `unwatching ...,
// since has no subscriptions`.
//
// fraktor posts the Register to the shard boundary (`registerAgain`), where it
// waits for a driver to take it (`take`); taking it opens a debug lane whose
// `watching` record the next driver publishes (`publish`). One subscriber is
// modelled; it is already watched and may stop at any time (`targetDies`).
// The Terminated waits while a notice posted before it is not taken or while a
// lane is open, and is handled when neither holds. The subscriber was
// watched either through a Register taken earlier or by the unsubscriber's own
// start, which watches the subscribers present at once, without a notice
// (`startWatch`); the order must not depend on which.
//
// Broken shape before #1429: the Terminated went to the unsubscriber's handler
// at once, so its records came out before the `watching` record of a Register
// sent before the death. A first version of the fix learned which notices the
// unsubscriber waits for only from the first notice it took, so a subscriber
// watched at the unsubscriber's start still overtook its later Register.
module unsubscriber_turn_order {
  var inFlight: bool
  var laneOpen: bool
  var heldDeath: bool
  var dead: bool
  var registered: bool
  var log: List[str]
  var lastAction: str
  var startWatch: bool

  pure val TERMINATION_RECORDS = ["unsubscribe", "unsubscribing", "unwatching"]

  action initWith(watchedAtStart: bool): bool = all {
    startWatch' = watchedAtStart,
    inFlight' = false,
    laneOpen' = false,
    heldDeath' = false,
    dead' = false,
    registered' = false,
    log' = [],
    lastAction' = "init",
  }

  action init = {
    nondet watchedAtStart = Set(true, false).oneOf()
    initWith(watchedAtStart)
  }

  // The subscriber subscribes again: the stream posts a Register.
  action registerAgain = all {
    not(registered),
    not(dead),
    inFlight' = true,
    laneOpen' = laneOpen,
    heldDeath' = heldDeath,
    dead' = dead,
    registered' = true,
    log' = log,
    lastAction' = "registerAgain",
    startWatch' = startWatch,
  }

  // A driver takes the Register: the unsubscriber holds its `watching` record.
  action take = all {
    inFlight,
    inFlight' = false,
    laneOpen' = true,
    heldDeath' = heldDeath,
    dead' = dead,
    registered' = registered,
    log' = log,
    lastAction' = "take",
    startWatch' = startWatch,
  }

  // The subscriber stops. Its Terminated waits for the earlier Register.
  action targetDies = all {
    not(dead),
    val busy = inFlight or laneOpen
    all {
      heldDeath' = busy,
      log' = if (busy) log else log.concat(TERMINATION_RECORDS),
    },
    dead' = true,
    inFlight' = inFlight,
    laneOpen' = laneOpen,
    registered' = registered,
    lastAction' = "targetDies",
    startWatch' = startWatch,
  }

  // The `watching` record is published, then a Terminated that waited for it
  // is handled.
  action publish = all {
    laneOpen,
    laneOpen' = false,
    heldDeath' = false,
    inFlight' = inFlight,
    dead' = dead,
    registered' = registered,
    log' = log.append("watching").concat(if (heldDeath) TERMINATION_RECORDS else []),
    lastAction' = "publish",
    startWatch' = startWatch,
  }

  // The broken shape: the Terminated is handled at once.
  action bugTargetDies = all {
    not(dead),
    dead' = true,
    heldDeath' = false,
    inFlight' = inFlight,
    laneOpen' = laneOpen,
    registered' = registered,
    log' = log.concat(TERMINATION_RECORDS),
    lastAction' = "bugTargetDies",
    startWatch' = startWatch,
  }

  action step = any { registerAgain, take, targetDies, publish }

  action stepBugImmediateTerminated = any { registerAgain, take, bugTargetDies, publish }

  pure def indexOf(l: List[str], s: str): int =
    l.indices().fold(-1, (found, i) => if (found < 0 and l[i] == s) i else found)

  // A `watching` record never comes after the termination records. A Register
  // is only sent while the subscriber is alive, so a `watching` behind
  // `unsubscribe` is the record of a Register sent before the death.
  val watchingBeforeTermination = {
    val w = indexOf(log, "watching")
    val u = indexOf(log, "unsubscribe")
    w < 0 or u < 0 or w < u
  }

  val invariant = watchingBeforeTermination

  // Reachability witnesses.
  val sawHeldWhileInFlight = heldDeath and inFlight
  val sawHeldWhileLaneOpen = heldDeath and laneOpen
  val sawPublishAfterDeath = lastAction == "publish" and dead

  // Positive scenario: the subscriber stops before its Register is taken.
  run terminatedWaitsForThePostedRegisterTest =
    initWith(false)
      .then(registerAgain)
      .then(targetDies)
      .expect(heldDeath and log == [] and invariant)
      .then(take)
      .expect(heldDeath and log == [] and invariant)
      .then(publish)
      .expect(log == ["watching", "unsubscribe", "unsubscribing", "unwatching"] and invariant)

  // Positive scenario: the subscriber stops while the Register's record waits.
  run terminatedWaitsForTheTurnTest =
    initWith(false)
      .then(registerAgain)
      .then(take)
      .then(targetDies)
      .expect(heldDeath and log == [] and invariant)
      .then(publish)
      .expect(log == ["watching", "unsubscribe", "unsubscribing", "unwatching"] and invariant)

  // Positive scenario: a subscriber the unsubscriber watched at its start waits
  // the same way for its Register sent before the death.
  run terminatedOfAStartWatchWaitsForThePostedRegisterTest =
    initWith(true)
      .then(registerAgain)
      .then(targetDies)
      .expect(heldDeath and log == [] and invariant)
      .then(take)
      .then(publish)
      .expect(log == ["watching", "unsubscribe", "unsubscribing", "unwatching"] and invariant)

  // Positive scenario: a death with nothing pending is handled at once.
  run terminatedOutsideATurnTest =
    initWith(false)
      .then(targetDies)
      .expect(not(heldDeath) and log == TERMINATION_RECORDS and invariant)

  // Negative control: handling the Terminated at once puts its records ahead
  // of the `watching` record of the Register sent before the death.
  run bugImmediateTerminatedOvertakesTheRegisterTest =
    initWith(false)
      .then(registerAgain)
      .then(bugTargetDies)
      .then(take)
      .then(publish)
      .expect(log == ["unsubscribe", "unsubscribing", "unwatching", "watching"] and not(invariant))
}
