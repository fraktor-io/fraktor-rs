// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// What an actor still sends when it stops, and the order in which others get it: what
// it tells its function reference in `postStop`, the notices to those who watch, and
// the reply that it has left for its end.
//
// Pekko v2.0.0, below actor/src/main/scala/org/apache/pekko/actor:
// - An actor runs its `postStop`, then it stops its function references, and after
//   that it tells those who watch it (`dungeon/FaultHandling.scala:247-276`). So its
//   function reference still takes what `postStop` tells it, and runs its function
//   within that call (`ActorRef.scala:868-873`).
// - A function reference ends with its actor, or before that when the actor removes it
//   (`dungeon/Children.scala:97-120`). From then on it hands every message to the dead
//   letters (`ActorRef.scala:958-964`).
// - actor-tests/src/test/scala/org/apache/pekko/actor/FunctionRefSpec.scala has the
//   cases for a message (:62-65), for a reference that is removed (:67-73), and for the
//   end of the actor (:89-93).
//
// Only Rust has `ActorContext::stop_and_reply_after_termination`. In Pekko an actor
// calls `context.stop(self)` and pipes a future to whoever has asked. The actor is the
// sender of that too (`Actor.scala:518`, `../pattern/PipeToSupport.scala:31`), but
// nothing says when it comes. Here the reply comes once everybody who watches the actor
// has been told.
module last_messages {
  // What happens at a step, for the replay (`mbt::actionTaken` as a sum type).
  type Input =
    // The actor runs. It has a function reference, and it tells that reference a
    // message in its `postStop`. Somebody outside watches both.
    | Start
    // Somebody outside tells the reference a message.
    | Tell
    // The actor removes its reference.
    | Remove
    // The actor stops in this way.
    | Stop({ way: str })

  type State = {
    // What happens, in this order. The reference runs its function ("function"). The
    // actor goes into its `postStop` ("postStop") and comes back ("returned"). The one
    // who watches hears the end of the reference ("referenceStopped") and of the actor
    // ("stopped"). The reply arrives ("reply").
    log: List[str],
    // The messages to the reference that reached the dead letters.
    lost: int,
    // Who has sent the reply: "" while there is none, "actor", or "receiver".
    replySender: str,
    // The rest is known to the model alone: how many messages the reference got, whether
    // the actor has removed it, and whether the actor has left a reply.
    told: int,
    removed: bool,
    asked: bool,
  }

  var now: State
  var input: Input

  // `ActorSystem.stop`, a `PoisonPill`, a `Kill`, the end of the system, and a message
  // on which the actor stops itself and leaves a reply.
  pure val WAYS = Set("stop", "poisonPill", "kill", "terminate", "reply")

  pure def logged(log: List[str], entry: str): bool = log.indices().exists(i => log[i] == entry)

  // The reference gets a message.
  pure def tell(s: State): State =
    if (logged(s.log, "referenceStopped")) { ...s, told: s.told + 1, lost: s.lost + 1 }
    else { ...s, told: s.told + 1, log: s.log.append("function") }

  pure def endReference(s: State): State =
    if (logged(s.log, "referenceStopped")) s else { ...s, log: s.log.append("referenceStopped") }

  pure def runPostStop(s: State): State = {
    val told = tell({ ...s, log: s.log.append("postStop") })
    { ...told, log: told.log.append("returned") }
  }

  pure def reply(s: State): State = { ...s, log: s.log.append("reply"), replySender: "actor", asked: true }

  pure def stop(s: State, way: str): State = {
    val ended = endReference(runPostStop(s))
    val told = { ...ended, log: ended.log.append("stopped") }
    if (way == "reply") reply(told) else told
  }

  action take(taken: Input, state: State): bool = all { input' = taken, now' = state }

  action init =
    take(Start, { log: [], lost: 0, replySender: "", told: 0, removed: false, asked: false })

  val hasStopped = logged(now.log, "stopped")

  // A system that has ended has nobody who hears of its dead letters.
  action tellFromOutside = all {
    now.log.length() < 9,
    now.lost < 3,
    input != Stop({ way: "terminate" }),
    take(Tell, tell(now)),
  }

  action remove = all {
    not(hasStopped),
    not(now.removed),
    take(Remove, { ...endReference(now), removed: true }),
  }

  action stopBy(way: str): bool = all { not(hasStopped), take(Stop({ way: way }), stop(now, way)) }

  action step = any {
    tellFromOutside,
    remove,
    { nondet way = WAYS.oneOf() stopBy(way) },
  }

  // Where `entry` comes last in `log`, or -1.
  pure def place(log: List[str], entry: str): int =
    log.indices().fold(-1, (found, i) => if (log[i] == entry and found < i) i else found)
  pure def comesBefore(log: List[str], one: str, other: str): bool =
    logged(log, one) and place(log, one) < place(log, other)

  // The function runs within `postStop`, unless the actor has removed its reference.
  val hearsPostStop = logged(now.log, "postStop") implies
    (now.log[place(now.log, "postStop") + 1] == "function") == not(now.removed)
  // What the reference gets runs its function, or it reaches the dead letters once the
  // reference has ended.
  val losesOnlyAfterItsEnd = and {
    now.log.indices().filter(i => now.log[i] == "function").size() + now.lost == now.told,
    logged(now.log, "referenceStopped") implies
      place(now.log, "function") < place(now.log, "referenceStopped"),
    now.lost > 0 implies logged(now.log, "referenceStopped"),
  }
  val tellsItsWatchersLast = hasStopped implies and {
    comesBefore(now.log, "returned", "stopped"),
    comesBefore(now.log, "referenceStopped", "stopped"),
  }
  val repliesAfterTheNotices = and {
    logged(now.log, "reply") == now.asked,
    now.asked implies comesBefore(now.log, "stopped", "reply"),
  }
  val repliesInItsOwnName = now.replySender == (if (now.asked) "actor" else "")
  val invariant = and {
    hearsPostStop,
    losesOnlyAfterItsEnd,
    tellsItsWatchersLast,
    repliesAfterTheNotices,
    repliesInItsOwnName,
  }

  run postStopReachesTheReferenceTest =
    init
      .then(tellFromOutside)
      .then(stopBy("stop"))
      .expect(now.log == ["function", "postStop", "function", "returned", "referenceStopped", "stopped"])
      .then(tellFromOutside)
      .expect(now.lost == 1)

  run aRemovedReferenceHearsNothingTest =
    init
      .then(remove)
      .then(stopBy("poisonPill"))
      .expect(now.log == ["referenceStopped", "postStop", "returned", "stopped"] and now.lost == 1)

  run aReplyFollowsTheEndTest =
    init
      .then(stopBy("reply"))
      .expect(now.log == ["postStop", "function", "returned", "referenceStopped", "stopped", "reply"])
      .expect(now.replySender == "actor")

  run theEndOfTheSystemIsNoOtherEndTest =
    init
      .then(stopBy("terminate"))
      .expect(now.log == ["postStop", "function", "returned", "referenceStopped", "stopped"])

  // --- Broken steps, for the negative controls. `step` takes none of them. ---

  action stopWrongly(way: str, wrong: State): bool = take(Stop({ way: way }), wrong)

  // The references end before `postStop` runs.
  run bugAReferenceEndsBeforePostStopTest =
    init
      .then(stopWrongly("stop", stop(endReference(now), "stop")))
      .expect(not(hearsPostStop) and not(invariant))

  // The end of the system does not run `postStop`
  // (`docs/design/issue-271-terminate-hooks.md`).
  run bugTheEndOfTheSystemSkipsPostStopTest =
    init
      .then(stopWrongly("terminate", { ...now, log: ["referenceStopped", "stopped"] }))
      .expect(not(tellsItsWatchersLast) and not(invariant))

  // The reply goes out before the notices.
  run bugTheReplyComesFirstTest =
    init
      .then(stopWrongly("reply", {
        ...stop(now, "reply"),
        log: ["postStop", "function", "returned", "referenceStopped", "reply", "stopped"],
      }))
      .expect(not(repliesAfterTheNotices) and not(invariant))

  // The reply names its receiver as its sender
  // (`ledger/mbt-targets/bug-1927.json`).
  run bugTheReplyNamesItsReceiverTest =
    init
      .then(remove)
      .then(stopWrongly("reply", { ...stop(now, "reply"), replySender: "receiver" }))
      .expect(not(repliesInItsOwnName) and not(invariant))

  // A reference that has ended runs its function.
  run bugAReferenceRunsAfterItsEndTest =
    init
      .then(remove)
      .then(take(Tell, { ...now, told: 1, log: now.log.append("function") }))
      .expect(not(losesOnlyAfterItsEnd) and not(invariant))
}
