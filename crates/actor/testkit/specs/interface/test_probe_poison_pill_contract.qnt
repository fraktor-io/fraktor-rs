// spec-kind: interface
// The stop of a test probe by PoisonPill (#1166), from Pekko v2.0.0 only:
// `ActorCell.autoReceiveMessage` stops the actor on `PoisonPill`
// (`ActorCell.scala:587-599`), and a test probe's ref is the plain
// `TestActor` of `TestKit.scala:117-150`, started by `systemActorOf`
// (`:188-198`). The pill never reaches `TestActor.receive`, so it never
// enters the probe's queue.
//
// A watcher probe may watch the target probe while the target runs. A plain
// message to a running target enters its queue; to a stopped one it goes to
// dead letters and the queue does not change. The first PoisonPill stops the
// target, and a watcher that watches it then holds one Terminated for it. A
// later pill reaches a stopped target and changes nothing.
//
// `sendPoisonPillBugQueuesPill` is the behavior before #1166: the pill is
// queued as a message and the target keeps running. It is not a `step`.
//
// The pill may come from a thread that is not driving the system while
// another thread drives it (#1191). In Pekko the pill still goes to the
// target's mailbox and stops it there, so the sender never fails and the
// target stops as with a pill sent from the driving thread.
// `sendPoisonPillFromAnotherThreadBugSenderFails` is the behavior before
// #1191: the sender enters the system, fails, and the target keeps running.
// It is not a `step` either.
module test_probe_poison_pill {
  var running: bool
  var watched: bool
  var queued: int
  var pillQueued: bool
  var terminated: int
  var pills: int
  var senderFailed: bool

  action init = all {
    running' = true,
    watched' = false,
    queued' = 0,
    pillQueued' = false,
    terminated' = 0,
    pills' = 0,
    senderFailed' = false,
  }

  action watchTarget = all {
    running,
    not(watched),
    watched' = true,
    running' = running, queued' = queued, pillQueued' = pillQueued, terminated' = terminated, pills' = pills,
    senderFailed' = senderFailed,
  }

  action sendMessage = all {
    queued < 3,
    queued' = if (running) queued + 1 else queued,
    running' = running, watched' = watched, pillQueued' = pillQueued, terminated' = terminated, pills' = pills,
    senderFailed' = senderFailed,
  }

  action stopByPill = all {
    pills < 2,
    pills' = pills + 1,
    running' = false,
    terminated' = if (running and watched) terminated + 1 else terminated,
    pillQueued' = pillQueued,
    watched' = watched, queued' = queued,
  }

  action sendPoisonPill = all { stopByPill, senderFailed' = senderFailed }

  action sendPoisonPillFromAnotherThread = all { stopByPill, senderFailed' = senderFailed }

  action sendPoisonPillBugQueuesPill = all {
    pills < 2,
    pills' = pills + 1,
    pillQueued' = (pillQueued or running),
    running' = running, watched' = watched, queued' = queued, terminated' = terminated,
    senderFailed' = senderFailed,
  }

  action sendPoisonPillFromAnotherThreadBugSenderFails = all {
    pills < 2,
    pills' = pills + 1,
    senderFailed' = true,
    running' = running, watched' = watched, queued' = queued, pillQueued' = pillQueued, terminated' = terminated,
  }

  action step = any { watchTarget, sendMessage, sendPoisonPill, sendPoisonPillFromAnotherThread }

  val pillNeverQueued = not(pillQueued)
  val stoppedByTheFirstPill = pills > 0 implies not(running)
  val watcherToldOnce = terminated == (if (watched and not(running)) 1 else 0)
  val senderNeverFails = not(senderFailed)
  val invariant = pillNeverQueued and stoppedByTheFirstPill and watcherToldOnce and senderNeverFails

  run poisonPillStopsTheWatchedProbeTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendPoisonPill)
      .then(sendMessage)
      .then(sendPoisonPill)
      .expect(not(running) and queued == 1 and terminated == 1 and not(pillQueued))

  run poisonPillStopsAnUnwatchedProbeTest =
    init
      .then(sendPoisonPill)
      .then(sendMessage)
      .expect(not(running) and queued == 0 and terminated == 0)

  run bugPillIsAMessageTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendPoisonPillBugQueuesPill)
      .expect(running and pillQueued and terminated == 0 and not(pillNeverQueued) and not(stoppedByTheFirstPill) and not(invariant))

  run poisonPillFromAnotherThreadStopsTheWatchedProbeTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendPoisonPillFromAnotherThread)
      .then(sendMessage)
      .expect(not(running) and queued == 1 and terminated == 1 and not(senderFailed))

  run bugSenderEntersTheSystemTest =
    init
      .then(watchTarget)
      .then(sendMessage)
      .then(sendPoisonPillFromAnotherThreadBugSenderFails)
      .expect(running and senderFailed and terminated == 0 and not(senderNeverFails) and not(stoppedByTheFirstPill) and not(invariant))
}
