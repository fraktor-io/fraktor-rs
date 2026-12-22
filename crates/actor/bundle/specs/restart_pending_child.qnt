// SPDX-License-Identifier: Apache-2.0
// spec-kind: impl

// A parent restarts while the termination of its one live child is held
// (#1413). Pekko's `faultRecreate` makes the parent wait for the children its
// `preRestart` stopped (`setChildrenTerminationReason(Recreation)`), and
// `handleChildTerminated` runs `finishRecreate` once the last one has gone.
// A `terminate` during the wait turns it into `Termination`, so
// `finishTerminate` runs instead of the restart. Probes wait in the suspended
// mailbox and reach the replacement, or dead letters once the parent stops.
module restart_pending_child {
  type World = {
    // "running", "pendingRestart" or "stopped".
    phase: str,
    stopAsked: bool,
    childAlive: bool,
    // Instances the parent's factory has built.
    instances: int,
    postRestarts: int,
    queued: int,
    toFailed: int,
    toReplacement: int,
    deadProbes: int,
    sent: int,
  }

  var w: World

  pure val MaxProbes = 2

  action init = w' = {
    phase: "running",
    stopAsked: false,
    childAlive: true,
    instances: 1,
    postRestarts: 0,
    queued: 0,
    toFailed: 0,
    toReplacement: 0,
    deadProbes: 0,
    sent: 0,
  }

  // The parent fails, and its preRestart stops the child, whose termination
  // is held: the restart waits.
  action failParent = all {
    w.phase == "running",
    w.postRestarts == 0,
    w' = { ...w, phase: "pendingRestart" },
  }

  // A probe sent after the failure.
  action sendProbe = all {
    w.sent < MaxProbes,
    w.phase != "running" or w.postRestarts > 0,
    w' = if (w.phase == "running") { ...w, sent: w.sent + 1, toReplacement: w.toReplacement + 1 }
      else if (w.phase == "stopped") { ...w, sent: w.sent + 1, deadProbes: w.deadProbes + 1 }
      else { ...w, sent: w.sent + 1, queued: w.queued + 1 },
  }

  // A stop reaches the parent while its restart waits for the child.
  action stopParent = all {
    w.phase == "pendingRestart",
    not(w.stopAsked),
    w' = { ...w, stopAsked: true },
  }

  // The child's termination is let go, and the system runs until idle.
  action releaseChild = all {
    w.phase == "pendingRestart",
    w' = if (w.stopAsked) {
      ...w,
      phase: "stopped", childAlive: false,
      queued: 0,
      deadProbes: w.deadProbes + w.queued,
    } else {
      ...w,
      phase: "running",
      childAlive: false,
      instances: w.instances + 1, postRestarts: w.postRestarts + 1,
      queued: 0,
      toReplacement: w.toReplacement + w.queued,
    },
  }

  action step = any {
    failParent,
    sendProbe,
    stopParent,
    releaseChild,
    all { w.sent == MaxProbes, w.phase != "pendingRestart", w' = w },
  }

  val replacementAfterChild = w.postRestarts > 0 implies not(w.childAlive)
  val replacementOnce = w.postRestarts <= 1 and w.instances == 1 + w.postRestarts
  val noReplacementAfterStop = w.stopAsked implies w.postRestarts == 0
  val nothingReachesTheFailedInstance = w.toFailed == 0
  val probesAccounted = w.toFailed + w.toReplacement + w.queued + w.deadProbes == w.sent
  val childHeldWhilePending = all {
    w.phase == "pendingRestart" implies w.childAlive,
    w.phase == "stopped" implies not(w.childAlive),
  }

  val invariant = all {
    replacementAfterChild,
    replacementOnce,
    noReplacementAfterStop,
    nothingReachesTheFailedInstance,
    probesAccounted,
    childHeldWhilePending,
  }

  run replacementStartsOnceAfterTheHeldChildTest = init
    .then(failParent)
    .then(sendProbe)
    .expect(invariant and w.queued == 1 and w.childAlive and w.postRestarts == 0)
    .then(releaseChild)
    .then(sendProbe)
    .expect(invariant and w.instances == 2 and w.postRestarts == 1 and w.toReplacement == 2)

  run stopWhileTheRestartIsPendingStartsNoReplacementTest = init
    .then(failParent)
    .then(sendProbe)
    .then(stopParent)
    .then(releaseChild)
    .then(sendProbe)
    .expect(invariant and w.phase == "stopped" and w.instances == 1 and w.postRestarts == 0 and w.deadProbes == 2)
}
