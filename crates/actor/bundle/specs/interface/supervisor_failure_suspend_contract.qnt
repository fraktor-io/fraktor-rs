// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Pekko v2.0.0 SupervisorHierarchySpec.scala:834-861. One failure
// in slowResumer -> boss -> middle -> worker. FaultHandling.scala:215-234
// suspends boss and sends Suspend to middle before notifying slowResumer.
// Each Suspend propagates on its own mailbox turn (ActorCell.scala:535-537,
// FaultHandling.scala:124-128). The decision may start during propagation.
// The test releases the held decision after observing that the worker has
// suspended and withheld its reply. Resume then propagates the same way
// (FaultHandling.scala:136-151).
module supervisor_failure_suspend {
  type Decision = Idle | Notified | Pending | Released
  type State = {
    decision: Decision,
    bossSuspended: bool,
    middleSuspended: bool,
    workerSuspended: bool,
    pingQueued: bool,
    pong: bool,
  }

  var s: State

  action init = s' = {
    decision: Idle,
    bossSuspended: false,
    middleSuspended: false,
    workerSuspended: false,
    pingQueued: false,
    pong: false,
  }

  action failBoss = all {
    s.decision == Idle,
    s' = { ...s, decision: Notified, bossSuspended: true },
  }

  action beginDecision = all {
    s.decision == Notified,
    s' = { ...s, decision: Pending },
  }

  action suspendMiddle = all {
    s.bossSuspended and not(s.middleSuspended),
    s.decision != Released,
    s' = { ...s, middleSuspended: true },
  }

  action suspendWorker = all {
    s.middleSuspended and not(s.workerSuspended),
    s.decision != Released,
    s' = { ...s, workerSuspended: true },
  }

  action pingWhileSuspended = {
    val delivered = not(s.workerSuspended)
    all {
      s.decision == Pending and s.workerSuspended and not(s.pingQueued) and not(s.pong),
      s' = { ...s, pingQueued: not(delivered), pong: delivered },
    }
  }

  action releaseDecision = all {
    s.decision == Pending and s.pingQueued,
    s' = { ...s, decision: Released },
  }

  action resumeBoss = all {
    s.decision == Released and s.bossSuspended,
    s' = { ...s, bossSuspended: false },
  }

  action resumeMiddle = all {
    s.decision == Released and not(s.bossSuspended) and s.middleSuspended,
    s' = { ...s, middleSuspended: false },
  }

  action resumeWorker = all {
    s.decision == Released and not(s.middleSuspended) and s.workerSuspended,
    s' = { ...s, workerSuspended: false },
  }

  action deliverPong = all {
    s.pingQueued and not(s.workerSuspended),
    s' = { ...s, pingQueued: false, pong: true },
  }

  action step = any {
    failBoss, beginDecision, suspendMiddle, suspendWorker, pingWhileSuspended,
    releaseDecision, resumeBoss, resumeMiddle, resumeWorker, deliverPong, s' = s,
  }

  val noPongWhileSuspended = s.pong implies (s.decision == Released and not(s.workerSuspended))

  val suspensionFollowsParents =
    if (s.decision == Released)
      (s.bossSuspended implies s.middleSuspended) and (s.middleSuspended implies s.workerSuspended)
    else
      (s.workerSuspended implies s.middleSuspended) and (s.middleSuspended implies s.bossSuspended)

  val invariant = noPongWhileSuspended and suspensionFollowsParents

  run deciderStartsDuringSuspendTest =
    init
      .then(failBoss)
      .then(beginDecision)
      .then(suspendMiddle)
      .then(suspendWorker)
      .then(pingWhileSuspended)
      .expect(s.pingQueued and invariant)
      .then(releaseDecision)
      .then(resumeBoss)
      .then(resumeMiddle)
      .then(resumeWorker)
      .then(deliverPong)
      .expect(s.pong and not(s.pingQueued) and invariant)

  run descendantsSuspendBeforeDecisionTest =
    init
      .then(failBoss)
      .then(suspendMiddle)
      .then(suspendWorker)
      .then(beginDecision)
      .then(pingWhileSuspended)
      .expect(s.pingQueued and invariant)
}
