// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko v2.0.0 docs/src/test/scala/docs/actor/ActorDocSpec.scala:234-256
// (#gracefulStop-actor) and 660-675 (#gracefulStop): the coordinator (Pekko's
// Manager) passes each job to its watched worker. On Shutdown it stops the
// worker with a PoisonPill, refuses later jobs, and stops itself once the
// worker's Terminated arrives, which completes gracefulStop with true.
// `job` is one job sent while nothing is pending and driven until nothing is;
// `deliverCoordinator` and `deliverWorker` are one delivered message each.
// Only the worker's Terminated reaches the coordinator: a Terminated the actor
// did not queue by its own watch is dropped (DeathWatch.scala:82-92), so the
// stop decision for another target is checked as a pure rule (`stopDecision`).
module classic_graceful_stop_example {
  var phase: str
  var coordinatorQueue: List[str]
  var workerQueue: List[str]
  var workerAlive: bool
  var shutdownSent: bool
  var deliveries: int
  var runningJobs: int
  var crunched: int
  var lateJobs: int
  var seen: List[str]

  pure def forwards(p: str): bool = p == "running"
  pure def refuses(p: str): bool = p == "shuttingDown"
  pure def stopsOn(p: str, target: str): bool = p == "shuttingDown" and target == "worker"
  pure def afterShutdown(p: str): str = if (p == "running") "shuttingDown" else p

  action init = all {
    phase' = "running",
    coordinatorQueue' = [],
    workerQueue' = [],
    workerAlive' = true,
    shutdownSent' = false,
    deliveries' = 0,
    runningJobs' = 0,
    crunched' = 0,
    lateJobs' = 0,
    seen' = [],
  }

  action job = all {
    phase == "running",
    coordinatorQueue == [],
    workerQueue == [],
    phase' = phase,
    coordinatorQueue' = coordinatorQueue,
    workerQueue' = workerQueue,
    workerAlive' = workerAlive,
    shutdownSent' = shutdownSent,
    deliveries' = deliveries + (if (forwards(phase)) 2 else 1),
    runningJobs' = runningJobs + 1,
    crunched' = crunched + (if (forwards(phase)) 1 else 0),
    lateJobs' = lateJobs,
    seen' = seen,
  }

  action shutdown = all {
    phase == "running",
    not(shutdownSent),
    phase' = phase,
    coordinatorQueue' = coordinatorQueue.append("shutdown"),
    workerQueue' = workerQueue,
    workerAlive' = workerAlive,
    shutdownSent' = true,
    deliveries' = deliveries,
    runningJobs' = runningJobs,
    crunched' = crunched,
    lateJobs' = lateJobs,
    seen' = seen,
  }

  action lateJob = all {
    shutdownSent,
    phase != "stopped",
    phase' = phase,
    coordinatorQueue' = coordinatorQueue.append("job"),
    workerQueue' = workerQueue,
    workerAlive' = workerAlive,
    shutdownSent' = shutdownSent,
    deliveries' = deliveries,
    runningJobs' = runningJobs,
    crunched' = crunched,
    lateJobs' = lateJobs,
    seen' = seen,
  }

  action handleCoordinator(message: str, rest: List[str]): bool = {
    val isJob = message == "job"
    val isShutdown = message == "shutdown"
    val stopping = message == "terminated" and stopsOn(phase, "worker")
    val nextPhase = if (isShutdown) afterShutdown(phase) else if (stopping) "stopped" else phase
    val refusal = if (isJob and refuses(phase)) ["refused"] else []
    val stopped = if (nextPhase == "stopped") ["coordinator-stopped", "graceful-stop-true"] else []
    all {
      phase' = nextPhase,
      coordinatorQueue' = if (nextPhase == "stopped") [] else rest,
      workerQueue' = if (isJob and forwards(phase)) workerQueue.append("crunch")
                     else if (isShutdown and phase == "running") workerQueue.append("poison")
                     else workerQueue,
      workerAlive' = workerAlive,
      shutdownSent' = shutdownSent,
      deliveries' = deliveries + 1,
      runningJobs' = runningJobs + (if (isJob and phase == "running") 1 else 0),
      crunched' = crunched,
      lateJobs' = lateJobs + (if (isJob and phase == "shuttingDown") 1 else 0),
      seen' = seen.concat(refusal).concat(stopped),
    }
  }

  action deliverCoordinator = all {
    phase != "stopped",
    coordinatorQueue.length() > 0,
    handleCoordinator(coordinatorQueue[0], coordinatorQueue.slice(1, coordinatorQueue.length())),
  }

  action handleWorker(message: str, rest: List[str]): bool = {
    val poison = message == "poison"
    all {
      phase' = phase,
      coordinatorQueue' = if (poison and phase != "stopped") coordinatorQueue.append("terminated")
                          else coordinatorQueue,
      workerQueue' = if (poison) [] else rest,
      workerAlive' = not(poison),
      shutdownSent' = shutdownSent,
      deliveries' = deliveries + 1,
      runningJobs' = runningJobs,
      crunched' = crunched + (if (message == "crunch") 1 else 0),
      lateJobs' = lateJobs,
      seen' = if (poison) seen.append("worker-stopped") else seen,
    }
  }

  action deliverWorker = all {
    workerAlive,
    workerQueue.length() > 0,
    handleWorker(workerQueue[0], workerQueue.slice(1, workerQueue.length())),
  }

  action step = any { job, shutdown, lateJob, deliverCoordinator, deliverWorker }

  def count(events: List[str], event: str): int = events.select(e => e == event).length()
  val forwardedAllJobs = crunched + count(workerQueue, "crunch") == runningJobs
  val refusedAllLateJobs = count(seen, "refused") == lateJobs
  val stopsAfterWorker = phase != "stopped" or not(workerAlive)
  val stopDecision = stopsOn("shuttingDown", "worker") and not(stopsOn("shuttingDown", "other"))
    and not(stopsOn("running", "worker")) and not(stopsOn("running", "other"))
  val invariant = forwardedAllJobs and refusedAllLateJobs and stopsAfterWorker and stopDecision

  run runningJobTest = init.then(job).then(job)
    .expect(deliveries == 4 and crunched == 2 and seen == [])
  run shutdownHandledTest = init.then(shutdown).then(deliverCoordinator)
    .expect(phase == "shuttingDown" and workerAlive and seen == [])
  run gracefulStopTest = init.then(job).then(shutdown).then(lateJob)
    .then(deliverCoordinator).then(deliverWorker).then(deliverCoordinator).then(deliverCoordinator)
    .expect(deliveries == 6
      and seen == ["worker-stopped", "refused", "coordinator-stopped", "graceful-stop-true"])
}
