// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// One `pr-readiness reconcile` run per action, on one open PR. Each read attempt is admitted on its
// own; only a read the client stopped waiting for is repeated, at most twice, after 1 s and 2 s. A
// timed-out write stays in flight until a reread shows it. Explicit transient HTTP refusals
// are covered by pr_readiness_reconcile. A run that cannot see a timed-out write corrects it
// and ends in a state the next run must repair.
module pr_readiness_retry {
  // Mirrors tools/xtask/pr-readiness-domain/src/retry.rs.
  pure val READ_TIMEOUT_MS = 12000
  pure val WRITE_TIMEOUT_MS = 3000
  pure val PREVIOUS_TIMEOUT_MS = 3000
  pure val ATTEMPTS = 3

  // The wait before the attempt after attempt `n` (1-based), or -1 when the failure is final.
  pure def retryDelay(write: bool, failure: str, n: int): int =
    if (if (write) failure != "retryableRefusal" else failure != "timedOut") -1
    else if (n == 1) 1000
    else if (n == 2) 2000
    else -1

  type Call = { attempts: int, waited: int, result: str, done: bool }

  // One attempt of a read. `outcome` is how GitHub behaves: "ok" within the old timeout, "slow"
  // beyond the old timeout but within the new one, "timedOut", "transient" or "fatal".
  pure def attempt(call: Call, outcome: str): Call =
    if (call.done) call
    else {
      val n = call.attempts + 1
      if (outcome.in(Set("ok", "slow"))) { attempts: n, waited: call.waited, result: "ok", done: true }
      else {
        val delay = retryDelay(false, outcome, n)
        if (delay < 0) { attempts: n, waited: call.waited, result: outcome, done: true }
        else { attempts: n, waited: call.waited + delay, result: outcome, done: false }
      }
    }

  // Mirrors tools/xtask/pr-readiness-domain/src/delivery.rs.
  pure def posted(state: str, acked: bool, correcting: bool): str =
    if (state == "Blocked") "Blocked"
    else if (acked) (if (state.in(Set("InFlight", "Overtakable"))) "Overtakable" else "Settled")
    else if (correcting) "Blocked"
    else "InFlight"
  pure def observed(state: str): str = if (state == "InFlight") "Settled" else state
  pure def mustRepair(state: str): bool = state.in(Set("InFlight", "Overtakable", "Blocked"))

  pure def read(script: List[str]): Call =
    script.foldl({ attempts: 0, waited: 0, result: "none", done: false }, (call, outcome) => attempt(call, outcome))

  // Invocations of the PR listing in the run.
  var listings: int
  // Backoff the run waited, from its summary.
  var waited: int
  // How the run ended: "ok", or the failure of the read it stopped at.
  var result: str
  // States of the status writes the run attempted, in order.
  var sent: List[str]
  // The run's final delivery state, from its summary.
  var delivery: str

  action init = all { listings' = 0, waited' = 0, result' = "none", sent' = [], delivery' = "Idle" }

  // The listing behaves as `script`, one entry per attempt. A failed listing stops the run before
  // any write. Every PR status already matches, so a successful run writes nothing.
  action listing(script: List[str]): bool = {
    val call = read(script)
    all { listings' = call.attempts, waited' = call.waited, result' = call.result, sent' = [], delivery' = "Idle" }
  }

  // Slower than the old 3 s timeout, within the new one.
  action slowRead = listing(["slow", "ok", "ok"])
  action recovered = listing(["timedOut", "ok", "ok"])
  action exhausted = listing(["timedOut", "timedOut", "timedOut"])
  action fatalRead = listing(["fatal", "ok", "ok"])
  action reportedTransient = listing(["transient", "ok", "ok"])

  // A success write times out after GitHub accepted it and is not repeated. Three listings: the
  // first read, the read before writing and the reread.
  pure val timedOutWrite = if (retryDelay(true, "timedOut", 1) < 0) ["success"] else ["success", "success"]

  // The reread shows the write, which settles it.
  action writeTimeout = all {
    listings' = 3, waited' = 0, result' = "ok", sent' = timedOutWrite,
    delivery' = observed(posted("Idle", false, false)),
  }

  // The reread does not show the write. The run corrects the success to pending instead of
  // repeating it. The lost write may still land after the correction, so the run must repair.
  action lostWrite = all {
    listings' = 3, waited' = 0, result' = "unconfirmed", sent' = timedOutWrite.append("pending"),
    delivery' = posted(posted("Idle", false, false), true, true),
  }

  action step = any { slowRead, recovered, exhausted, fatalRead, reportedTransient, writeTimeout, lostWrite }

  // Policy laws, over every outcome of every attempt.
  pure val OUTCOMES = Set("ok", "slow", "timedOut", "transient", "fatal")
  val writesRetryOnlyOnRefusal = OUTCOMES.union(Set("retryableRefusal")).forall(f =>
    1.to(ATTEMPTS).forall(n => (retryDelay(true, f, n) >= 0) == (f == "retryableRefusal" and n < ATTEMPTS)))
  val onlyTimeoutsRetry = OUTCOMES.forall(f => 1.to(ATTEMPTS).forall(n => retryDelay(false, f, n) >= 0 implies f == "timedOut"))
  val lastAttemptIsFinal = OUTCOMES.forall(f => retryDelay(false, f, ATTEMPTS) < 0)
  val backoffDoubles = retryDelay(false, "timedOut", 2) == 2 * retryDelay(false, "timedOut", 1)
  val slowFitsNewTimeout = READ_TIMEOUT_MS > PREVIOUS_TIMEOUT_MS and WRITE_TIMEOUT_MS == PREVIOUS_TIMEOUT_MS

  // Run outcomes.
  val boundedAttempts = result != "none" implies listings <= ATTEMPTS
  val boundedWait = waited <= 1000 + 2000
  val waitMatchesRetries = (result.in(Set("timedOut", "ok")) and sent == [] and listings >= 1) implies
    waited == (if (listings == 1) 0 else if (listings == 2) 1000 else 3000)
  val finalFailuresNotRetried = result.in(Set("fatal", "transient")) implies (listings == 1 and waited == 0)
  val exhaustionStopsWrites = result == "timedOut" implies (listings == ATTEMPTS and sent == [])
  val timedOutWriteNeverRepeated = sent.indices().forall(i => i == 0 or sent[i] != sent[i - 1])
  val successSettles = result == "ok" implies not(mustRepair(delivery))
  val lostWriteMustRepair = result == "unconfirmed" implies mustRepair(delivery)

  val safe = and {
    writesRetryOnlyOnRefusal,
    onlyTimeoutsRetry,
    lastAttemptIsFinal,
    backoffDoubles,
    slowFitsNewTimeout,
    boundedAttempts,
    boundedWait,
    waitMatchesRetries,
    finalFailuresNotRetried,
    exhaustionStopsWrites,
    timedOutWriteNeverRepeated,
    successSettles,
    lostWriteMustRepair,
  }

  run scheduleTest = init
    .then(slowRead)
    .then(all { assert(safe and listings == 1 and result == "ok"), recovered })
    .then(all { assert(safe and listings == 2 and waited == 1000 and result == "ok"), exhausted })
    .then(all { assert(safe and listings == 3 and waited == 3000 and result == "timedOut"), fatalRead })
    .then(all { assert(safe and listings == 1 and result == "fatal"), reportedTransient })
    .then(all { assert(safe and listings == 1 and result == "transient"), writeTimeout })
    .then(all { assert(safe and sent == ["success"] and delivery == "Settled"), lostWrite })
    .then(all { assert(safe and sent == ["success", "pending"] and delivery == "Overtakable"), init })
}
