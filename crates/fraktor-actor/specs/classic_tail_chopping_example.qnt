// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko v2.0.0 TailChopping.scala:28-66 with two replicas.
// One tick is a 100 ms observation interval. The backup starts on tick 2,
// then the final deadline falls three ticks later. A queued reply or timer
// after stop cannot produce another outcome, even without explicit cleanup.
module classic_tail_chopping_example {
  var elapsed: int
  var stopped: bool
  var seen: List[str]

  action init = all { elapsed' = 0, stopped' = false, seen' = ["primary"] }

  action tick = {
    val backup = not(stopped) and elapsed == 1
    val timeout = not(stopped) and elapsed == 4
    all {
      elapsed' = elapsed + 1,
      stopped' = (stopped or timeout),
      seen' = if (backup) seen.append("backup") else if (timeout) seen.append("timeout") else seen,
    }
  }

  def sentBackup: bool = seen.foldl(false, (found, e) => found or e == "backup")

  action reply(source: str): bool = all {
    source == "primary" or sentBackup,
    val accept = not(stopped)
    all {
      elapsed' = elapsed,
      stopped' = true,
      seen' = if (accept) seen.append(if (source == "primary") "primary-reply" else "backup-reply") else seen,
    }
  }

  action step = any { tick, reply("primary"), reply("backup") }
  val oneOutcome = seen.length() == 1 + (if (sentBackup) 1 else 0) + (if (stopped) 1 else 0)
  val delayedBackup = not(sentBackup) or elapsed >= 2
  val finalDeadline = not(seen.foldl(false, (found, e) => found or e == "timeout")) or (sentBackup and elapsed >= 5)
  val invariant = oneOutcome and delayedBackup and finalDeadline

  run primaryTest = init.then(reply("primary")).then(tick).then(tick)
    .expect(seen == ["primary", "primary-reply"])
  run backupTest = init.then(tick).then(tick).then(reply("backup")).then(reply("primary"))
    .then(tick).then(tick).then(tick).expect(seen == ["primary", "backup", "backup-reply"])
  run primaryWinsRaceTest = init.then(tick).then(tick).then(tick).then(reply("primary")).then(reply("backup"))
    .expect(seen == ["primary", "backup", "primary-reply"])
  run timeoutTest = init.then(tick).then(tick).then(tick).then(tick).then(tick)
    .then(reply("primary")).then(reply("backup")).expect(seen == ["primary", "backup", "timeout"])
}
