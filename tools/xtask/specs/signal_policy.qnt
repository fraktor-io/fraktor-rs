// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module signal_policy {
  // A shared group can hold one running and one pending signal for the same commit.
  pure def burst(cancel, isolated, arrivals) =
    arrivals.foldl({ running: false, pending: false, cancelled: false },
      (s, event) => {
        running: event != "drain",
        pending: event != "drain" and not(isolated) and s.running and not(cancel),
        cancelled: s.cancelled or (event != "drain" and not(isolated) and ((cancel and s.running) or s.pending))
      })
  pure val events = ["review", "comment", "comment", "drain"]
  pure val overlap = and {
    burst(true, false, ["review", "comment"]).cancelled,
    burst(false, false, ["review", "comment"]).pending,
    not(burst(false, false, ["review", "comment"]).cancelled),
    burst(false, false, events).cancelled,
    not(burst(false, true, events).cancelled)
  }
  var index: int
  var signal: str
  var cancel: bool
  var isolated: bool
  var accepted: bool

  action visit(i: int): bool = {
    val cancelling = i % 3 == 1
    val unique = i % 3 != 2
    val result = burst(cancelling, unique, events)
    all {
      index' = i, signal' = ["review", "agent", "renamed"][i / 3],
      cancel' = cancelling, isolated' = unique,
      accepted' = (not(cancelling) and not(result.cancelled))
    }
  }
  action init = visit(0)
  action step = visit((index + 1) % 9)
  val safe = overlap and (accepted == (isolated and not(cancel)))
  run overlapTest = init.then(all { assert(overlap), step })
  run mutationsTest = init.then(all { assert(accepted), step })
    .then(all { assert(not(accepted)), step }).then(all { assert(not(accepted)), step })
}
