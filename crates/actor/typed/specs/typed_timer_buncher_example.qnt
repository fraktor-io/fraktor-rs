// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko v2.0.0 InteractionPatternsSpec.scala:186–239 (#timer).
// One deadline per batch, two clock units after its first item.
// The replay drains the actor and scheduler at each action boundary.
module typed_timer_buncher_example {
  var maxSize: int
  var clock: int
  var due: int
  var pending: List[str]
  var seen: List[List[str]]
  var premature: bool

  action start(limit: int): bool = all {
    maxSize' = limit,
    clock' = 0,
    due' = 0,
    pending' = [],
    seen' = [],
    premature' = false,
  }

  action init = any { start(1), start(3) }

  pure def full(count: int, limit: int): bool = count > 0 and count + 1 == limit

  action add(entry: str): bool = {
    val grown = pending.append(entry)
    val flush = full(pending.length(), maxSize)
    all {
      maxSize' = maxSize,
      clock' = clock,
      due' = if (flush) 0 else if (pending.length() == 0) clock + 2 else due,
      pending' = if (flush) [] else grown,
      seen' = if (flush) seen.append(grown) else seen,
      premature' = (premature or (flush and pending.length() == 0)),
    }
  }

  action tick = {
    val expires = due == clock + 1
    all {
      maxSize' = maxSize,
      clock' = clock + 1,
      due' = if (expires) 0 else due,
      pending' = if (expires) [] else pending,
      seen' = if (expires) seen.append(pending) else seen,
      premature' = premature,
    }
  }

  action step = any { add("one"), add("two"), tick }
  val noInitialFlush = not(premature)
  val deadlineTracksPending = (due > clock) == (pending.length() > 0)
  val invariant = noInitialFlush and deadlineTracksPending

  run maxSizeOneTest = start(1).then(add("one")).then(tick).then(add("two"))
    .then(tick).then(add("three")).then(tick).then(tick)
    .expect(seen == [["one", "two"], ["three"]])
  run fullBatchTest = start(3).then(add("one")).then(add("two")).then(add("three"))
    .then(tick).then(tick).expect(seen == [["one", "two", "three"]])
}
