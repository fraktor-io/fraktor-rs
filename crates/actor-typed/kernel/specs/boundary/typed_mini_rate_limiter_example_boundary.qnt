// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Fraktor extension. Pekko has no original for this fixed-delay example.
// Each tick is one interval on the real scheduler, after the actor has drained.
module typed_mini_rate_limiter_example {
  var started: bool
  var available: bool
  var waiting: List[int]
  var seen: List[List[int]]

  action init = all {
    started' = false,
    available' = true,
    waiting' = [],
    seen' = [],
  }

  pure def full(waitingCount: int): bool = waitingCount == 2

  action acquire(requestId: int): bool = {
    val queued = not(available) and not(full(waiting.length()))
    all {
      started' = true,
      available' = false,
      waiting' = if (queued) waiting.append(requestId) else waiting,
      seen' = if (available) seen.append([1, requestId])
              else if (queued) seen else seen.append([0, requestId]),
    }
  }

  pure def nextPermit(waiters: List[int]): List[int] =
    if (waiters.length() == 0) [] else [waiters[0]]

  action tick = {
    val permits = nextPermit(waiting)
    all {
      started' = started,
      available' = (available or (started and waiting.length() == 0)),
      waiting' = waiting.slice(permits.length(), waiting.length()),
      seen' = permits.foldl(seen, (output, requestId) => output.append([1, requestId])),
    }
  }

  action step = any { acquire(1), acquire(2), tick }
  val queueBounded = waiting.length() <= 2
  val noQueuedPermitWhenAvailable = not(available) or waiting.length() == 0
  val invariant = queueBounded and noQueuedPermitWhenAvailable

  run refillTest = init.then(tick).then(acquire(1)).then(acquire(2)).then(acquire(3))
    .then(acquire(4)).then(tick).then(tick).then(tick).then(acquire(5))
    .expect(seen == [[1, 1], [0, 4], [1, 2], [1, 3], [1, 5]])
}
