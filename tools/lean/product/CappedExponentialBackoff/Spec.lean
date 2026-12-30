-- SPDX-License-Identifier: Apache-2.0
/-!
Independent mathematical specification of the deterministic base exponential
back-off delay in nanoseconds, grounded in Apache Pekko v2.0.0:

- `actor/src/main/scala/org/apache/pekko/pattern/RetrySupport.scala:404-415`
  (`calculateDelay`: `maxBackoff.min(minBackoff * math.pow(2, restartCount))`)
- `actor-typed/src/main/scala/org/apache/pekko/actor/typed/internal/Supervision.scala:189-200`
  (`RestartSupervisor.calculateDelay`)
-/

namespace CappedExponentialBackoff.Spec

/-- Exact mathematical base back-off delay: `min(maxNanos, minNanos * 2^restartCount)`. -/
def specBaseDelay (restartCount minNanos maxNanos : Nat) : Nat :=
  min maxNanos (minNanos * 2 ^ restartCount)

/-- Mutant representing the legacy typed `u64` nanosecond truncation bug. -/
def mutantU64Truncated (restartCount minNanos maxNanos : Nat) : Nat :=
  let cap := 2 ^ 64 - 1
  min (min maxNanos cap) ((min minNanos cap) * 2 ^ restartCount)

/-- Mutant returning `minNanos` instead of `maxNanos` when `minNanos >= maxNanos`. -/
def mutantInvertedReturnsMin (restartCount minNanos maxNanos : Nat) : Nat :=
  if maxNanos ≤ minNanos then minNanos else min maxNanos (minNanos * 2 ^ restartCount)

end CappedExponentialBackoff.Spec
