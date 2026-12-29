// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// A completed cleanup removes the expired answer, and a completed put keeps the
// other answer live for its full TTL. Neither publication undoes the other.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/io/SimpleDnsCache.scala:65-77
// spec: actor-tests/src/test/scala/org/apache/pekko/io/SimpleDnsCacheSpec.scala:50-72
// Differences: none.
module simple_dns_cache_snapshot_rules {
  // fraktor-added: the two calls that have returned, independent of their snapshots.
  type Contract = { put: bool, cleaned: bool }

  // fraktor-added: rewind to see a missed sweep. At 4 ms only a put timed at 3 ms is live.
  pure def contractHolds(c: Contract, oldAtZero: bool, newAtFour: bool): bool = and {
    oldAtZero == not(c.cleaned),
    newAtFour == c.put,
  }
}
