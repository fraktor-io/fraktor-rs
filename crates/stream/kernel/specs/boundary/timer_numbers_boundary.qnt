// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What `groupBy` relies on when a number stands for the timer of a substream key (#3163,
// `crates/stream/kernel/specs/impl/timer_numbers_impl.qnt`): a booking never takes the timer of another key, and only
// a timer that is booked is taken off.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:447-449, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:500-502, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:511-520, stream/src/main/scala/org/apache/pekko/stream/impl/fusing/StreamOfStreams.scala:544-545, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1966-1971, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2005, stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2091-2095
// spec: no counterpart.
// Differences: none.
module timer_numbers_rules {
  // fraktor-added: the numbers whose timer is booked, and a flag for each broken promise.
  type Contract = { active: Set[int], isStolen: bool, isLost: bool }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1955
  pure val initial: Contract = { active: Set(), isStolen: false, isLost: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1999-2005
  pure def schedules(c: Contract, number: int, isReplacement: bool): Contract = {
    active: c.active.union(Set(number)),
    isStolen: c.isStolen or (not(isReplacement) and number.in(c.active)),
    isLost: c.isLost or (isReplacement and not(number.in(c.active))),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:2091-2095
  pure def ends(c: Contract, number: int): Contract = {
    active: c.active.exclude(Set(number)),
    isStolen: c.isStolen,
    isLost: c.isLost or not(number.in(c.active)),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/stage/GraphStage.scala:1955
  pure def contractHolds(c: Contract): bool = and { not(c.isStolen), not(c.isLost) }
}
