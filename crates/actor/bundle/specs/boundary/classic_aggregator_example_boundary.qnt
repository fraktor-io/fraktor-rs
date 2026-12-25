// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko v2.0.0 Aggregator.scala:29-61 and AggregatorSpec.scala:86-123.
// Two hotels, #1 costs 100 and #2 costs 95. A receive timeout spans two
// observation intervals. A reply restarts the idle period. Queued replies
// after stop cannot trigger another aggregate. No destructor sends a result.
module classic_aggregator_example {
  var quotes: List[str]
  var idle: int
  var results: List[List[str]]

  action init = all { quotes' = [], idle' = 0, results' = [] }

  val stopped = results.length() > 0
  action quote(hotel: str): bool = {
    val updated = if (hotel == "#2") [hotel].concat(quotes) else quotes.append(hotel)
    all {
      quotes' = if (stopped) quotes else updated,
      idle' = if (stopped) idle else 0,
      results' = if (not(stopped) and updated.length() == 2) results.append(updated) else results,
    }
  }

  action tick = {
    val timeout = idle == 1
    all {
      idle' = if (stopped) idle else idle + 1,
      quotes' = quotes,
      results' = if (not(stopped) and timeout) results.append(quotes) else results,
    }
  }

  action step = any { tick, quote("#1"), quote("#2") }
  val onlyOnce = results.length() <= 1
  val completeOrIdle = stopped == (quotes.length() == 2 or idle == 2)
  val invariant = onlyOnce and completeOrIdle

  run completeTest = init.then(quote("#1")).then(quote("#2")).then(tick).then(tick).then(quote("#1"))
    .expect(results == [["#2", "#1"]])
  run partialTest = init.then(tick).then(quote("#1")).then(tick).then(tick).then(quote("#2"))
    .expect(results == [["#1"]])
  run emptyTest = init.then(tick).then(tick).then(quote("#1")).expect(results == [[]])
}
