// spec-kind: impl
// One ordinary parent's decision over two existing children. Rank 0 is a, 1 is b.
// The count snapshot is taken before children process any stop request.
module child_order {
  pure val created = [1, 0]
  pure val names = if (created[0] < created[1]) created else [created[1], created[0]]
  type Decision = { counts: int -> int, granted: bool }

  pure def request(d: Decision, child: int): Decision = {
    if (not(d.granted)) d else {
      val attempts = d.counts.get(child) + 1
      { counts: d.counts.put(child, attempts), granted: d.granted and attempts <= 1 }
    }
  }

  var round: int
  var decision: Decision
  action init = all {
    round' = 0,
    decision' = { counts: Map(0 -> 0, 1 -> 0), granted: true },
  }
  action step = all {
    round < 2,
    round' = round + 1,
    decision' = request(request({ counts: decision.counts, granted: true }, names[0]), names[1]),
  }

  val history = if (round < 2)
    decision.granted and decision.counts == Map(0 -> round, 1 -> round)
  else
    not(decision.granted) and decision.counts == Map(0 -> 2, 1 -> 1)

  val invariant = history

  run childOrderTest = init.then(step).then(step).expect(history)
}
