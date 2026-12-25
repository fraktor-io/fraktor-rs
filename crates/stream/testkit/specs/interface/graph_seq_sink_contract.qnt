// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 SeqSinkSpec.scala and Sink.seq. Each materialization owns
// its prefix and terminal result. Pulls count upstream RequestOne events.
module graph_seq_sink {
  type Sink = { elements: List[int], terminal: str, pulls: int, completed: bool }
  var original: Sink
  var cloned: Sink

  pure val empty: Sink = { elements: [], terminal: "open", pulls: 1, completed: false }
  pure def receive(s: Sink, v: int): Sink =
    s.with("elements", s.elements.append(v)).with("pulls", s.pulls + 1)
  pure def close(s: Sink, outcome: str): Sink =
    s.with("terminal", outcome).with("completed", true)

  action init = all { original' = empty, cloned' = empty }
  action pushOriginal(v: int): bool = all {
    not(original.completed), original' = receive(original, v), cloned' = cloned,
  }
  action pushClone(v: int): bool = all {
    not(cloned.completed), cloned' = receive(cloned, v), original' = original,
  }
  action finishOriginal = all {
    not(original.completed), original' = close(original, "success"), cloned' = cloned,
  }
  action failClone = all {
    not(cloned.completed), cloned' = close(cloned, "failure:boom"), original' = original,
  }
  action drain = all {
    original.completed, cloned.completed, original' = original, cloned' = cloned,
  }
  action step = any {
    pushOriginal(7), pushOriginal(2), pushClone(9), finishOriginal, failClone, drain,
  }

  pure def consistent(s: Sink): bool =
    s.pulls == s.elements.length() + 1 and s.completed == (s.terminal != "open")
  val demandTracksPrefix = consistent(original) and consistent(cloned)
  val independentOutcomes = original.terminal != "failure:boom" and cloned.terminal != "success"
  val invariant = and { demandTracksPrefix, independentOutcomes }

  run interleavedTest = init.then(pushOriginal(7)).then(pushClone(9)).then(pushOriginal(2))
    .then(failClone).then(pushOriginal(7)).then(finishOriginal).then(drain).expect(invariant)
  run emptyTest = init.then(finishOriginal).then(failClone).then(drain).expect(invariant)

  run bugLostFailureTest = init.then(finishOriginal)
    .then(all { cloned' = close(cloned, "success"), original' = original })
    .expect(not(independentOutcomes) and not(invariant))
}
