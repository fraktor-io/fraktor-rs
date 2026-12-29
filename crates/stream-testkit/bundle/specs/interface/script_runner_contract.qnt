// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// ScriptedTest.scala:44-131,149-228. The phase script consumes two inputs
// before one output. The runner script maps each input and has one extra request.
module script_runner {
  var s: { ins: int, outs: int, done: bool, remaining: int, demand: int, pulls: int, closing: bool }

  action init = s' = { ins: 2, outs: 0, done: false, remaining: 3, demand: 0, pulls: 0, closing: false }

  val phase = s.remaining == 3
  action first = all { phase, s.ins == 2, s' = s.with("ins", 1).with("outs", 0) }
  action last = all { phase, s.ins == 1, s' = s.with("ins", 0).with("outs", 1) }
  action consume = all { phase, s.ins == 0, s.outs == 1, s' = s.with("outs", 0) }

  // With both maxima set to two every request is one. A pull stays
  // outstanding until input arrives, even when requests accumulate.
  action requestOne = all {
    s.remaining > 0, not(phase) or s.ins == 2, s.outs == 0,
    s' = s.with("remaining", s.remaining - 1).with("demand", s.demand + 1).with("pulls", 1)
  }
  action feed = all {
    s.ins > 0, s.pulls == 1, s.outs == 0,
    s' = s.with("ins", s.ins - 1).with("pulls", 0).with("outs", 1)
  }
  // The map result is in flight until the probe is drained.
  action deliver = all {
    not(phase), s.outs == 1, s.demand > 0,
    s' = s.with("demand", s.demand - 1).with("outs", 0).with("pulls", if (s.demand > 1) 1 else 0)
  }
  action closeInput = all {
    s.remaining == 0, s.ins == 0, s.outs == 0, not(s.closing),
    s' = s.with("closing", true)
  }
  action finish = all {
    s.ins == 0, s.outs == 0, phase or s.closing,
    s' = s.with("done", true).with("outs", -1)
  }
  action step = any {
    first, last, consume, requestOne, feed, deliver, closeInput, finish,
    all { s.done, s' = s }
  }
  val invariant = and {
    s.ins >= 0, s.ins <= 2, s.outs >= -1, s.outs <= 1,
    s.done == (s.outs == -1), s.done implies (s.ins == 0),
    (phase and s.ins > 0) implies (s.outs == 0),
    s.demand >= 0, s.pulls <= s.demand,
    not(phase) implies (s.demand + s.remaining == 1 + s.ins + (if (s.outs == 1) 1 else 0))
  }

  run phaseTest = init.then(first).expect(s.outs == 0).then(last).then(consume).then(finish)
    .expect(invariant and s.done)
  run inputFirstTest = init.then(requestOne).then(feed).then(deliver)
    .then(requestOne).then(feed).then(deliver).then(requestOne).then(closeInput).then(finish)
    .expect(invariant and s.done)
  run requestFirstTest = init.then(requestOne).then(requestOne).then(feed).then(deliver)
    .then(feed).then(deliver).then(requestOne).then(closeInput).then(finish)
    .expect(invariant and s.done)
}
