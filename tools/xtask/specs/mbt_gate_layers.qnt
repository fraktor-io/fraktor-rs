// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module mbt_gate_layers {
  // One line of `scripts/check_fast_gates.sh` that names `scripts/check_mbt_gate.py` (#1225).
  // `interpreter` is "uv" or "python3"; `layers` is "every", "io-adaptor", "trace-rules" or "other".
  type Call = { interpreter: str, layers: str }

  pure def call(interpreter: str, layers: str): Call = { interpreter: interpreter, layers: layers }

  // Under `uv`, every layer and then `--io-adaptor`; then the same two under the `python3` fallback.
  pure val expected = [
    call("uv", "every"),
    call("uv", "io-adaptor"),
    call("python3", "every"),
    call("python3", "io-adaptor"),
  ]

  pure def accepted(calls: List[Call]): bool =
    calls.length() == 4 and calls.indices().forall(i => calls[i] == expected[i])

  pure val cases = [
    expected,
    [call("uv", "every"), call("python3", "every"), call("python3", "io-adaptor")],
    [call("uv", "every"), call("uv", "io-adaptor"), call("python3", "every")],
    [],
    [call("uv", "io-adaptor"), call("python3", "io-adaptor")],
    [call("uv", "every"), call("uv", "trace-rules"), call("python3", "every"), call("python3", "io-adaptor")],
    [call("uv", "io-adaptor"), call("uv", "every"), call("python3", "every"), call("python3", "io-adaptor")],
    [call("python3", "every"), call("python3", "io-adaptor"), call("uv", "every"), call("uv", "io-adaptor")],
    [call("uv", "every"), call("uv", "io-adaptor"), call("python3", "every"), call("python3", "other")],
    [call("uv", "every"), call("uv", "io-adaptor"), call("python3", "every"), call("python3", "io-adaptor"),
     call("uv", "io-adaptor")],
    [call("uv", "every"), call("uv", "every"), call("python3", "every"), call("python3", "io-adaptor")],
  ]

  var index: int
  var calls: List[Call]
  var result: bool

  action visit(i: int): bool = all {
    index' = i,
    calls' = cases[i],
    result' = accepted(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  // The rule, stated without the list comparison of `accepted`: each interpreter branch runs the
  // gate once on every layer and once with `--io-adaptor`, `uv` before `python3`, and every layer
  // before `--io-adaptor`.
  val bothModes = and {
    calls.length() == 4,
    Set("uv", "python3").forall(i => Set("every", "io-adaptor").forall(l =>
      calls.indices().filter(j => calls[j] == call(i, l)).size() == 1)),
    calls.indices().forall(j => (calls[j].interpreter == "uv") == (j < 2)),
    calls.indices().forall(j => (calls[j].layers == "every") == (j % 2 == 0)),
  }
  val covered = Set(true, false).forall(v => cases.indices().exists(i => accepted(cases[i]) == v))
  val safe = and {
    covered,
    result == bothModes,
  }

  run modesTest = init
    .then(all { assert(result), step })
    .then(all { assert(not(result)), step })
    .then(all { assert(not(result)), step })
    .then(all { assert(not(result)), step })
}
