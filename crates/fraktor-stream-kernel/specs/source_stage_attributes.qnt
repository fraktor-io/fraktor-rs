// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0 Attributes.scala (nameLifted, get, CancellationStrategy)
// and ActorRefSourceSpec. Each step materializes a new source, pulls once
// and delivers one message through its actor before observing the output.
module source_stage_attributes {
  var strategy: str
  var suffix: str
  var output: List[int]

  action materialize(graph: bool, named: bool, overrideCancel: bool, element: int): bool = all {
    strategy' = if (overrideCancel) "fail" else if (graph) "complete" else "propagate",
    suffix' = if (graph and named) "graph-stage"
              else if (graph) "graph" else if (named) "stage" else "",
    output' = [element],
  }

  action init = materialize(false, false, false, 10)
  action inherited = materialize(true, false, false, 20)
  action namedStage = materialize(true, true, false, 30)
  action overrideGraph = materialize(true, true, true, 40)
  action stageOnly = materialize(false, true, true, 50)
  action step = any { init, inherited, namedStage, overrideGraph, stageOnly }

  val invariant = any {
    all { output == [10], strategy == "propagate", suffix == "" },
    all { output == [20], strategy == "complete", suffix == "graph" },
    all { output == [30], strategy == "complete", suffix == "graph-stage" },
    all { output == [40], strategy == "fail", suffix == "graph-stage" },
    all { output == [50], strategy == "fail", suffix == "stage" },
  }

  run precedenceTest = init.then(inherited).then(namedStage).then(overrideGraph).then(stageOnly).then(init)
    .expect(invariant)
}
