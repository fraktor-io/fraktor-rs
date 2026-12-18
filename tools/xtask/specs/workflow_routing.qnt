// SPDX-License-Identifier: Apache-2.0
// The runner of each job of the contracted workflows that can take a self-hosted runner (#1319).
// tools/xtask/workflows-domain/src/routing.rs is the Rust table; xtask workflow-route replays it 1:1.
module workflow_routing {
  // One run of one job. A field the event does not carry keeps the value of `base`.
  type Run = { event: str, draft: str, origin: str, phase: str, dispatch: str, os: str, job: str }

  pure val base: Run = { event: "", draft: "ready", origin: "same-repository", phase: "after-ready",
    dispatch: "ubuntu-latest", os: "linux", job: "" }
  pure val pullRequests: List[Run] = ["draft", "ready"].foldl([], (a, d) =>
    ["same-repository", "fork"].foldl(a, (b, o) =>
      ["before-ready", "after-ready"].foldl(b, (c, p) =>
        c.append(base.with("event", "pull_request").with("draft", d).with("origin", o).with("phase", p)))))
  pure val events: List[Run] = pullRequests.concat([
    base.with("event", "merge_group"),
    base.with("event", "push"),
    base.with("event", "schedule"),
    base.with("event", "workflow_dispatch"),
    base.with("event", "workflow_dispatch").with("dispatch", "fraktor"),
  ])
  pure val jobs = ["entry", "gate", "fast-gates", "heavy", "quint", "host-link", "quint-full", "lean-proofs"]
  // Only host-link has matrix rows, and its macOS row is the second case of each event.
  pure val cases: List[Run] = events.foldl([], (a, e) => jobs.foldl(a, (b, j) =>
    if (j == "host-link") b.append(e.with("job", j)).append(e.with("job", j).with("os", "macos"))
    else b.append(e.with("job", j))))

  pure def ready(r: Run): bool =
    r.event == "pull_request" and r.draft == "ready" and r.origin == "same-repository"

  pure def route(r: Run): str =
    if (r.job == "entry" or r.job == "gate")
      if (ready(r)) "fraktor-pr" else "ubuntu-latest"
    else if (r.job == "fast-gates" or r.job == "heavy")
      if (r.event == "merge_group") "fraktor-mq" else if (ready(r)) "fraktor-pr" else "ubuntu-latest"
    else if (r.job == "quint")
      if (r.event == "merge_group") "fraktor-mq"
      else if (r.event == "workflow_dispatch" and r.dispatch == "fraktor") "fraktor"
      else if (ready(r)) "fraktor-pr"
      else "ubuntu-latest"
    else if (r.job == "host-link")
      if (r.os == "macos") "matrix.os"
      else if (r.event == "merge_group") "fraktor-mq"
      else if (ready(r)) "fraktor-pr"
      else "ubuntu-latest"
    else if (r.job == "quint-full")
      if (r.event == "merge_group") "fraktor-mq"
      else if (r.event != "pull_request") "fraktor"
      else if (ready(r)) "fraktor-pr"
      else "ubuntu-latest"
    else
      if (r.event != "pull_request" or ready(r)) "fraktor-lean" else "ubuntu-24.04"

  pure val pools = Set("fraktor-pr", "fraktor-mq", "fraktor", "fraktor-lean")
  pure val runners = pools.union(Set("ubuntu-latest", "ubuntu-24.04", "matrix.os"))
  pure val requiredPath = Set("entry", "gate", "fast-gates", "heavy", "lean-proofs")

  // The properties, stated without the decision order of `route`.
  pure def sound(r: Run, runner: str): bool = and {
    runners.contains(runner),
    (r.event == "pull_request" and r.origin == "fork") implies not(pools.contains(runner)),
    (r.event == "pull_request" and r.draft == "draft") implies not(pools.contains(runner)),
    (ready(r) and requiredPath.contains(r.job)) implies pools.contains(runner),
    route(r.with("phase", "before-ready")) == route(r.with("phase", "after-ready")),
  }

  var index: int
  var current: Run
  var runner: str

  action visit(i: int): bool = all {
    index' = i,
    current' = cases[i],
    runner' = route(cases[i]),
  }
  action init = visit(0)
  action step = visit((index + 1) % cases.length())

  val table = cases.indices().forall(i => sound(cases[i], route(cases[i])))
  val covered = runners.forall(v => cases.indices().exists(i => route(cases[i]) == v))
  val safe = and { table, covered, sound(current, runner) }

  run routingTest = init
    .then(all { assert(current.event == "pull_request" and current.draft == "draft"), assert(runner == "ubuntu-latest"), step })
    .then(all { assert(runner == "ubuntu-latest"), step })
    .expect(safe)
}
