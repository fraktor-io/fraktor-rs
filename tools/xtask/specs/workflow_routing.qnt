// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The runner of each job of the contracted workflows that can take a self-hosted runner (#1319).
// tools/xtask/workflows-domain/src/routing.rs is the Rust table; xtask workflow-route replays it 1:1.
module workflow_routing {
  // One run of one job. A field the event does not carry keeps the value of `base`.
  type Run = { event: str, draft: str, origin: str, phase: str, dispatch: str, os: str, hourly: str, job: str }

  pure val base: Run = { event: "", draft: "ready", origin: "same-repository", phase: "after-ready",
    dispatch: "ubuntu-latest", os: "linux", hourly: "none", job: "" }
  // Fourteen event payloads: every pull request payload, then the other events, and the trusted
  // hourly dispatch that GitHub Actions starts on main (#1349).
  pure val events: List[Run] = [
    base.with("event", "pull_request").with("draft", "draft").with("origin", "same-repository").with("phase", "before-ready"),
    base.with("event", "pull_request").with("draft", "draft").with("origin", "same-repository").with("phase", "after-ready"),
    base.with("event", "pull_request").with("draft", "draft").with("origin", "fork").with("phase", "before-ready"),
    base.with("event", "pull_request").with("draft", "draft").with("origin", "fork").with("phase", "after-ready"),
    base.with("event", "pull_request").with("draft", "ready").with("origin", "same-repository").with("phase", "before-ready"),
    base.with("event", "pull_request").with("draft", "ready").with("origin", "same-repository").with("phase", "after-ready"),
    base.with("event", "pull_request").with("draft", "ready").with("origin", "fork").with("phase", "before-ready"),
    base.with("event", "pull_request").with("draft", "ready").with("origin", "fork").with("phase", "after-ready"),
    base.with("event", "merge_group"),
    base.with("event", "push"),
    base.with("event", "schedule"),
    base.with("event", "workflow_dispatch"),
    base.with("event", "workflow_dispatch").with("dispatch", "fraktor"),
    base.with("event", "workflow_dispatch").with("hourly", "trusted"),
  ]
  // Nine job rows: only host-link has matrix rows, and its macOS row follows its Linux row.
  pure val rows: List[{ job: str, os: str }] = [
    { job: "entry", os: "linux" },
    { job: "gate", os: "linux" },
    { job: "fast-gates", os: "linux" },
    { job: "heavy", os: "linux" },
    { job: "quint", os: "linux" },
    { job: "host-link", os: "linux" },
    { job: "host-link", os: "macos" },
    { job: "quint-full", os: "linux" },
    { job: "lean-proofs", os: "linux" },
  ]
  pure val caseCount = 126
  // Case i pairs event i / 9 with row i % 9, so Apalache needs no list built by folds.
  pure def caseAt(i: int): Run = events[i / 9].with("job", rows[i % 9].job).with("os", rows[i % 9].os)

  pure def ready(r: Run): bool =
    r.event == "pull_request" and r.draft == "ready" and r.origin == "same-repository"

  // The schedule, or the hourly dispatch that GitHub Actions starts on main.
  pure def hourly(r: Run): bool =
    r.event == "schedule" or (r.event == "workflow_dispatch" and r.hourly == "trusted")

  pure def route(r: Run): str =
    // The light entry jobs and gates stay on GitHub's runners for every event, so they never queue behind
    // heavy jobs on the self-hosted pools.
    if (r.job == "entry" or r.job == "gate") "ubuntu-latest"
    else if (r.job == "fast-gates" or r.job == "heavy")
      if (r.event == "merge_group") "fraktor-mq"
      else if (hourly(r) or ready(r)) "fraktor-pr"
      else "ubuntu-latest"
    else if (r.job == "quint")
      if (r.event == "merge_group") "fraktor-mq"
      else if (hourly(r)) "fraktor-pr"
      else if (r.event == "workflow_dispatch" and r.dispatch == "fraktor") "fraktor"
      else if (ready(r)) "fraktor-pr"
      else "ubuntu-latest"
    else if (r.job == "host-link")
      if (r.os == "macos") "matrix.os"
      else if (r.event == "merge_group") "fraktor-mq"
      else if (hourly(r) or ready(r)) "fraktor-pr"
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
  pure val light = Set("entry", "gate")
  pure val heavyRequiredPath = Set("fast-gates", "heavy", "lean-proofs")

  // The properties, stated without the decision order of `route`.
  pure def sound(r: Run, runner: str): bool = and {
    runners.contains(runner),
    (r.event == "pull_request" and r.origin == "fork") implies not(pools.contains(runner)),
    (r.event == "pull_request" and r.draft == "draft") implies not(pools.contains(runner)),
    (ready(r) and heavyRequiredPath.contains(r.job)) implies pools.contains(runner),
    light.contains(r.job) implies runner == "ubuntu-latest",
    route(r.with("phase", "before-ready")) == route(r.with("phase", "after-ready")),
    // Only the trusted hourly dispatch sends a manual run to the PR pool, whatever the job.
    (r.event == "workflow_dispatch" and r.hourly != "trusted") implies runner != "fraktor-pr",
  }

  var index: int
  var current: Run
  var runner: str

  action visit(i: int): bool = all {
    index' = i,
    current' = caseAt(i),
    runner' = route(caseAt(i)),
  }
  action init = visit(0)
  action step = visit((index + 1) % caseCount)

  val table = 0.to(caseCount - 1).forall(i => sound(caseAt(i), route(caseAt(i))))
  val covered = runners.forall(v => 0.to(caseCount - 1).exists(i => route(caseAt(i)) == v))
  val safe = and { table, covered, sound(current, runner) }

  run routingTest = init
    .then(all { assert(current.event == "pull_request" and current.draft == "draft"), assert(runner == "ubuntu-latest"), step })
    .then(all { assert(runner == "ubuntu-latest"), step })
    .expect(safe)
}
