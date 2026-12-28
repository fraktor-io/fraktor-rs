// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// The runner of each job of the contracted workflows that can take a self-hosted runner (#1319).
// tools/xtask/workflows-domain/src/routing.rs is the Rust table; xtask workflow-route replays it 1:1.
// Apache Pekko has no counterpart: this covers the repository's own CI workflows only.
module workflow_routing {
  // One run of one job. A field the event does not carry keeps the value of `base`.
  type Run = { event: str, draft: str, origin: str, phase: str, dispatch: str, os: str, hourly: str, job: str }

  pure val caseCount = 154

  pure def jobAt(j: int): str =
    if (j == 0) "entry"
    else if (j == 1) "gate"
    else if (j == 2) "fast-gates"
    else if (j == 3) "heavy"
    else if (j == 4) "quint"
    else if (j == 5 or j == 6) "host-link"
    else if (j == 7) "quint-full"
    else if (j == 8) "lean-proofs"
    else if (j == 9) "light"
    else "light-queue"

  pure def osAt(j: int): str = if (j == 6) "macos" else "linux"

  // Fourteen event payloads paired with eleven job rows directly (no List indexing, division, modulo, or .with chains).
  pure def caseFor(e: int, j: int): Run = {
    event: if (e < 8) "pull_request"
      else if (e == 8) "merge_group"
      else if (e == 9) "push"
      else if (e == 10) "schedule"
      else "workflow_dispatch",
    draft: if (e < 4) "draft" else "ready",
    origin: if (e == 2 or e == 3 or e == 6 or e == 7) "fork" else "same-repository",
    phase: if (e == 0 or e == 2 or e == 4 or e == 6) "before-ready" else "after-ready",
    dispatch: if (e == 12) "fraktor" else "ubuntu-latest",
    os: osAt(j),
    hourly: if (e == 13) "trusted" else "none",
    job: jobAt(j),
  }

  // Linear lookup for event index e = i / 11 (0 <= i < 154) to avoid symbolic division/modulo in Apalache.
  pure def eventIndex(i: int): int =
    if (i < 11) 0
    else if (i < 22) 1
    else if (i < 33) 2
    else if (i < 44) 3
    else if (i < 55) 4
    else if (i < 66) 5
    else if (i < 77) 6
    else if (i < 88) 7
    else if (i < 99) 8
    else if (i < 110) 9
    else if (i < 121) 10
    else if (i < 132) 11
    else if (i < 143) 12
    else 13

  pure def caseAt(i: int): Run = {
    val e = eventIndex(i)
    caseFor(e, i - 11 * e)
  }

  pure def ready(r: Run): bool =
    r.event == "pull_request" and r.draft == "ready" and r.origin == "same-repository"

  // The schedule, or the hourly dispatch that GitHub Actions starts on main.
  pure def hourly(r: Run): bool =
    r.event == "schedule" or (r.event == "workflow_dispatch" and r.hourly == "trusted")

  pure def route(r: Run): str =
    // The entry jobs and gates stay on GitHub's runners for every event, so they never queue behind
    // heavy jobs on the self-hosted pools. No merge group starts one: its entry jobs and gates are
    // light jobs (#3396).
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
    else if (r.job == "lean-proofs")
      if (r.event == "merge_group") "fraktor-mq"
      else if (r.event != "pull_request" or ready(r)) "fraktor-lean"
      else "ubuntu-24.04"
    // The light pool takes no heavy job, so these jobs never queue behind one either (#3094).
    else if (r.job == "light")
      if (r.event == "merge_group" or ready(r)) "fraktor-light"
      else "ubuntu-latest"
    else
      if (r.event == "merge_group") "fraktor-light"
      else "ubuntu-latest"

  pure def isPool(v: str): bool =
    v == "fraktor-pr" or v == "fraktor-mq" or v == "fraktor" or v == "fraktor-lean" or v == "fraktor-light"
  pure def isRunner(v: str): bool =
    isPool(v) or v == "ubuntu-latest" or v == "ubuntu-24.04" or v == "matrix.os"
  pure def staysHosted(j: str): bool = j == "entry" or j == "gate"
  pure def takesLightPool(j: str): bool = j == "light" or j == "light-queue"
  pure def isHeavyRequiredPath(j: str): bool = j == "fast-gates" or j == "heavy" or j == "lean-proofs"

  // The properties, stated without the decision order of `route`.
  pure def sound(r: Run, runner: str): bool = {
    val otherPhase = if (r.phase == "before-ready") "after-ready" else "before-ready"
    and {
      isRunner(runner),
      (r.event == "pull_request" and r.origin == "fork") implies not(isPool(runner)),
      (r.event == "pull_request" and r.draft == "draft") implies not(isPool(runner)),
      (ready(r) and isHeavyRequiredPath(r.job)) implies isPool(runner),
      // A merge group never waits behind the pull request runners (#2616).
      (r.event == "merge_group" and isPool(runner)) implies
        (runner == "fraktor-mq" or runner == "fraktor-light"),
      staysHosted(r.job) implies runner == "ubuntu-latest",
      // The light pool has 4 GiB of memory: no other job takes it, and it is the only pool of a light job (#3094).
      runner == "fraktor-light" implies takesLightPool(r.job),
      (takesLightPool(r.job) and isPool(runner)) implies runner == "fraktor-light",
      // GitHub runs a limited number of hosted jobs at once (20 on the Free plan), so a job there can
      // wait behind any other workflow. No Linux job that a merge group starts takes one (#3396).
      (r.event == "merge_group" and r.os == "linux" and not(staysHosted(r.job))) implies isPool(runner),
      // A light job of a merge group never waits for a GitHub runner.
      (r.event == "merge_group" and takesLightPool(r.job)) implies runner == "fraktor-light",
      runner == route({ ...r, phase: otherPhase }),
      // Only the trusted hourly dispatch sends a manual run to the PR pool, whatever the job.
      (r.event == "workflow_dispatch" and r.hourly != "trusted") implies runner != "fraktor-pr",
    }
  }

  var index: int
  var current: Run
  var runner: str

  action visit(i: int): bool = {
    val c = caseAt(i)
    all {
      index' = i,
      current' = c,
      runner' = route(c),
    }
  }
  action init = visit(0)
  action step = visit(if (index + 1 < caseCount) index + 1 else 0)

  val table = 0.to(13).forall(e => 0.to(10).forall(j => {
    val r = caseFor(e, j)
    sound(r, route(r))
  }))
  // Concrete witnesses in 0..13 x 0..10 prove every runner in the codomain is covered (stronger than exists).
  val covered = and {
    route(caseFor(4, 2)) == "fraktor-pr",
    route(caseFor(8, 2)) == "fraktor-mq",
    route(caseFor(9, 7)) == "fraktor",
    route(caseFor(4, 8)) == "fraktor-lean",
    route(caseFor(8, 8)) == "fraktor-mq",
    route(caseFor(0, 0)) == "ubuntu-latest",
    route(caseFor(0, 8)) == "ubuntu-24.04",
    route(caseFor(0, 6)) == "matrix.os",
    route(caseFor(4, 9)) == "fraktor-light",
    route(caseFor(8, 10)) == "fraktor-light",
    route(caseFor(6, 9)) == "ubuntu-latest",
    route(caseFor(4, 10)) == "ubuntu-latest",
  }
  val safe = and { table, covered, sound(current, runner) }

  run routingTest = init
    .then(all { assert(current.event == "pull_request" and current.draft == "draft"), assert(runner == "ubuntu-latest"), step })
    .then(all { assert(runner == "ubuntu-latest"), step })
    .expect(safe)

  // Cases 97 and 98: the light jobs of a merge group, Lean Verify's entry job and gate among them (#3396).
  run mergeGroupLightJobsTest = visit(97)
    .then(all { assert(current.event == "merge_group" and current.job == "light"), assert(runner == "fraktor-light"), step })
    .then(all { assert(current.event == "merge_group" and current.job == "light-queue"), assert(runner == "fraktor-light"), step })
    .expect(safe)
}
