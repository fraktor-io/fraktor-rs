// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Repository tooling has no upstream Pekko counterpart.
module draft_skip {
  type Condition = { present: bool, text: str }
  type Check = { id: int, name: str, workflow: str, condition: Condition, hasNeeds: bool }
  type Entry = { name: str, workflow: str, anyWorkflow: bool }
  type Required = { name: str, workflow: str, guard: Condition, allowsNeeds: bool }
  type Inventory = { checks: List[Check], entries: List[Entry], required: List[Required] }
  type Issue = { id: int, kind: str }

  pure def matches(check: Check, entry: Entry): bool =
    check.name == entry.name and (entry.anyWorkflow or check.workflow == entry.workflow)

  pure def permitsGuard(check: Check, rule: Required): bool =
    check.condition.present and rule.guard.present and check.condition.text == rule.guard.text
      and (rule.allowsNeeds or not(check.hasNeeds))

  pure def issueKind(check: Check, input: Inventory): str = {
    val matching = input.required.foldl([], (rows, rule) =>
      if (check.name == rule.name and check.workflow == rule.workflow) rows.append(rule) else rows)
    if (matching.length() > 0)
      if (permitsGuard(check, matching[0])) "" else "required"
    else
      if (input.entries.foldl(false, (found, entry) => found or matches(check, entry))) ""
      else "unregistered"
  }

  pure def rejects(input: Inventory): List[Issue] =
    input.checks.foldl([], (issues, check) => {
      val kind = issueKind(check, input)
      if (kind == "") issues else issues.append({ id: check.id, kind: kind })
    })

  pure val main = "Main PR CI"
  pure val lean = "Lean Verify"
  pure val absent: Condition = { present: false, text: "" }
  pure def expression(text: str): Condition = { present: true, text: text }
  pure val schedule: Check = {
    id: 1, name: "Run CI / schedule-gate", workflow: main, condition: expression("schedule"), hasNeeds: false,
  }
  pure val scanner: Check = schedule.with("id", 2).with("name", "Trivy").with("workflow", "Security")
  pure val gate: Check = {
    id: 3, name: "Lean Verify Gate", workflow: lean, condition: expression("always() && approved"), hasNeeds: true,
  }
  pure val selector: Check = {
    id: 4, name: "Run CI / pr-ci-jobs", workflow: main, condition: expression("pull_request || merge_group"), hasNeeds: false,
  }
  pure val evidence: Check = {
    id: 5, name: "Bug PR MBT evidence", workflow: "Bug PR MBT", condition: absent, hasNeeds: true,
  }
  pure val unknown: Check = schedule.with("id", 6).with("name", "schedule-gate").with("workflow", lean)
  pure val entries: List[Entry] = [
    { name: schedule.name, workflow: main, anyWorkflow: false },
    { name: scanner.name, workflow: "", anyWorkflow: true },
  ]
  pure val required: List[Required] = [
    { name: gate.name, workflow: lean, guard: gate.condition, allowsNeeds: true },
    { name: selector.name, workflow: main, guard: selector.condition, allowsNeeds: false },
    { name: evidence.name, workflow: evidence.workflow, guard: absent, allowsNeeds: false },
  ]
  pure def example(checks: List[Check]): Inventory = { checks: checks, entries: entries, required: required }
  pure val cases: List[Inventory] = [
    { checks: [], entries: [], required: [] },
    example([schedule, scanner.with("workflow", lean), gate, selector]),
    example([schedule.with("workflow", lean)]),
    example([gate.with("condition", expression("always() && ready")), unknown]),
    example([selector.with("hasNeeds", true)]),
    example([evidence]),
    example([gate.with("workflow", main)]),
    example([schedule]).with("entries", []),
  ]

  var inventory: Inventory
  var issues: List[Issue]
  var caseIndex: int

  action init = all { inventory' = cases[0], issues' = [], caseIndex' = 0 }

  action step = {
    nondet input = oneOf(cases.foldl(Set(), (examples, sample) => examples.union(Set(sample))))
    all { inventory' = input, issues' = rejects(input), caseIndex' = caseIndex }
  }

  // Specify the allowed relation as sets of exact identities and permitted required candidates.
  val safe = {
    val requested = inventory.checks.foldl(Set(), (checks, check) => checks.union(Set(check)))
    val workflows = requested.map(check => check.workflow)
    val optional = inventory.entries.foldl(Set(), (pairs, entry) =>
      pairs.union(if (entry.anyWorkflow) workflows.map(workflow => (entry.name, workflow))
        else Set((entry.name, entry.workflow))))
    val mandatory = inventory.required.foldl(Set(), (pairs, rule) => pairs.union(Set((rule.name, rule.workflow))))
    val allowedRequired = inventory.required.foldl(Set(), (checks, rule) =>
      checks.union(requested.filter(check =>
        check.name == rule.name and check.workflow == rule.workflow and permitsGuard(check, rule))))
    val expected = inventory.checks.foldl([], (out, check) => {
      val identity = (check.name, check.workflow)
      if (mandatory.contains(identity))
        if (allowedRequired.contains(check)) out else out.append({ id: check.id, kind: "required" })
      else
        if (optional.contains(identity)) out else out.append({ id: check.id, kind: "unregistered" })
    })
    issues == expected
  }

  action replayCase(index: int): bool = {
    nondet input = oneOf(Set(cases[index]))
    all { inventory' = input, issues' = rejects(input), caseIndex' = index }
  }

  action replayInit = replayCase(0)
  action replayStep = replayCase(caseIndex + 1)

  run inventoryTest = replayInit.expect(issues.length() == 0 and safe)
    .then(replayStep).expect(issues.length() == 0 and safe)
    .then(replayStep).expect(issues == [{ id: 1, kind: "unregistered" }] and safe)
    .then(replayStep).expect(issues == [{ id: 3, kind: "required" }, { id: 6, kind: "unregistered" }] and safe)
    .then(replayStep).expect(issues == [{ id: 4, kind: "required" }] and safe)
    .then(replayStep).expect(issues == [{ id: 5, kind: "required" }] and safe)
    .then(replayStep).expect(issues == [{ id: 3, kind: "unregistered" }] and safe)
    .then(replayStep).expect(issues == [{ id: 1, kind: "unregistered" }] and safe)
}
