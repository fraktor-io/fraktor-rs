// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Repository tooling has no upstream Pekko counterpart.
module draft_skip {
  type Check = { name: str, workflow: str }
  type Entry = { name: str, workflow: str, anyWorkflow: bool }
  type Inventory = { checks: List[Check], entries: List[Entry] }

  pure def matches(check: Check, entry: Entry): bool =
    check.name == entry.name and (entry.anyWorkflow or check.workflow == entry.workflow)

  pure def registered(check: Check, entries: List[Entry]): bool =
    entries.foldl(false, (found, entry) => found or matches(check, entry))

  pure def accepts(inventory: Inventory): bool =
    inventory.checks.foldl(true, (known, check) => known and registered(check, inventory.entries))

  pure val main = "Main PR CI"
  pure val lean = "Lean Verify"
  pure val schedule: Check = { name: "Run CI / schedule-gate", workflow: main }
  pure val wrongWorkflow: Check = schedule.with("workflow", lean)
  pure val unknown: Check = { name: "schedule-gate", workflow: lean }
  pure val scanner: Check = { name: "Trivy", workflow: "Security" }
  pure val required: Check = { name: "Lean Verify Gate", workflow: lean }
  pure val scheduleEntry: Entry = { name: schedule.name, workflow: main, anyWorkflow: false }
  pure val scannerEntry: Entry = { name: scanner.name, workflow: "", anyWorkflow: true }
  pure val requiredEntry: Entry = { name: required.name, workflow: lean, anyWorkflow: false }
  pure val entries = [scheduleEntry, scannerEntry, requiredEntry]

  pure val cases: List[Inventory] = [
    { checks: [], entries: [] },
    { checks: [schedule, scanner.with("workflow", lean), required], entries: entries },
    { checks: [wrongWorkflow], entries: entries },
    { checks: [schedule, unknown], entries: entries },
    { checks: [schedule], entries: [] },
  ]

  var inventory: Inventory
  var accepted: bool
  var caseIndex: int

  action init = all { inventory' = cases[0], accepted' = true, caseIndex' = 0 }

  action step = {
    nondet input = oneOf(cases.foldl(Set(), (examples, example) => examples.union(Set(example))))
    all { inventory' = input, accepted' = accepts(input), caseIndex' = caseIndex }
  }

  // Specify coverage by constructing the relation of recognized pairs over the queried workflows.
  val safe = {
    val requested = inventory.checks.foldl(Set(), (checks, check) => checks.union(Set(check)))
    val workflows = requested.map(check => check.workflow)
    val covered = inventory.entries.foldl(Set(), (pairs, entry) =>
      pairs.union(if (entry.anyWorkflow) workflows.map(workflow => { name: entry.name, workflow: workflow })
        else Set({ name: entry.name, workflow: entry.workflow })))
    accepted == requested.subseteq(covered)
  }

  action replayCase(index: int): bool = {
    nondet input = oneOf(Set(cases[index]))
    all { inventory' = input, accepted' = accepts(input), caseIndex' = index }
  }

  action replayInit = replayCase(0)
  action replayStep = replayCase(caseIndex + 1)

  action ignoreWorkflow = all {
    inventory' = cases[2],
    accepted' = accepts(cases[2].with("entries", entries.foldl([], (rules, entry) =>
      rules.append(entry.with("anyWorkflow", true))))),
    caseIndex' = 2,
  }

  run inventoryTest = replayInit.expect(accepted and safe)
    .then(replayStep).expect(accepted and safe)
    .then(replayStep).expect(not(accepted) and safe)
    .then(replayStep).expect(not(accepted) and safe)
    .then(replayStep).expect(not(accepted) and safe)
}
