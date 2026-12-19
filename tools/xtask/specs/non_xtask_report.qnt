// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module non_xtask_report {
  var actionName: str
  var warnings: List[str]
  var error: str
  var status: int

  pure val script = "scripts/legacy.py:1: Python source"
  pure val tool = "tools/helper.PY:1: Python source"
  pure val readError = "tools/another.py: source data unavailable"
  pure val subtreeError = "tools: tree object unavailable"
  pure val rootError = "tree object unavailable"
  pure val inputError = "commit object unavailable"

  action publish(name: str, findings: List[str], failure: str): bool = all {
    actionName' = name,
    warnings' = findings,
    error' = failure,
    status' = if (failure == "") 0 else 2,
  }

  action init = publish("init", [script, tool], "")
  action unchanged = all { actionName == "init", publish("unchanged", [script, tool], "") }
  action migrated = all { actionName == "unchanged", publish("migrated", [tool], "") }
  action partial = all { actionName == "migrated", publish("partial", [tool], readError) }
  action missingSubtree = all { actionName == "partial", publish("missingSubtree", [script], subtreeError) }
  action missingRoot = all { actionName == "missingSubtree", publish("missingRoot", [], rootError) }
  action damaged = all { actionName == "missingRoot", publish("damaged", [], inputError) }
  action clean = all { actionName == "damaged" or actionName == "clean", publish("clean", [], "") }

  action step = any { unchanged, migrated, partial, missingSubtree, missingRoot, damaged, clean }

  val safe = all {
    (actionName == "init" or actionName == "unchanged") implies
      (warnings == [script, tool] and error == "" and status == 0),
    actionName == "migrated" implies (warnings == [tool] and error == "" and status == 0),
    actionName == "partial" implies (warnings == [tool] and error == readError and status == 2),
    actionName == "missingSubtree" implies (warnings == [script] and error == subtreeError and status == 2),
    actionName == "missingRoot" implies (warnings == [] and error == rootError and status == 2),
    actionName == "damaged" implies (warnings == [] and error == inputError and status == 2),
    actionName == "clean" implies (warnings == [] and error == "" and status == 0),
  }

  run recurringReportTest = init.expect(safe)
    .then(unchanged).expect(safe)
    .then(migrated).expect(safe)
    .then(partial).expect(safe)
    .then(missingSubtree).expect(safe)
    .then(missingRoot).expect(safe)
    .then(damaged).expect(safe)
    .then(clean).expect(safe)
    .then(clean).expect(safe)
}
