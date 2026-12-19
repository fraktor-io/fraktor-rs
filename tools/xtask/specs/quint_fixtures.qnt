// SPDX-License-Identifier: Apache-2.0
// One step runs the synchronous CLI to completion. A later invocation must read
// the output again, even after an interrupted write or an unsuccessful check.
module quint_fixtures {
  var op: str
  var disk: str
  var status: int

  action init = all { op' = "inspect", disk' = "absent", status' = 0 }
  action write = all { op' = "write", disk' = "exact", status' = 0 }
  action check = all { op' = "check", disk' = disk, status' = if (disk == "exact") 0 else 1 }
  action corrupt = all { disk == "exact", op' = "corrupt", disk' = "changed", status' = 1 }
  action reject(reason: str): bool = all { op' = reason, disk' = disk, status' = 2 }
  action step = any { write, check, corrupt, reject("edit"), reject("registration"), reject("shard") }

  val safe = and {
    (op == "check" or op == "corrupt") implies ((status == 0) == (disk == "exact")),
    (op == "write") implies (status == 0 and disk == "exact"),
    (op == "edit" or op == "registration" or op == "shard") implies (status == 2),
    (op == "inspect") implies (disk == "absent" and status == 0)
  }

  run lifecycleTest = init.then(check).then(write).then(check).then(corrupt)
    .then(reject("registration")).then(reject("edit")).then(reject("shard")).then(write).then(check).expect(safe)
}
