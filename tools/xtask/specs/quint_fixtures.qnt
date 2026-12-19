// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// One step runs the synchronous CLI to completion. A later invocation must read
// the output again, even after an interrupted write or an unsuccessful check.
module quint_fixtures {
  var op: str
  var disk: str
  var status: int

  var names: List[str]
  var part: int
  var owners: List[str]

  pure def selected(order: List[str], k: int): List[str] =
    if (k == 0) order else if (k > order.length()) [] else [order.nth(k - 1)]

  action inspect(order: List[str], k: int): bool = all {
    op' = "inspect", disk' = "absent", status' = 0,
    names' = order, part' = k, owners' = selected(order, k)
  }
  action init = inspect(["two", "one"], 2)
  action keep = all { names' = names, part' = part, owners' = owners }
  action write = all { keep, op' = "write", disk' = if (owners == []) disk else "exact", status' = 0 }
  action check = all { keep, op' = "check", disk' = disk, status' = if (owners == [] or disk == "exact") 0 else 1 }
  action corrupt = all { keep, disk == "exact", op' = "corrupt", disk' = "changed", status' = 1 }
  action reject(reason: str): bool = all { keep, op' = reason, disk' = disk, status' = 2 }
  action step = any {
    write, check, corrupt, reject("edit"), reject("registration"), reject("shard"),
    reject("unknown"), reject("duplicate"), reject("empty"),
    all {
      disk == "absent",
      nondet order = Set(["one"], ["two"], ["one","two"], ["two","one"]).oneOf()
      nondet k = 0.to(3).oneOf()
      inspect(order, k)
    }
  }

  val safe = and {
    selected(names, 1).concat(selected(names, 2)).concat(selected(names, 3)) == names,
    owners == selected(names, part),
    (op == "check" or op == "corrupt") implies ((status == 0) == (owners == [] or disk == "exact")),
    (op == "write") implies (status == 0 and (if (owners == []) disk == "absent" else disk == "exact")),
    (op == "inspect") implies (disk == "absent" and status == 0),
    (not(Set("write","check","inspect","corrupt").contains(op))) implies (status == 2)
  }

  run lifecycleTest = init.then(check).then(write).then(check).then(corrupt)
    .then(reject("registration")).then(reject("edit")).then(reject("shard")).then(write).then(check).expect(safe)

  run partitionsTest = inspect(["one"],0).then(inspect(["one"],1)).then(inspect(["one"],2)).then(inspect(["one"],3))
    .then(inspect(["two"],0)).then(inspect(["two"],1)).then(inspect(["two"],2)).then(inspect(["two"],3))
    .then(inspect(["one","two"],0)).then(inspect(["one","two"],1)).then(inspect(["one","two"],2)).then(inspect(["one","two"],3))
    .then(inspect(["two","one"],0)).then(inspect(["two","one"],1)).then(inspect(["two","one"],2)).then(inspect(["two","one"],3))
    .then(check).then(write).then(reject("unknown")).then(reject("duplicate")).then(reject("empty")).expect(safe)
}
