// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
module makers_contract {
  pure val tasks = Set("download","needs","if-needed")
  pure val base = {name:"valid", available:tasks, plain:true, unique:true,
    command:"cargo", flags:["--if-needed","--gates","selected"], bound:true,
    trailing:0, status:0}
  pure val cases = [
    base,
    base.with("name","lost-download").with("available",tasks.exclude(Set("download"))),
    base.with("name","lost-needs").with("available",tasks.exclude(Set("needs"))),
    base.with("name","lost-gates").with("available",tasks.exclude(Set("if-needed"))),
    base.with("name","extra").with("available",tasks.union(Set("unknown"))),
    base.with("name","renamed").with("available",tasks.exclude(Set("needs")).union(Set("other"))),
    base.with("name","duplicate").with("unique",false),
    base.with("name","override").with("plain",false),
    base.with("name","shell").with("command","sh"),
    base.with("name","swapped").with("flags",["--gates","--if-needed","selected"]),
    base.with("name","dropped").with("flags",["--if-needed","--gates"]),
    base.with("name","appended").with("flags",base.flags.append("other")),
    base.with("name","substitution").with("flags",["--if-needed","--gates","other"]),
    base.with("name","ignore-error").with("plain",false),
    base.with("name","needs-guard").with("bound",false),
    base.with("name","lost-export").with("bound",false),
    base.with("name","lost-queue").with("bound",false),
    base.with("name","download"),
    base.with("name","download-failed").with("status",1),
    base.with("name","needs"),
    base.with("name","needs-failed").with("status",1),
    base.with("name","empty"),
    base.with("name","multi"),
    base.with("name","unset").with("bound",false),
    base.with("name","extra-arg").with("trailing",1),
    base.with("name","unknown").with("bound",false),
    base.with("name","needs-extra").with("trailing",1),
    base.with("name","download-extra").with("trailing",1),
    base.with("name","empty-failed").with("status",1),
    base.with("name","multi-failed").with("status",1),
  ]
  pure def allows(c) = and {
    c.available == tasks, c.plain, c.unique, c.command == "cargo",
    c.flags == base.flags, c.bound, c.trailing == 0, c.status == 0
  }
  pure val successes = Set("valid","download","needs","empty","multi")
  var index:int
  var scenario:str
  var accepted:bool
  action visit(i:int):bool = all {
    index' = i, scenario' = cases[i].name, accepted' = allows(cases[i])
  }
  action init = { nondet i = cases.indices().oneOf() visit(i) }
  action start = visit(0)
  action step = visit((index + 1) % cases.length())
  val safe = accepted == successes.contains(scenario)
  run makersContractTest = start.then(all {
    assert(cases.indices().forall(i => allows(cases[i]) == successes.contains(cases[i].name))),
    step
  })
}
