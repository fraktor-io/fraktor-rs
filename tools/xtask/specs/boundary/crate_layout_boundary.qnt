// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// How `xtask crate-layout` judges the directory and the package name of a crate below `crates/`, and
// the two tables of exceptions of scripts/check_crate_packaging.py. The rules are decisions of the
// owner, written down in docs/guides/porting-and-design.md section 6.
//
// A path is the list of its directories, and a name is the list of its words. The words of a
// directory and of a package name are joined by `-`, so `["kernel", "domain"]` is `kernel-domain`.
//
// Pekko: no counterpart.
module crate_layout_rules {
  // fraktor-added: words that are joined by `-`.
  type Words = List[str]

  // fraktor-added: one crate and the rows of both tables. A crate without a name has no words.
  type Tree = { path: List[Words], name: Words, pinned: Set[(List[Words], Words)], frozen: Set[List[Words]] }

  // fraktor-added: what the command says about a crate. A wrong name comes with the right one.
  type Verdict = Accepted | WrongDepth | WrongRole | WrongName(Words)

  // fraktor-added: what a run says about the table of frozen crates.
  type Notice = EachCrate | EmptyTable

  // fraktor-added: one call of the command with one crate, and its answer.
  type Contract = {
    tree: Tree, verdict: Verdict, stalePinned: Set[List[Words]], staleFrozen: Set[List[Words]], notice: Notice,
  }

  // fraktor-added: rule A, `crates/<group>/<role>`.
  pure def isPlaced(path: List[Words]): bool = path.length() == 3 and path[0] == ["crates"]

  // fraktor-added: the roles that are one fixed name.
  pure val NAMED_ROLES: Set[Words] = Set(["domain"], ["kernel"], ["port"], ["bundle"])

  // fraktor-added: the closed list of roles, with `adaptor-<name>` for every name.
  pure def isRole(directory: Words): bool =
    NAMED_ROLES.contains(directory) or (directory.length() > 1 and directory[0] == "adaptor")

  // fraktor-added: `<something>-<role>`.
  pure def endsInRole(directory: Words): bool =
    directory.indices().exists(i => i > 0 and isRole(directory.slice(i, directory.length())))

  // fraktor-added: rule C. The role is in the list, and neither the group nor an adaptor's name ends in one.
  pure def followsRoles(group: Words, role: Words): bool =
    isRole(role) and not(endsInRole(role)) and not(endsInRole(group))

  // fraktor-added: only a frozen path escapes rule C.
  pure def mayKeepRole(t: Tree): bool =
    t.frozen.contains(t.path) or followsRoles(t.path[1], t.path[2])

  // fraktor-added: rule B, the name of a path that has no pinned row.
  pure def nameOfPath(path: List[Words]): Words =
    if (path[2] == ["bundle"]) ["fraktor"].concat(path[1])
    else ["fraktor"].concat(path[1]).concat(path[2])

  // fraktor-added: rule B with the pinned names.
  pure def isRequiredName(t: Tree, name: Words): bool =
    if (t.pinned.exists(row => row._1 == t.path)) t.pinned.contains((t.path, name))
    else name == nameOfPath(t.path)

  // fraktor-added: which verdict each rule asks for.
  pure def verdictHolds(c: Contract): bool = and {
    c.verdict == WrongDepth iff not(isPlaced(c.tree.path)),
    c.verdict == WrongRole iff (isPlaced(c.tree.path) and not(mayKeepRole(c.tree))),
    c.verdict == Accepted iff
      (isPlaced(c.tree.path) and mayKeepRole(c.tree) and isRequiredName(c.tree, c.tree.name)),
    match c.verdict {
      | WrongName(name) => isRequiredName(c.tree, name) and name != c.tree.name
      | _ => true
    },
  }

  // fraktor-added: a row whose crate is gone is reported, and the table of frozen crates is never silent.
  pure def tablesHold(c: Contract): bool = and {
    c.stalePinned == c.tree.pinned.map(row => row._1).exclude(Set(c.tree.path)),
    c.staleFrozen == c.tree.frozen.exclude(Set(c.tree.path)),
    c.notice == EmptyTable iff c.tree.frozen == Set(),
  }

  // fraktor-added: the promise of the command.
  pure def contractHolds(c: Contract): bool = verdictHolds(c) and tablesHold(c)
}

module crate_layout_boundary {
  import crate_layout_rules.*

  // fraktor-added: the pinned path of the model.
  pure val TESTKIT: List[Words] = [["crates"], ["actor", "testkit"], ["bundle"]]

  // fraktor-added: the frozen path of the model.
  pure val FROZEN: List[Words] = [["crates"], ["cluster"], ["kernel", "domain"]]

  // fraktor-added: one level, two levels, three levels, and another first directory.
  pure val PATHS: Set[List[Words]] = Set(
    [["crates"]],
    [["crates"], ["coordination"]],
    [["crates"], ["coordination", "domain"]],
    [["crates"], ["coordination"], ["bundle"]],
    [["crates"], ["coordination"], ["domain"]],
    [["crates"], ["actor", "typed"], ["domain"]],
    [["crates"], ["actor"], ["typed", "kernel"]],
    [["crates"], ["actor", "kernel"], ["bundle"]],
    [["crates"], ["distributed", "data"], ["adaptor", "lmdb"]],
    [["crates"], ["distributed", "data"], ["adaptor", "lmdb", "domain"]],
    [["crates"], ["persistence"], ["query"]],
    [["crates"], ["actor"], ["testkit"]],
    [["crates"], ["stream"], ["kernel", "domain"]],
    [["crates"], ["a"], ["b"], ["c"]],
    [["tools"], ["actor", "testkit"], ["bundle"]],
    TESTKIT,
    FROZEN
  )

  // fraktor-added: the names that some path asks for, a name without the prefix, and no name.
  pure val NAMES: Set[Words] = Set(
    [],
    ["testkit"],
    ["fraktor", "testkit"],
    ["fraktor", "actor", "testkit"],
    ["fraktor", "actor", "kernel"],
    ["fraktor", "actor", "typed", "domain"],
    ["fraktor", "actor", "typed", "kernel"],
    ["fraktor", "cluster", "domain"],
    ["fraktor", "cluster", "kernel", "domain"],
    ["fraktor", "stream", "kernel", "domain"],
    ["fraktor", "coordination"],
    ["fraktor", "coordination", "bundle"],
    ["fraktor", "coordination", "domain"],
    ["fraktor", "distributed", "data", "adaptor", "lmdb"]
  )

  // fraktor-added: the row of the pinned path.
  pure val ROWS: Set[(List[Words], Words)] = Set((TESTKIT, ["fraktor", "testkit"]))

  // fraktor-added: the table with its row, and without one.
  pure val PINNED: Set[Set[(List[Words], Words)]] = Set(Set(), ROWS)

  // fraktor-added: the table with its row, and without one.
  pure val FREEZES: Set[Set[List[Words]]] = Set(Set(), Set(FROZEN))

  // fraktor-added: a crate one level below `crates/`.
  pure val ONE_LEVEL: Tree = {
    path: [["crates"], ["coordination"]],
    name: ["fraktor", "coordination"],
    pinned: ROWS,
    frozen: Set(FROZEN),
  }

  // fraktor-added: a role outside the list. The crate would have the name of `crates/actor-typed/kernel`.
  pure val OPEN_ROLE: Tree = {
    path: [["crates"], ["actor"], ["typed", "kernel"]],
    name: ["fraktor", "actor", "typed", "kernel"],
    pinned: ROWS,
    frozen: Set(FROZEN),
  }

  // fraktor-added: a crate of another group with the role of the frozen one.
  pure val OTHER_GROUP: Tree = {
    path: [["crates"], ["stream"], ["kernel", "domain"]],
    name: ["fraktor", "stream", "kernel", "domain"],
    pinned: ROWS,
    frozen: Set(FROZEN),
  }

  // fraktor-added: the pinned crate with the name of its path.
  pure val UNPINNED_NAME: Tree = {
    path: TESTKIT,
    name: ["fraktor", "actor", "testkit"],
    pinned: ROWS,
    frozen: Set(FROZEN),
  }

  // fraktor-added: the frozen crate with the name of the path that it has to move to.
  pure val NAME_OF_THE_MOVE: Tree = {
    path: FROZEN,
    name: ["fraktor", "cluster", "domain"],
    pinned: ROWS,
    frozen: Set(FROZEN),
  }

  // fraktor-added: a tree without the crates of both rows.
  pure val MOVED: Tree = {
    path: [["crates"], ["coordination"], ["bundle"]],
    name: ["fraktor", "coordination"],
    pinned: ROWS,
    frozen: Set(FROZEN),
  }

  // fraktor-added: one record, whose contract holds the input and the answer of the command.
  type State = { seen: Contract }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init(Tree)
    | Judge(Tree)
    | MutantOneLevelPasses(Tree)
    | MutantOpenRolePasses(Tree)
    | MutantFreezeCoversTheGroup(Tree)
    | MutantPinnedPathKeepsBothNames(Tree)
    | MutantFrozenNameIsFree(Tree)
    | MutantStaleRowIsKept(Tree)

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: `expected_name`.
  pure def expected(t: Tree): Words =
    t.pinned.filter(row => row._1 == t.path).fold(nameOfPath(t.path), (name, row) => row._2)

  // fraktor-added: `judge_crate`, in the order in which it decides.
  pure def verdictOf(t: Tree): Verdict =
    if (not(isPlaced(t.path))) WrongDepth
    else if (not(followsRoles(t.path[1], t.path[2])) and not(t.frozen.contains(t.path))) WrongRole
    else if (t.name == expected(t)) Accepted
    else WrongName(expected(t))

  // fraktor-added: the answer of the command for a tree with one crate.
  pure def judged(t: Tree): Contract = {
    tree: t,
    verdict: verdictOf(t),
    stalePinned: t.pinned.map(row => row._1).filter(path => path != t.path),
    staleFrozen: t.frozen.filter(path => path != t.path),
    notice: if (t.frozen.size() == 0) EmptyTable else EachCrate,
  }

  // fraktor-added: a crate and both tables with their rows.
  pure def withRows(path: List[Words], name: Words): Tree =
    { path: path, name: name, pinned: ROWS, frozen: Set(FROZEN) }

  // fraktor-added: starts with a crate that nobody objects to.
  action init: bool = all {
    state' = { seen: judged(MOVED) },
    lastAction' = Init(MOVED),
  }

  // fraktor-added: one call of the command.
  action judge(tree: Tree): bool = all {
    state' = { seen: judged(tree) },
    lastAction' = Judge(tree),
  }

  // fraktor-added: every path with every name and every table.
  action step: bool = {
    nondet path = PATHS.oneOf()
    nondet name = NAMES.oneOf()
    nondet pinned = PINNED.oneOf()
    nondet frozen = FREEZES.oneOf()
    judge({ path: path, name: name, pinned: pinned, frozen: frozen })
  }

  // fraktor-added: negative control, the layout that this check was written against.
  action mutantOneLevelPasses: bool = all {
    state' = { seen: { ...judged(ONE_LEVEL), verdict: Accepted } },
    lastAction' = MutantOneLevelPasses(ONE_LEVEL),
  }

  // fraktor-added: negative control, a list that says something about domain crates only.
  action mutantOpenRolePasses: bool = all {
    state' = { seen: { ...judged(OPEN_ROLE), verdict: Accepted } },
    lastAction' = MutantOpenRolePasses(OPEN_ROLE),
  }

  // fraktor-added: negative control, a freeze by the role instead of the path.
  action mutantFreezeCoversTheGroup: bool = all {
    state' = { seen: { ...judged(OTHER_GROUP), verdict: Accepted } },
    lastAction' = MutantFreezeCoversTheGroup(OTHER_GROUP),
  }

  // fraktor-added: negative control, a pinned name beside the name of the path.
  action mutantPinnedPathKeepsBothNames: bool = all {
    state' = { seen: { ...judged(UNPINNED_NAME), verdict: Accepted } },
    lastAction' = MutantPinnedPathKeepsBothNames(UNPINNED_NAME),
  }

  // fraktor-added: negative control, a freeze that covers the name as well.
  action mutantFrozenNameIsFree: bool = all {
    state' = { seen: { ...judged(NAME_OF_THE_MOVE), verdict: Accepted } },
    lastAction' = MutantFrozenNameIsFree(NAME_OF_THE_MOVE),
  }

  // fraktor-added: negative control, a frozen row that outlives its crate.
  action mutantStaleRowIsKept: bool = all {
    state' = { seen: { ...judged(MOVED), staleFrozen: Set() } },
    lastAction' = MutantStaleRowIsKept(MOVED),
  }

  // fraktor-added: the contract at every step.
  val invariant: bool = contractHolds(state.seen)

  // fraktor-added: rule A.
  run depthTest = init
    .expect(state.seen.verdict == Accepted and invariant)
    .then(judge(ONE_LEVEL)).expect(state.seen.verdict == WrongDepth and invariant)
    .then(judge(withRows([["crates"], ["a"], ["b"], ["c"]], []))).expect(state.seen.verdict == WrongDepth and invariant)
    .then(judge(withRows([["tools"], ["actor", "testkit"], ["bundle"]], ["fraktor", "testkit"])))
    .expect(state.seen.verdict == WrongDepth and invariant)

  // fraktor-added: rule B with and without the pinned row.
  run nameTest = init
    .then(judge(UNPINNED_NAME)).expect(state.seen.verdict == WrongName(["fraktor", "testkit"]) and invariant)
    .then(judge({ ...UNPINNED_NAME, pinned: Set() })).expect(state.seen.verdict == Accepted and invariant)
    .then(judge({ ...MOVED, name: ["fraktor", "coordination", "bundle"] }))
    .expect(state.seen.verdict == WrongName(["fraktor", "coordination"]) and invariant)
    .then(judge({ ...MOVED, name: [] }))
    .expect(state.seen.verdict == WrongName(["fraktor", "coordination"]) and invariant)

  // fraktor-added: rule C with and without the frozen row.
  run roleTest = init
    .then(judge(withRows([["crates"], ["coordination"], ["domain"]], ["fraktor", "coordination", "domain"])))
    .expect(state.seen.verdict == Accepted and invariant)
    .then(judge(withRows([["crates"], ["actor", "typed"], ["domain"]], ["fraktor", "actor", "typed", "domain"])))
    .expect(state.seen.verdict == Accepted and invariant)
    .then(judge(OPEN_ROLE)).expect(state.seen.verdict == WrongRole and invariant)
    .then(judge(withRows([["crates"], ["persistence"], ["query"]], [])))
    .expect(state.seen.verdict == WrongRole and invariant)
    .then(judge(withRows([["crates"], ["actor"], ["testkit"]], ["fraktor", "testkit"])))
    .expect(state.seen.verdict == WrongRole and invariant)
    .then(judge(withRows([["crates"], ["actor", "kernel"], ["bundle"]], ["fraktor", "actor", "kernel"])))
    .expect(state.seen.verdict == WrongRole and invariant)
    .then(judge(withRows([["crates"], ["distributed", "data"], ["adaptor", "lmdb", "domain"]], [])))
    .expect(state.seen.verdict == WrongRole and invariant)
    .then(judge(OTHER_GROUP)).expect(state.seen.verdict == WrongRole and invariant)
    .then(judge(withRows(FROZEN, ["fraktor", "cluster", "kernel", "domain"])))
    .expect(state.seen.verdict == Accepted and state.seen.staleFrozen == Set() and invariant)
    .then(judge(NAME_OF_THE_MOVE))
    .expect(state.seen.verdict == WrongName(["fraktor", "cluster", "kernel", "domain"]) and invariant)
    .then(judge({ ...NAME_OF_THE_MOVE, frozen: Set() }))
    .expect(state.seen.verdict == WrongRole and state.seen.notice == EmptyTable and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantOneLevelPassesTest = init.then(mutantOneLevelPasses).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantOpenRolePassesTest = init.then(mutantOpenRolePasses).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantFreezeCoversTheGroupTest = init.then(mutantFreezeCoversTheGroup).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantPinnedPathKeepsBothNamesTest = init.then(mutantPinnedPathKeepsBothNames).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantFrozenNameIsFreeTest = init.then(mutantFrozenNameIsFree).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantStaleRowIsKeptTest = init.then(mutantStaleRowIsKept).expect(not(invariant))
}
