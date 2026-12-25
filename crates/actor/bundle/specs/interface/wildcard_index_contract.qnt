// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Pekko v2.0.0, actor/src/main/scala/org/apache/pekko/util/WildcardIndex.scala.
// An immutable index of two trees. A pattern that ends in "**" goes to the double-wildcard
// tree, any other to the single-wildcard tree, and an empty pattern changes nothing (:23-27).
// An element that ends in "**" without being "**" is rejected (:66-68). An element that ends
// in "*" without being "*" or "**" becomes a suffix child (:69-72), and any other element an
// ordinary child (:73-74).
//
// find walks greedily and never backtracks: the exact child, then the "*" child, then a suffix
// child whose prefix the element starts with (:77-96). When the single-wildcard tree is empty,
// or its walk ends in an empty node (:59), the double-wildcard walk answers (:29-43). That walk
// ignores suffix children, and answers with the deepest "**" child seen when an element has no
// branch (:98-113).
//
// Three rules belong to the port and have no upstream counterpart (wildcard_index_value.rs):
// - A suffix child is looked up by the stripped key it is stored under. Pekko looks it up by the
//   unstripped element (:72), so it loses the subtree of a suffix pattern inserted before.
// - The emptiness of a root counts suffix children. Pekko's does not (:45, :59), so an index
//   that holds only a suffix pattern at its root never matches there.
// - Among several matching suffix children the first in key order wins. Pekko iterates a hash
//   map (:87-89), so its choice is unspecified.
// The port also returns the rejected element in an error where Pekko throws.
//
// Quint cannot take strings apart, so elements are interned as keys: names, then "*", then "**",
// then the suffix patterns in the order of their stripped keys. A node is the base-32 number of
// its path from the root 0, so its parent is its number divided by 32.
module wildcard_index {
  type Tree = int -> int
  type Trees = { single: Tree, double: Tree }
  // What the last operation returned.
  type Answer = Nothing | Inserted | Rejected(str) | NoMatch | Match(int)
  type Observed = { step: int, answer: Answer, indexEmpty: bool }
  type Action =
    Init | Reset
    | Insert({ elems: List[str], value: int })
    | Find({ elems: List[str] })
    | FindBefore({ elems: List[str] })

  // A node maps to its value, or to NoValue.
  var trees: Trees
  // The index the last insert was called on.
  var before: Trees
  // Ghost: the latest value of each pattern that was accepted and is not empty.
  var stored: List[str] -> int
  var observed: Observed
  var lastAction: Action

  pure val B = 32
  pure val NoValue = -1
  pure val Star = 14
  pure val DoubleStar = 15
  pure val Keys: str -> int = Map(
    "a" -> 1, "aa" -> 2, "b" -> 3, "bb" -> 4, "c" -> 5, "cc" -> 6, "d" -> 7, "x" -> 8, "y" -> 9, "z" -> 10,
    "anything" -> 11, "I" -> 12, "want" -> 13,
    "*" -> Star, "**" -> DoubleStar,
    "a*" -> 16, "aa*" -> 17, "b*" -> 18, "c*" -> 19,
  )
  pure val Invalid = Set("a**")
  pure val Suffixes = 16.to(19)
  // The (name, suffix pattern) pairs where the name starts with the stripped key.
  pure val StartsWith = Set((1, 16), (2, 16), (2, 17), (11, 16), (3, 18), (4, 18), (5, 19), (6, 19))

  pure def child(n: int, k: int): int = n * B + k
  pure def has(t: Tree, n: int): bool = t.keys().contains(n)
  pure def keysOf(elems: List[str]): List[int] = elems.foldl([], (ks, e) => ks.append(Keys.get(e)))
  pure def nodeOf(elems: List[str]): int = keysOf(elems).foldl(0, (n, k) => child(n, k))
  pure def isDouble(elems: List[str]): bool = elems.length() > 0 and elems[elems.length() - 1] == "**"

  // WildcardIndex.scala:59: suffix children do not count.
  pure def nodeEmpty(t: Tree, n: int): bool =
    t.get(n) == NoValue and 1.to(DoubleStar).forall(k => not(has(t, child(n, k))))

  // The port's root check. Every path starts at the root, so an empty tree has no other node.
  pure def rootEmpty(t: Tree): bool = t.keys() == Set(0)

  pure def isEmpty(ts: Trees): bool = rootEmpty(ts.single) and rootEmpty(ts.double)

  pure def answerAt(t: Tree, n: int): Answer = if (t.get(n) == NoValue) NoMatch else Match(t.get(n))

  // WildcardIndex.scala:77-96. alive is false where the original returns the empty tree.
  pure def walkSingle(t: Tree, ks: List[int]): { node: int, alive: bool } =
    ks.foldl({ node: 0, alive: true }, (st, k) => {
      val suffixes = Suffixes.filter(s => StartsWith.contains((k, s)) and has(t, child(st.node, s)))
      if (not(st.alive)) st
      else if (has(t, child(st.node, k))) { ...st, node: child(st.node, k) }
      else if (has(t, child(st.node, Star))) { ...st, node: child(st.node, Star) }
      else if (suffixes != Set()) { ...st, node: child(st.node, suffixes.fold(B, (m, s) => if (s < m) s else m)) }
      else { ...st, alive: false }
    })

  // WildcardIndex.scala:98-113. alive is false where the original returns the empty tree.
  pure def walkDouble(t: Tree, ks: List[int]): { node: int, alive: bool } = {
    val end = ks.foldl({ node: 0, alt: -1, done: false }, (st, k) => {
      val alt = if (has(t, child(st.node, DoubleStar))) child(st.node, DoubleStar) else st.alt
      if (st.done) st
      else if (has(t, child(st.node, k))) { ...st, node: child(st.node, k), alt: alt }
      else if (has(t, child(st.node, Star))) { ...st, node: child(st.node, Star), alt: alt }
      else { node: alt, alt: alt, done: true }
    })
    { node: end.node, alive: end.node >= 0 }
  }

  pure def findDouble(t: Tree, ks: List[int]): Answer = {
    val reached = walkDouble(t, ks)
    if (reached.alive) answerAt(t, reached.node) else NoMatch
  }

  // WildcardIndex.scala:29-43.
  pure def findIn(ts: Trees, elems: List[str]): Answer = {
    val ks = keysOf(elems)
    val reached = walkSingle(ts.single, ks)
    if (rootEmpty(ts.single)) {
      if (rootEmpty(ts.double)) NoMatch else findDouble(ts.double, ks)
    }
    else if (reached.alive and not(nodeEmpty(ts.single, reached.node))) answerAt(ts.single, reached.node)
    else findDouble(ts.double, ks)
  }

  // WildcardIndex.scala:61-75, for elements that are all valid.
  pure def grow(t: Tree, ks: List[int], value: int): Tree = {
    val walked = ks.foldl({ t: t, node: 0 }, (st, k) => {
      val reached = child(st.node, k)
      { t: if (has(st.t, reached)) st.t else st.t.put(reached, NoValue), node: reached }
    })
    walked.t.put(walked.node, value)
  }

  pure val EmptyTree: Tree = Map(0 -> NoValue)
  pure val EmptyIndex: Trees = { single: EmptyTree, double: EmptyTree }

  action start(stepNumber: int, label: Action): bool = all {
    trees' = EmptyIndex,
    before' = EmptyIndex,
    stored' = Map(),
    observed' = { step: stepNumber, answer: Nothing, indexEmpty: true },
    lastAction' = label,
  }

  action init: bool = start(0, Init)

  // A new empty index, as each upstream example starts from emptyIndex.
  action reset: bool = start(observed.step + 1, Reset)

  action settle(ts: Trees, patterns: List[str] -> int, answer: Answer, label: Action): bool = all {
    trees' = ts,
    before' = trees,
    stored' = patterns,
    observed' = { step: observed.step + 1, answer: answer, indexEmpty: isEmpty(ts) },
    lastAction' = label,
  }

  // WildcardIndex.scala:23-27 and :61-75.
  action insert(elems: List[str], value: int): bool = {
    val rejected = elems.select(e => Invalid.contains(e))
    val label = Insert({ elems: elems, value: value })
    if (rejected.length() > 0) settle(trees, stored, Rejected(rejected[0]), label)
    else if (elems.length() == 0) settle(trees, stored, Inserted, label)
    else if (isDouble(elems))
      settle({ ...trees, double: grow(trees.double, keysOf(elems), value) }, stored.put(elems, value), Inserted, label)
    else
      settle({ ...trees, single: grow(trees.single, keysOf(elems), value) }, stored.put(elems, value), Inserted, label)
  }

  action look(ts: Trees, elems: List[str], label: Action): bool = all {
    trees' = trees,
    before' = before,
    stored' = stored,
    observed' = { step: observed.step + 1, answer: findIn(ts, elems), indexEmpty: isEmpty(trees) },
    lastAction' = label,
  }

  action find(elems: List[str]): bool = look(trees, elems, Find({ elems: elems }))

  // A find on the index the last insert was called on, which that insert must leave unchanged.
  action findBefore(elems: List[str]): bool = look(before, elems, FindBefore({ elems: elems }))

  // One pattern of each class, for bounded exploration.
  pure val Patterns = Set(["a", "b"], ["a", "*"], ["a*"], ["a*", "b"], ["a", "**"], ["a**"], [])
  pure val Probes = Set(["a"], ["a", "b"])

  action step: bool = {
    nondet pattern = Patterns.oneOf()
    nondet probe = Probes.oneOf()
    nondet value = 1.to(2).oneOf()
    any {
      insert(pattern, value),
      find(probe),
      findBefore(probe),
      reset,
    }
  }

  // Both trees keep their root and every node's parent.
  val treesClosed: bool = Set(trees.single, trees.double).forall(t =>
    has(t, 0) and t.keys().forall(n => has(t, n / B)))

  // Values of the double-wildcard tree sit on "**" nodes, and no others do.
  val valuesInTheirTree: bool = and {
    trees.double.keys().forall(n => trees.double.get(n) == NoValue or n % B == DoubleStar),
    trees.single.keys().forall(n => trees.single.get(n) == NoValue or n % B != DoubleStar),
  }

  // An insert keeps every other pattern, also below a suffix pattern inserted before.
  val patternsKept: bool = stored.keys().forall(p => {
    val t = if (isDouble(p)) trees.double else trees.single
    has(t, nodeOf(p)) and t.get(nodeOf(p)) == stored.get(p)
  })

  // The index is empty exactly when it holds no pattern, a suffix pattern included.
  val emptyWithoutPatterns: bool = observed.indexEmpty == (stored.keys() == Set())

  // A pattern of plain names answers for its own elements, whatever wildcards are present. No
  // find in this model looks for a wildcard.
  val exactPatternWins: bool = match (lastAction) {
    | Find(asked) =>
      stored.keys().contains(asked.elems) implies observed.answer == Match(stored.get(asked.elems))
    | _ => true
  }

  val rejectedChangesNothing: bool = match (observed.answer) {
    | Rejected(_) => trees == before
    | _ => true
  }

  val invariant: bool = and {
    treesClosed,
    valuesInTheirTree,
    patternsKept,
    emptyWithoutPatterns,
    exactPatternWins,
    rejectedChangesNothing,
  }

  def answered(answer: Answer): bool = invariant and observed.answer == answer

  // WildcardIndexSpec.scala:22-26.
  run insertArraysTest = init
    .then(insert(["a", "b"], 1)).expect(answered(Inserted) and not(observed.indexEmpty))
    .then(findBefore(["a", "b"])).expect(answered(NoMatch))
    .then(reset)
    .then(insert(["a"], 1)).expect(answered(Inserted) and not(observed.indexEmpty))
    .then(reset)
    .then(insert([], 1)).expect(answered(Inserted) and observed.indexEmpty)

  // WildcardIndexSpec.scala:28-34.
  run findInsertedTest = init
    .then(insert(["a"], 1))
    .then(insert(["a", "b"], 2))
    .then(insert(["a", "c"], 3))
    .then(find(["a", "b"])).expect(answered(Match(2)))
    .then(find(["a"])).expect(answered(Match(1)))
    .then(find(["x"])).expect(answered(NoMatch))
    .then(find([])).expect(answered(NoMatch))

  // WildcardIndexSpec.scala:36-49.
  run singleWildcardTest = init
    .then(insert(["a"], 1))
    .then(insert(["a", "*"], 1))
    .then(find(["z"])).expect(answered(NoMatch))
    .then(find(["a"])).expect(answered(Match(1)))
    .then(find(["a", "b"])).expect(answered(Match(1)))
    .then(find(["a", "x"])).expect(answered(Match(1)))
    .then(reset)
    .then(insert(["a", "*"], 1))
    .then(insert(["a", "*", "c"], 2))
    .then(find(["z"])).expect(answered(NoMatch))
    .then(find(["a", "b"])).expect(answered(Match(1)))
    .then(find(["a", "x"])).expect(answered(Match(1)))
    .then(find(["a", "x", "c"])).expect(answered(Match(2)))
    .then(find(["a", "x", "y"])).expect(answered(NoMatch))

  // WildcardIndexSpec.scala:51-70.
  run wildcardSuffixTest = init
    .then(insert(["a*"], 1)).expect(answered(Inserted) and not(observed.indexEmpty))
    .then(insert(["b", "c*"], 2))
    .then(find(["z"])).expect(answered(NoMatch))
    .then(find(["a"])).expect(answered(Match(1)))
    .then(find(["aa"])).expect(answered(Match(1)))
    .then(find(["aa", "b"])).expect(answered(NoMatch))
    .then(find(["b", "c"])).expect(answered(Match(2)))
    .then(find(["b", "cc"])).expect(answered(Match(2)))
    .then(find(["b", "x"])).expect(answered(NoMatch))
    .then(reset)
    .then(insert(["a", "b*"], 1))
    .then(insert(["b", "c*", "d"], 2))
    .then(find(["z"])).expect(answered(NoMatch))
    .then(find(["a", "b"])).expect(answered(Match(1)))
    .then(find(["a", "bb"])).expect(answered(Match(1)))
    .then(find(["a", "c"])).expect(answered(NoMatch))
    .then(find(["b", "c", "d"])).expect(answered(Match(2)))
    .then(find(["b", "cc", "d"])).expect(answered(Match(2)))
    .then(find(["b", "c", "x"])).expect(answered(NoMatch))
    .then(find(["b", "cc", "x"])).expect(answered(NoMatch))

  // WildcardIndexSpec.scala:72-74.
  run doubleWildcardAsSuffixTest = init
    .then(insert(["a**"], 1)).expect(answered(Rejected("a**")) and observed.indexEmpty)

  // WildcardIndexSpec.scala:76-80.
  run emptyIndexTest = init
    .then(find(["a"])).expect(answered(NoMatch) and observed.indexEmpty)
    .then(find(["a", "b"])).expect(answered(NoMatch))
    .then(find([])).expect(answered(NoMatch))

  // WildcardIndexSpec.scala:82-92.
  run terminalDoubleWildcardTest = init
    .then(insert(["a", "**"], 1)).expect(answered(Inserted) and not(observed.indexEmpty))
    .then(find(["z"])).expect(answered(NoMatch))
    .then(find(["a", "b"])).expect(answered(Match(1)))
    .then(find(["a", "x"])).expect(answered(Match(1)))
    .then(find(["a", "x", "y"])).expect(answered(Match(1)))
    .then(reset)
    .then(insert(["**"], 1))
    .then(find(["anything", "I", "want"])).expect(answered(Match(1)))
    .then(find(["anything"])).expect(answered(Match(1)))

  // WildcardIndexSpec.scala:94-98.
  run nonTerminalDoubleWildcardTest = init
    .then(insert(["a", "**", "c"], 1))
    .then(find(["a", "x", "y", "c"])).expect(answered(NoMatch))
    .then(find(["a", "x", "y"])).expect(answered(NoMatch))

  // The order of precedence and the lack of backtracking, which no upstream case separates.
  run precedenceTest = init
    .then(insert(["b", "*"], 5))
    .then(insert(["b", "x"], 6))
    .then(find(["b", "x"])).expect(answered(Match(6)))
    .then(find(["b", "y"])).expect(answered(Match(5)))
    .then(insert(["b", "c*"], 7))
    .then(find(["b", "cc"])).expect(answered(Match(5)))
    .then(insert(["b", "*", "d"], 8))
    .then(find(["b", "y", "d"])).expect(answered(Match(8)))
    // The exact child "x" is taken, although only the "*" child leads to "d".
    .then(find(["b", "x", "d"])).expect(answered(NoMatch))
    // A second insert of a pattern replaces its value only in the new index.
    .then(insert(["b", "x"], 9))
    .then(findBefore(["b", "x"])).expect(answered(Match(6)))
    .then(find(["b", "x"])).expect(answered(Match(9)))

  // When the double-wildcard tree answers, and what it answers with.
  run fallbackTest = init
    .then(insert(["a", "b*"], 1))
    .then(insert(["**"], 7))
    // The node of "a" holds only a suffix child, so it is empty.
    .then(find(["a"])).expect(answered(Match(7)))
    .then(find(["a", "bb"])).expect(answered(Match(1)))
    .then(find(["z"])).expect(answered(Match(7)))
    .then(insert(["a", "c"], 2))
    // The node of "a" now holds a child, so it answers although it has no value.
    .then(find(["a"])).expect(answered(NoMatch))
    .then(reset)
    .then(insert(["a", "**"], 1))
    .then(insert(["a", "b", "c", "**"], 2))
    // The "**" child of "a" stays the alternative below "b", which has none.
    .then(find(["a", "b", "x"])).expect(answered(Match(1)))
    // The elements run out on a node, which answers in place of the alternative.
    .then(find(["a", "b"])).expect(answered(NoMatch))
    .then(find(["a", "b", "c", "d"])).expect(answered(Match(2)))
    .then(reset)
    .then(insert(["a*", "**"], 3))
    // The double-wildcard walk ignores suffix children.
    .then(find(["aa", "x"])).expect(answered(NoMatch))

  // The port's own rules, which differ from Pekko or fix what Pekko leaves open.
  run portRulesTest = init
    .then(insert(["a*", "b"], 1)).expect(answered(Inserted) and not(observed.indexEmpty))
    .then(insert(["a*", "c"], 2))
    .then(find(["aa", "b"])).expect(answered(Match(1)))
    .then(find(["a", "c"])).expect(answered(Match(2)))
    .then(insert(["a*"], 3))
    .then(insert(["aa*"], 4))
    .then(find(["aa"])).expect(answered(Match(3)))
    .then(insert(["b", "a**"], 5)).expect(answered(Rejected("a**")) and not(observed.indexEmpty))
    .then(find(["aa"])).expect(answered(Match(3)))
    .then(findBefore(["a", "c"])).expect(answered(Match(2)))
}
