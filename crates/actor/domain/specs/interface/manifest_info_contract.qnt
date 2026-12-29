// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// A manifest lists artifacts in iteration order. A rank represents a parsed version,
// so two spellings of the same version have the same rank.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/ManifestInfo.scala:73-97
// spec: actor-tests/src/test/scala/org/apache/pekko/util/ManifestInfoSpec.scala:21-45
// Differences: none.
module manifest_info_contract {
  // fraktor-added: three artifacts can have a tie, an older version and an unrelated entry.
  pure val ARTIFACTS = List(0, 1, 2)

  // fraktor-added: ranks for generated checks.
  pure val RANKS = 1.to(3)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ManifestInfo.scala:79-96
  type Answer = Same | Mixed({ highest: int, updates: List[int] })

  // fraktor-added: inputs and result of the last call.
  type State = { dependencies: Set[int], versions: List[int], answer: Answer }

  // fraktor-added: the one state variable.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ManifestInfo.scala:77
  pure def related(deps: Set[int]): List[int] =
    ARTIFACTS.select(i => deps.contains(i))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ManifestInfo.scala:78-81
  pure def answerOf(deps: Set[int], versions: List[int]): Answer = {
    val found = related(deps)
    val ranks = found.indices().map(i => versions.nth(found.nth(i)))
    if (ranks.size() <= 1) Same
    else {
      val newest = ranks.fold(0, (top, v) => if (v > top) v else top)
      Mixed({ highest: newest, updates: found.select(i => versions.nth(i) != newest) })
    }
  }

  // fraktor-added: no dependencies before the first call.
  action init: bool = state' = { dependencies: Set(), versions: List(1, 1, 1), answer: Same }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ManifestInfo.scala:73-97
  action check(deps: Set[int], versions: List[int]): bool =
    state' = { dependencies: deps, versions: versions, answer: answerOf(deps, versions) }

  // fraktor-added: an absent artifact (3) may also be requested.
  action step: bool = {
    nondet deps = 0.to(3).powerset().oneOf()
    nondet a = RANKS.oneOf()
    nondet b = RANKS.oneOf()
    nondet c = RANKS.oneOf()
    check(deps, List(a, b, c))
  }

  // fraktor-added: an unrelated version causes a spurious mismatch.
  action mutantUnrelated: bool =
    state' = { dependencies: Set(0, 1), versions: List(1, 1, 2), answer: Mixed({ highest: 2, updates: List(0, 1) }) }

  // fraktor-added: a tied artifact is incorrectly marked for update.
  action mutantUpdate: bool =
    state' = { dependencies: Set(0, 1, 2), versions: List(2, 1, 2), answer: Mixed({ highest: 2, updates: List(1, 2) }) }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/ManifestInfo.scala:77-81
  val invariant: bool = {
    val ids = state.dependencies.intersect(ARTIFACTS.indices())
    val v = state.versions
    match state.answer {
      | Same => ids.forall(i => ids.forall(j => v.nth(i) == v.nth(j)))
      | Mixed(m) => and {
          ids.exists(i => v.nth(i) == m.highest),
          ids.forall(i => v.nth(i) <= m.highest),
          m.updates.length() > 0,
          m.updates == ARTIFACTS.select(i => ids.contains(i) and v.nth(i) < m.highest),
        }
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ManifestInfoSpec.scala:21-33
  run twoOlderTest = init.then(check(Set(0, 1, 2), List(2, 1, 1)))
    .expect(invariant and state.answer == Mixed({ highest: 2, updates: List(1, 2) }))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/ManifestInfoSpec.scala:35-45
  run dynverTest = init.then(check(Set(0, 1), List(1, 2, 3)))
    .expect(invariant and state.answer == Mixed({ highest: 2, updates: List(0) }))

  // fraktor-added: an absent dependency and no matching artifacts.
  run absentTest = init.then(check(Set(3), List(1, 2, 3))).expect(invariant and state.answer == Same)

  // fraktor-added: both controls violate the independent result conditions.
  run unrelatedTest = init.then(mutantUnrelated).expect(not(invariant))

  // fraktor-added: including a newest artifact violates the update condition.
  run updateTest = init.then(mutantUpdate).expect(not(invariant))
}
