// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// One prefix group of a package's `src`, at the prefix limit (5) and the flat limit (20). The
// directory holds `members` leaves of the group, `fillers` unrelated leaves, and at most one
// head named after the group. A head is a candidate when it would be a leaf without a sibling
// directory: a leaf, or a module root. `mod.rs`, the crate root `lib.rs` and the test file
// `tests.rs` are never candidates. A candidate joins the group once the group has a member. The
// flat count holds leaves only: the members, the fillers, and a leaf head.
module cohesion_head {
  pure val PREFIX_LIMIT = 5
  pure val FLAT_LIMIT = 20
  pure val MAX_MEMBERS = 6
  pure val KINDS = Set("none", "leaf", "moduleRoot", "mod", "crateRoot", "test")

  var members: int
  var headKind: str
  var fillers: int
  var event: str
  var groupSize: int
  var verdict: str
  var flatVerdict: str

  pure def candidate(kind: str): bool = kind == "leaf" or kind == "moduleRoot"
  pure def sizeOf(m: int, kind: str): int = if (candidate(kind) and m > 0) m + 1 else m
  pure def flatOf(m: int, kind: str, f: int): int = f + m + (if (kind == "leaf") 1 else 0)
  pure def over(n: int, limit: int): str = if (n > limit) "overflow" else "clean"

  action observe(name: str, m: int, kind: str, f: int): bool = all {
    members' = m, headKind' = kind, fillers' = f, event' = name,
    groupSize' = sizeOf(m, kind),
    verdict' = over(sizeOf(m, kind), PREFIX_LIMIT),
    flatVerdict' = over(flatOf(m, kind, f), FLAT_LIMIT),
  }
  action init = observe("init", PREFIX_LIMIT - 1, "none", 0)
  action addMember = all { members < MAX_MEMBERS, observe("addMember", members + 1, headKind, fillers) }
  action removeMember = all { members > 0, observe("removeMember", members - 1, headKind, fillers) }
  action setHead(kind: str): bool = all { headKind != kind, observe("setHead", members, kind, fillers) }
  // Fill the directory with unrelated leaves up to the flat limit.
  action fill = all {
    flatOf(members, headKind, 0) <= FLAT_LIMIT,
    observe("fill", members, headKind, FLAT_LIMIT - flatOf(members, headKind, 0)),
  }
  action addFiller = all { flatOf(members, headKind, fillers) <= FLAT_LIMIT, observe("addFiller", members, headKind, fillers + 1) }

  action step = {
    nondet kind = KINDS.oneOf()
    any { addMember, removeMember, setHead(kind), fill, addFiller }
  }

  val headJoinsOnlyAGroup = groupSize == members + (if (candidate(headKind) and members > 0) 1 else 0)
  val nonCandidatesNeverJoin = not(candidate(headKind)) implies groupSize == members
  val joinedHeadStaysOutOfTheFlatCount = headKind == "moduleRoot" implies flatOf(members, headKind, fillers) == fillers + members
  val bounded = members >= 0 and members <= MAX_MEMBERS and fillers >= 0 and fillers <= FLAT_LIMIT + 1
  val invariant = all { headJoinsOnlyAGroup, nonCandidatesNeverJoin, joinedHeadStaysOutOfTheFlatCount, bounded }

  // Leaf head: 4 members and the head pass at 5; a fifth member fails at 6.
  run leafHeadTest = init.then(setHead("leaf")).then(all { verdict == "clean", addMember })
    .expect(verdict == "overflow" and groupSize == 6)
  // Module-root head: the same boundary.
  run moduleRootHeadTest = init.then(setHead("moduleRoot")).then(all { verdict == "clean", addMember })
    .expect(verdict == "overflow" and groupSize == 6)
  // Without a head, 5 members pass and 6 fail.
  run noHeadTest = init.then(addMember).then(all { verdict == "clean", addMember }).expect(verdict == "overflow")
  // Dropping the head of a failing group brings it back to the limit.
  run dropHeadTest = init.then(addMember).then(setHead("leaf")).then(all { verdict == "overflow", setHead("none") })
    .expect(verdict == "clean")
  // A head without members forms no group.
  run loneHeadTest = init.then(setHead("moduleRoot")).then(removeMember).then(removeMember).then(removeMember)
    .then(removeMember).expect(verdict == "clean" and groupSize == 0)
  // `mod.rs`, the crate root `lib.rs` and `tests.rs` beside 5 members do not make 6.
  run modHeadTest = init.then(addMember).then(setHead("mod")).expect(verdict == "clean" and groupSize == 5)
  run crateRootHeadTest = init.then(addMember).then(setHead("crateRoot")).expect(verdict == "clean" and groupSize == 5)
  run testHeadTest = init.then(addMember).then(setHead("test")).expect(verdict == "clean" and groupSize == 5)
  // A joined module-root head stays out of the flat count: 20 leaves pass, 21 fail.
  run flatModuleRootTest = init.then(setHead("moduleRoot")).then(all { verdict == "clean", fill })
    .then(all { flatVerdict == "clean", addFiller }).expect(flatVerdict == "overflow")
  // A joined leaf head counts once in the flat count.
  run flatLeafHeadTest = init.then(setHead("leaf")).then(fill).then(all { flatVerdict == "clean", addFiller })
    .expect(flatVerdict == "overflow")
}
