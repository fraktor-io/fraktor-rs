// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// Typed `SpawnProtocol` child spawning, unique-name collision resolution,
// anonymous child naming, and stopped-child name reuse (#426), modeling
// Pekko v2.0.0:
// - `actor-typed/src/main/scala/org/apache/pekko/actor/typed/SpawnProtocol.scala`
//   (`SpawnProtocol.apply`, `SpawnProtocol.Spawn`, `spawnWithUniqueName`)
//
// Scope & check size: one `SpawnProtocol` guardian spawning named and
// anonymous children from a small base-name set and stopping live children,
// bounded by `max_steps` in `quint-verify/spawn_protocol.json`.
module spawn_protocol {
  pure val BaseNames = Set("child", "child-2")
  pure val AnonNames = Set("$a", "$b", "$c")
  pure val MaxSpawns = 5
  pure val MaxAnon = 3

  var children: Set[str]
  var anonSeq: int
  var lastReplyName: str
  var lastSpawnKind: str
  var spawnCount: int

  pure def anonName(seq: int): str =
    if (seq == 0) "$a"
    else if (seq == 1) "$b"
    else "$c"

  pure def candidateName(base: str, idx: int): str =
    if (idx == 0) base
    else if (idx == 1) if (base == "child") "child-1" else "child-2-1"
    else if (idx == 2) if (base == "child") "child-2" else "child-2-2"
    else if (idx == 3) if (base == "child") "child-3" else "child-2-3"
    else if (idx == 4) if (base == "child") "child-4" else "child-2-4"
    else if (base == "child") "child-5" else "child-2-5"

  pure def resolveUniqueName(live: Set[str], base: str): str =
    [0, 1, 2, 3, 4, 5].foldl("", (acc, idx) =>
      if (acc != "") acc
      else {
        val cand = candidateName(base, idx)
        if (not(cand.in(live))) cand else ""
      }
    )

  action init = all {
    children' = Set(),
    anonSeq' = 0,
    lastReplyName' = "",
    lastSpawnKind' = "none",
    spawnCount' = 0,
  }

  action spawnNamed(base: str): bool = all {
    base.in(BaseNames),
    spawnCount < MaxSpawns,
    val resolved = resolveUniqueName(children, base)
    all {
      resolved != "",
      not(resolved.in(children)),
      children' = children.union(Set(resolved)),
      anonSeq' = anonSeq,
      lastReplyName' = resolved,
      lastSpawnKind' = "named",
      spawnCount' = spawnCount + 1,
    },
  }

  action spawnAnonymous: bool = all {
    spawnCount < MaxSpawns,
    anonSeq < MaxAnon,
    val genName = anonName(anonSeq)
    all {
      not(genName.in(children)),
      children' = children.union(Set(genName)),
      anonSeq' = anonSeq + 1,
      lastReplyName' = genName,
      lastSpawnKind' = "anon",
      spawnCount' = spawnCount + 1,
    },
  }

  action stopChild(name: str): bool = all {
    name.in(children),
    children' = children.exclude(Set(name)),
    anonSeq' = anonSeq,
    lastReplyName' = lastReplyName,
    lastSpawnKind' = lastSpawnKind,
    spawnCount' = spawnCount,
  }

  action step = any {
    nondet base = BaseNames.oneOf()
    spawnNamed(base),
    spawnAnonymous,
    nondet name = children.oneOf()
    stopChild(name),
  }

  // Invariants
  val childrenBoundedBySpawns =
    children.size() <= spawnCount

  val anonSeqBoundedBySpawns =
    anonSeq <= spawnCount and anonSeq <= MaxAnon

  val lastSpawnKindValid =
    lastSpawnKind == "none" or lastSpawnKind == "named" or lastSpawnKind == "anon"

  val lastReplyConsistentWithKind =
    if (lastSpawnKind == "none") lastReplyName == "" and spawnCount == 0
    else if (lastSpawnKind == "anon") lastReplyName.in(AnonNames) and anonSeq >= 1
    else lastReplyName != "" and not(lastReplyName.in(AnonNames))

  val invariant = all {
    childrenBoundedBySpawns,
    anonSeqBoundedBySpawns,
    lastSpawnKindValid,
    lastReplyConsistentWithKind,
  }

  // Named runs for 1:1 MBT fixtures
  run uniqueNameCollisionAndSkipTest =
    init
      .then(spawnNamed("child"))
      .then(spawnNamed("child"))
      .then(spawnNamed("child-2"))
      .then(spawnNamed("child"))
      .expect(
        lastReplyName == "child-3" and
        lastSpawnKind == "named" and
        children == Set("child", "child-1", "child-2", "child-3") and
        spawnCount == 4
      )

  run anonymousAndNamedSpawnTest =
    init
      .then(spawnAnonymous)
      .then(spawnNamed("child"))
      .then(spawnAnonymous)
      .expect(
        lastReplyName == "$b" and
        lastSpawnKind == "anon" and
        anonSeq == 2 and
        children == Set("$a", "child", "$b") and
        spawnCount == 3
      )

  run stopChildFreesNameForReuseTest =
    init
      .then(spawnNamed("child"))
      .then(spawnNamed("child"))
      .then(stopChild("child-1"))
      .then(spawnNamed("child"))
      .expect(
        lastReplyName == "child-1" and
        lastSpawnKind == "named" and
        children == Set("child", "child-1") and
        spawnCount == 3
      )
}
