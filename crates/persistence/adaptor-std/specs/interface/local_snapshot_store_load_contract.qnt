// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Public-API snapshot loading contract for `LocalSnapshotStore`, grounded in Apache Pekko v2.0.0:
// - `persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:53-73`
//   (`loadAsync`: lists matching snapshots sorted ascending, takes the youngest `maxLoadAttempts`,
//   attempts loading them newest-first, and re-lists via recursive `loadAsync` only when the
//   final failure is `NoSuchFileException`)
// - `persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:111-127`
//   (`load`: tries `metadata.lastOption`; on failure, retries `metadata.init` if non-empty,
//   otherwise fails with that attempt's error)
// - `persistence/src/main/scala/org/apache/pekko/persistence/snapshot/local/LocalSnapshotStore.scala:163-179,199-234`
//   (`snapshotMetadatas` and `SnapshotFilenameFilter`: ignores foreign/non-matching files)
// - `persistence/src/test/scala/org/apache/pekko/persistence/SnapshotFailureRobustnessSpec.scala:125-160`
//   (falls back from a corrupted newer snapshot to an older valid snapshot, and fails when all
//   attempts fail).
//
// Intentional abstraction for finite model checking:
// - Sequence numbers are bounded to `1..4`, `MAX_LOAD_ATTEMPTS` is `3` (Pekko's default),
//   foreign files are tracked by count up to `2`, and concurrent deletions during an active load
//   are bounded so at most `MAX_RELISTS` re-listings occur per load.
// - Concurrent directory mutations during a load occur between attempts (after a failed attempt
//   or before a re-listing), matching the observable suspension points of `LocalSnapshotStore`.
module local_snapshot_store_load {
  pure val ALL_SEQS: List[int] = [1, 2, 3, 4]
  pure val SEQ_IDS: Set[int] = Set(1, 2, 3, 4)
  pure val MAX_LOAD_ATTEMPTS: int = 3
  pure val MAX_FOREIGN_FILES: int = 2
  pure val MAX_RELISTS: int = 2

  var mode: str
  var files: int -> str
  var foreignCount: int
  var phase: str
  var candidates: List[int]
  var attempts: int
  var attemptsInListing: int
  var relists: int
  var lastAttemptedSeq: int
  var remainingAttempts: int
  var outcome: str
  var loadedSeq: int
  var lastErrorKind: str

  pure def matchingSeqs(fs: int -> str): List[int] =
    ALL_SEQS.foldl([], (acc, seq) => if (fs.get(seq) != "absent") acc.append(seq) else acc)

  pure def takeYoungest(seqs: List[int], limit: int): List[int] =
    if (limit <= 0) []
    else if (seqs.length() <= limit) seqs
    else seqs.slice(seqs.length() - limit, seqs.length())

  pure def effectiveLimit(m: str, foreign: int): int =
    if (m == "countForeignAsAttempt")
      if (MAX_LOAD_ATTEMPTS > foreign) MAX_LOAD_ATTEMPTS - foreign else 0
    else
      MAX_LOAD_ATTEMPTS

  pure def isStrictlyIncreasing(xs: List[int]): bool =
    xs.indices().forall(i =>
      xs[i].in(SEQ_IDS) and (i == 0 or xs[i - 1] < xs[i])
    )

  pure def canMutateDir(p: str, inListing: int): bool =
    p == "idle" or p == "relisting" or (p == "listed" and inListing > 0)

  action initWith(m: str): bool = all {
    mode' = m,
    files' = SEQ_IDS.mapBy(_ => "absent"),
    foreignCount' = 0,
    phase' = "idle",
    candidates' = [],
    attempts' = 0,
    attemptsInListing' = 0,
    relists' = 0,
    lastAttemptedSeq' = 0,
    remainingAttempts' = 0,
    outcome' = "none",
    loadedSeq' = 0,
    lastErrorKind' = "none",
  }

  action init = initWith("fixed")
  action initFailOnFirstDamaged = initWith("failOnFirstDamaged")
  action initCountForeignAsAttempt = initWith("countForeignAsAttempt")
  action initNeverRelist = initWith("neverRelist")

  action writeValid = {
    nondet seq = oneOf(SEQ_IDS)
    all {
      canMutateDir(phase, attemptsInListing),
      files.get(seq) == "absent",
      mode' = mode,
      files' = files.set(seq, "valid"),
      foreignCount' = foreignCount,
      phase' = phase,
      candidates' = candidates,
      attempts' = attempts,
      attemptsInListing' = attemptsInListing,
      relists' = relists,
      lastAttemptedSeq' = lastAttemptedSeq,
      remainingAttempts' = remainingAttempts,
      outcome' = outcome,
      loadedSeq' = loadedSeq,
      lastErrorKind' = lastErrorKind,
    }
  }

  action writeDamaged = {
    nondet seq = oneOf(SEQ_IDS)
    all {
      canMutateDir(phase, attemptsInListing),
      files.get(seq) == "absent",
      mode' = mode,
      files' = files.set(seq, "damaged"),
      foreignCount' = foreignCount,
      phase' = phase,
      candidates' = candidates,
      attempts' = attempts,
      attemptsInListing' = attemptsInListing,
      relists' = relists,
      lastAttemptedSeq' = lastAttemptedSeq,
      remainingAttempts' = remainingAttempts,
      outcome' = outcome,
      loadedSeq' = loadedSeq,
      lastErrorKind' = lastErrorKind,
    }
  }

  action deleteSnapshot = {
    nondet seq = oneOf(SEQ_IDS)
    all {
      canMutateDir(phase, attemptsInListing),
      phase == "idle" or relists < MAX_RELISTS,
      files.get(seq) != "absent",
      mode' = mode,
      files' = files.set(seq, "absent"),
      foreignCount' = foreignCount,
      phase' = phase,
      candidates' = candidates,
      attempts' = attempts,
      attemptsInListing' = attemptsInListing,
      relists' = relists,
      lastAttemptedSeq' = lastAttemptedSeq,
      remainingAttempts' = remainingAttempts,
      outcome' = outcome,
      loadedSeq' = loadedSeq,
      lastErrorKind' = lastErrorKind,
    }
  }

  action addForeign = all {
    canMutateDir(phase, attemptsInListing),
    foreignCount < MAX_FOREIGN_FILES,
    mode' = mode,
    files' = files,
    foreignCount' = foreignCount + 1,
    phase' = phase,
    candidates' = candidates,
    attempts' = attempts,
    attemptsInListing' = attemptsInListing,
    relists' = relists,
    lastAttemptedSeq' = lastAttemptedSeq,
    remainingAttempts' = remainingAttempts,
    outcome' = outcome,
    loadedSeq' = loadedSeq,
    lastErrorKind' = lastErrorKind,
  }

  action removeForeign = all {
    canMutateDir(phase, attemptsInListing),
    foreignCount > 0,
    mode' = mode,
    files' = files,
    foreignCount' = foreignCount - 1,
    phase' = phase,
    candidates' = candidates,
    attempts' = attempts,
    attemptsInListing' = attemptsInListing,
    relists' = relists,
    lastAttemptedSeq' = lastAttemptedSeq,
    remainingAttempts' = remainingAttempts,
    outcome' = outcome,
    loadedSeq' = loadedSeq,
    lastErrorKind' = lastErrorKind,
  }

  action listMatching = {
    val listed = takeYoungest(matchingSeqs(files), effectiveLimit(mode, foreignCount))
    all {
      phase == "idle",
      mode' = mode,
      files' = files,
      foreignCount' = foreignCount,
      phase' = if (listed.length() == 0) "done" else "listed",
      candidates' = listed,
      attempts' = 0,
      attemptsInListing' = 0,
      relists' = 0,
      lastAttemptedSeq' = 0,
      remainingAttempts' = 0,
      outcome' = if (listed.length() == 0) "empty" else "none",
      loadedSeq' = 0,
      lastErrorKind' = "none",
    }
  }

  action relistMatching = {
    val fresh = takeYoungest(matchingSeqs(files), effectiveLimit(mode, foreignCount))
    all {
      phase == "relisting",
      mode' = mode,
      files' = files,
      foreignCount' = foreignCount,
      phase' = if (fresh.length() == 0) "done" else "listed",
      candidates' = fresh,
      attempts' = attempts,
      attemptsInListing' = 0,
      relists' = relists + 1,
      lastAttemptedSeq' = lastAttemptedSeq,
      remainingAttempts' = 0,
      outcome' = if (fresh.length() == 0) "empty" else "none",
      loadedSeq' = 0,
      lastErrorKind' = lastErrorKind,
    }
  }

  action attemptNext = {
    val md = candidates[candidates.length() - 1]
    val remaining = candidates.slice(0, candidates.length() - 1)
    val status = files.get(md)
    all {
      phase == "listed",
      candidates.length() > 0,
      mode' = mode,
      files' = files,
      foreignCount' = foreignCount,
      attempts' = attempts + 1,
      attemptsInListing' = attemptsInListing + 1,
      relists' = relists,
      lastAttemptedSeq' = md,
      if (status == "valid") all {
        phase' = "done",
        candidates' = [],
        remainingAttempts' = 0,
        outcome' = "loaded",
        loadedSeq' = md,
        lastErrorKind' = "none",
      } else if (status == "damaged") {
        if (mode == "failOnFirstDamaged" or remaining.length() == 0) all {
          phase' = "done",
          candidates' = [],
          remainingAttempts' = 0,
          outcome' = "failed",
          loadedSeq' = 0,
          lastErrorKind' = "damaged",
        } else all {
          phase' = "listed",
          candidates' = remaining,
          remainingAttempts' = remaining.length(),
          outcome' = "none",
          loadedSeq' = 0,
          lastErrorKind' = "damaged",
        }
      } else {
        // status == "absent" (deleted after listing -> NoSuchFileException)
        if (remaining.length() > 0) all {
          phase' = "listed",
          candidates' = remaining,
          remainingAttempts' = remaining.length(),
          outcome' = "none",
          loadedSeq' = 0,
          lastErrorKind' = "missing",
        } else if (mode == "neverRelist") all {
          phase' = "done",
          candidates' = [],
          remainingAttempts' = 0,
          outcome' = "failed",
          loadedSeq' = 0,
          lastErrorKind' = "missing",
        } else all {
          // Last attempted snapshot was deleted after listing: re-list directory.
          phase' = "relisting",
          candidates' = [],
          remainingAttempts' = 0,
          outcome' = "none",
          loadedSeq' = 0,
          lastErrorKind' = "missing",
        }
      }
    }
  }

  action resetLoad = all {
    phase == "done",
    mode' = mode,
    files' = files,
    foreignCount' = foreignCount,
    phase' = "idle",
    candidates' = [],
    attempts' = 0,
    attemptsInListing' = 0,
    relists' = 0,
    lastAttemptedSeq' = 0,
    remainingAttempts' = 0,
    outcome' = "none",
    loadedSeq' = 0,
    lastErrorKind' = "none",
  }

  action step = any {
    writeValid,
    writeDamaged,
    deleteSnapshot,
    addForeign,
    removeForeign,
    listMatching,
    relistMatching,
    attemptNext,
    resetLoad,
  }

  // `step` with extra guards only, so every walk is also a walk of `step`. Few files and deletions
  // only during a load make re-listings frequent, which random walks of `step` almost never reach.
  action relistStep = any {
    all {
      phase == "relisting" or (phase == "idle" and matchingSeqs(files).length() < 2),
      any { writeValid, writeDamaged },
    },
    all { phase == "listed", deleteSnapshot },
    listMatching,
    relistMatching,
    attemptNext,
    resetLoad,
  }

  val candidatesWithinBound =
    candidates.length() <= MAX_LOAD_ATTEMPTS and isStrictlyIncreasing(candidates)

  val foreignCountWithinBound =
    foreignCount >= 0 and foreignCount <= MAX_FOREIGN_FILES

  val relistsWithinBound =
    relists >= 0 and relists <= MAX_RELISTS

  val phaseConsistency = and {
    (phase == "idle") implies (
      candidates.length() == 0
        and outcome == "none"
        and loadedSeq == 0
        and attempts == 0
        and attemptsInListing == 0
        and relists == 0
        and remainingAttempts == 0
    ),
    (phase == "listed") implies (
      candidates.length() > 0
        and outcome == "none"
        and loadedSeq == 0
    ),
    (phase == "relisting") implies (
      candidates.length() == 0
        and outcome == "none"
        and loadedSeq == 0
        and lastErrorKind == "missing"
        and remainingAttempts == 0
        and relists < MAX_RELISTS
    ),
    (phase == "done") implies (
      candidates.length() == 0
        and outcome != "none"
        and remainingAttempts == 0
    ),
  }

  val outcomeConsistency = and {
    (outcome == "loaded") implies (phase == "done" and loadedSeq.in(SEQ_IDS) and attempts >= 1),
    (outcome == "empty") implies (phase == "done" and loadedSeq == 0),
    (outcome == "failed") implies (phase == "done" and loadedSeq == 0 and attempts >= 1 and lastErrorKind == "damaged"),
  }

  val invariant = and {
    candidatesWithinBound,
    foreignCountWithinBound,
    relistsWithinBound,
    phaseConsistency,
    outcomeConsistency,
  }

  // Deterministic unit runs covering positive behavior and all three mutants.
  action writeValidAt(seq: int): bool = all {
    canMutateDir(phase, attemptsInListing),
    files.get(seq) == "absent",
    mode' = mode,
    files' = files.set(seq, "valid"),
    foreignCount' = foreignCount,
    phase' = phase,
    candidates' = candidates,
    attempts' = attempts,
    attemptsInListing' = attemptsInListing,
    relists' = relists,
    lastAttemptedSeq' = lastAttemptedSeq,
    remainingAttempts' = remainingAttempts,
    outcome' = outcome,
    loadedSeq' = loadedSeq,
    lastErrorKind' = lastErrorKind,
  }

  action writeDamagedAt(seq: int): bool = all {
    canMutateDir(phase, attemptsInListing),
    files.get(seq) == "absent",
    mode' = mode,
    files' = files.set(seq, "damaged"),
    foreignCount' = foreignCount,
    phase' = phase,
    candidates' = candidates,
    attempts' = attempts,
    attemptsInListing' = attemptsInListing,
    relists' = relists,
    lastAttemptedSeq' = lastAttemptedSeq,
    remainingAttempts' = remainingAttempts,
    outcome' = outcome,
    loadedSeq' = loadedSeq,
    lastErrorKind' = lastErrorKind,
  }

  action deleteSnapshotAt(seq: int): bool = all {
    canMutateDir(phase, attemptsInListing),
    phase == "idle" or relists < MAX_RELISTS,
    files.get(seq) != "absent",
    mode' = mode,
    files' = files.set(seq, "absent"),
    foreignCount' = foreignCount,
    phase' = phase,
    candidates' = candidates,
    attempts' = attempts,
    attemptsInListing' = attemptsInListing,
    relists' = relists,
    lastAttemptedSeq' = lastAttemptedSeq,
    remainingAttempts' = remainingAttempts,
    outcome' = outcome,
    loadedSeq' = loadedSeq,
    lastErrorKind' = lastErrorKind,
  }

  run fallsBackPastDamagedSnapshotTest =
    init
      .then(writeValidAt(1))
      .then(writeDamagedAt(2))
      .then(listMatching)
      .then(attemptNext)
      .then(attemptNext)
      .expect(invariant and outcome == "loaded" and loadedSeq == 1 and attempts == 2 and relists == 0)

  run ignoresForeignFilesWhenCountingAttemptsTest =
    init
      .then(writeValidAt(1))
      .then(writeDamagedAt(2))
      .then(writeDamagedAt(3))
      .then(addForeign)
      .then(addForeign)
      .then(listMatching)
      .then(attemptNext)
      .then(attemptNext)
      .then(attemptNext)
      .expect(invariant and outcome == "loaded" and loadedSeq == 1 and attempts == 3 and relists == 0)

  run relistsOnlyWhenLastTriedWasDeletedTest =
    init
      .then(writeValidAt(1))
      .then(writeValidAt(2))
      .then(writeDamagedAt(3))
      .then(writeDamagedAt(4))
      .then(listMatching)
      // candidates = [2, 3, 4]
      .then(attemptNext) // 4 damaged -> [2, 3]
      .then(deleteSnapshotAt(2)) // delete last candidate after listing
      .then(attemptNext) // 3 damaged -> [2]
      .then(attemptNext) // 2 missing (last candidate!) -> relisting
      .expect(invariant and phase == "relisting" and lastErrorKind == "missing")
      .then(relistMatching) // fresh = [1, 3, 4]
      .expect(invariant and phase == "listed" and relists == 1 and candidates == [1, 3, 4])
      .then(attemptNext) // 4 damaged -> [1, 3]
      .then(attemptNext) // 3 damaged -> [1]
      .then(attemptNext) // 1 valid -> loaded(1)
      .expect(invariant and outcome == "loaded" and loadedSeq == 1 and relists == 1)

  run doesNotRelistWhenEarlierDeletedButLastDamagedTest =
    init
      .then(writeDamagedAt(1))
      .then(writeValidAt(2))
      .then(writeDamagedAt(3))
      .then(listMatching)
      // candidates = [1, 2, 3]
      .then(attemptNext) // 3 damaged -> [1, 2]
      .then(deleteSnapshotAt(2)) // delete middle candidate, not last
      .then(attemptNext) // 2 missing, remaining = [1] -> no re-list
      .then(attemptNext) // 1 damaged, remaining = [] -> failed without re-list
      .expect(invariant and outcome == "failed" and relists == 0 and lastErrorKind == "damaged")

  run relistPicksUpNewlyAddedSnapshotTest =
    init
      .then(writeValidAt(1))
      .then(writeDamagedAt(2))
      .then(listMatching)
      .then(attemptNext) // 2 damaged -> [1]
      .then(deleteSnapshotAt(1))
      .then(writeValidAt(4))
      .then(attemptNext) // 1 missing (last candidate) -> relisting
      .then(relistMatching) // fresh = [2, 4]
      .then(attemptNext) // 4 valid -> loaded(4)
      .expect(invariant and outcome == "loaded" and loadedSeq == 4 and relists == 1)

  run failOnFirstDamagedMutantFailsEarlyTest =
    initFailOnFirstDamaged
      .then(writeValidAt(1))
      .then(writeDamagedAt(2))
      .then(listMatching)
      .then(attemptNext)
      .expect(phase == "done" and outcome == "failed" and remainingAttempts == 0)

  run countForeignAsAttemptMutantDropsOlderSnapshotTest =
    initCountForeignAsAttempt
      .then(writeValidAt(1))
      .then(writeDamagedAt(2))
      .then(writeDamagedAt(3))
      .then(addForeign)
      .then(listMatching)
      .then(attemptNext)
      .expect(remainingAttempts == 1)
      .then(attemptNext)
      .expect(phase == "done" and outcome == "failed")

  run neverRelistMutantFailsOnMissingLastSnapshotTest =
    initNeverRelist
      .then(writeValidAt(1))
      .then(writeDamagedAt(2))
      .then(listMatching)
      .then(attemptNext)
      .then(deleteSnapshotAt(1))
      .then(attemptNext)
      .expect(phase == "done" and outcome == "failed" and lastErrorKind == "missing" and not(invariant))
}
