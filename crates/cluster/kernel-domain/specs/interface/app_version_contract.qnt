// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// The version of an application, which a member carries: which texts are versions, and how two of
// them compare. Every text of the model stands in `VersionSpec`, or is refused there.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: actor/src/main/scala/org/apache/pekko/util/Version.scala:56-154, actor/src/main/scala/org/apache/pekko/util/Version.scala:156-188
// spec: actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:23-103
// Differences: none.
module app_version_contract {
  // The count of commits is the fourth number after three numbers, and the third one after two.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Version.scala:105-152
  pure val PARTS: str -> Parts = Map(
    "1" -> version(1, 0, 0, 0, 0),
    "1.0" -> version(1, 0, 0, 0, 0),
    "1.0.0" -> version(1, 0, 0, 0, 0),
    "1.2" -> version(1, 2, 0, 0, 0),
    "1.2.0" -> version(1, 2, 0, 0, 0),
    "1.2.1" -> version(1, 2, 1, 0, 0),
    "1.2.3" -> version(1, 2, 3, 0, 0),
    "3.2.1" -> version(3, 2, 1, 0, 0),
    "1.2-M1" -> version(1, 2, 0, 0, 11),
    "1.2.0-M1" -> version(1, 2, 0, 0, 11),
    "1.2.3-M1" -> version(1, 2, 3, 0, 11),
    "1.2.3-M2" -> version(1, 2, 3, 0, 12),
    "1.0.11" -> version(1, 0, 11, 0, 0),
    "1.0.10+3-1234abcd" -> version(1, 0, 10, 3, 3),
    "1.0.10+10-1234abcd" -> version(1, 0, 10, 10, 3),
    "1.0.10-10-1234abcd" -> version(1, 0, 10, 10, 3),
    "1.2+3-1234abcd" -> version(1, 2, 3, 0, 3),
    "0.0.0+3-2234abcd" -> version(0, 0, 0, 3, 6),
    "0.0.0+4-1234abcd" -> version(0, 0, 0, 4, 3),
    "1.0.10+3a-1234abcd" -> version(1, 0, 10, 0, 9),
    "1.0.10+3b-1234abcd" -> version(1, 0, 10, 0, 10),
    "02-foo" -> version(0, 0, 0, 0, 1),
    "1-foo" -> version(0, 0, 0, 0, 2),
    "2020-08-30" -> version(0, 0, 0, 0, 4),
    "2020-09-07" -> version(0, 0, 0, 0, 5),
    "2a" -> version(0, 0, 0, 0, 7),
    "2b" -> version(0, 0, 0, 0, 8),
    "bar" -> version(0, 0, 0, 0, 13),
    "foo" -> version(0, 0, 0, 0, 14)
  )

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:33
  pure val TOO_MANY_PARTS = Set("1.2.3.1")

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:68-75
  pure val NOT_NUMBERS = Set("1.x.3", "1.2x.3", "1.2.x", "1.2.3x", "x.3", "1.x", "1.2x")

  // fraktor-added: above every number of the model, so that the numbers can be read as the digits of one.
  pure val BASE = 100

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Version.scala:50-51
  type Parts = { first: int, second: int, third: int, fourth: int, rest: int }

  // fraktor-added: how two versions compare.
  type Place = Older | Same | Newer

  // fraktor-added: what the last call answered.
  type Answer = NotAsked | Accepted | PartsRefused | NumberRefused | Compared(Place)

  // fraktor-added: the versions of the last call and its answer. A call with one text has it on both sides.
  type State = { left: str, right: str, answer: Answer }

  // fraktor-added: the call that a replay makes. A mutant makes the same call and expects another answer.
  type Action =
    | Init
    | Parse({ text: str })
    | Compare({ left: str, right: str })
    | MutantQualifierIsNewer({ left: str, right: str })
    | MutantCommitsAsText({ left: str, right: str })
    | MutantFourPartsAccepted({ text: str })

  // fraktor-added: the one state variable.
  var state: State

  // fraktor-added: names the call for the replay.
  var lastAction: Action

  // fraktor-added: nothing has been asked.
  pure val initial: State = { left: "1", right: "1", answer: NotAsked }

  // fraktor-added: the numbers of a text and the place of what follows them among all such texts, or 0 without one.
  pure def version(first: int, second: int, third: int, fourth: int, rest: int): Parts =
    { first: first, second: second, third: third, fourth: fourth, rest: rest }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Version.scala:162-181
  pure def place(gap: int): Place =
    if (gap < 0) Older else if (gap > 0) Newer else Same

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Version.scala:156-183
  pure def compared(a: Parts, b: Parts): Place =
    if (a.first != b.first) place(a.first - b.first)
    else if (a.second != b.second) place(a.second - b.second)
    else if (a.third != b.third) place(a.third - b.third)
    else if (a.fourth != b.fourth) place(a.fourth - b.fourth)
    else if (a.rest == 0 and b.rest != 0) Newer
    else if (b.rest == 0 and a.rest != 0) Older
    else place(a.rest - b.rest)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Version.scala:105-152
  pure def parsed(text: str): Answer =
    if (TOO_MANY_PARTS.contains(text)) PartsRefused
    else if (NOT_NUMBERS.contains(text)) NumberRefused
    else Accepted

  // fraktor-added: the four numbers of a version as one.
  pure def weight(p: Parts): int =
    ((p.first * BASE + p.second) * BASE + p.third) * BASE + p.fourth

  // fraktor-added: nothing has been asked.
  action init: bool = all { state' = initial, lastAction' = Init }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Version.scala:56-154
  action parse(text: str): bool = all {
    state' = { left: text, right: text, answer: parsed(text) },
    lastAction' = Parse({ text: text }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor/src/main/scala/org/apache/pekko/util/Version.scala:156-183
  action compare(left: str, right: str): bool = all {
    state' = { left: left, right: right, answer: Compared(compared(PARTS.get(left), PARTS.get(right))) },
    lastAction' = Compare({ left: left, right: right }),
  }

  // fraktor-added: next-state relation of the model.
  action step: bool = {
    nondet left = PARTS.keys().oneOf()
    nondet right = PARTS.keys().oneOf()
    nondet text = PARTS.keys().union(TOO_MANY_PARTS).union(NOT_NUMBERS).oneOf()
    any { parse(text), compare(left, right) }
  }

  // fraktor-added: negative control, a milestone that counts as newer than its release.
  action mutantQualifierIsNewer: bool = all {
    state' = { left: "1.2.0-M1", right: "1.2.0", answer: Compared(Newer) },
    lastAction' = MutantQualifierIsNewer({ left: "1.2.0-M1", right: "1.2.0" }),
  }

  // fraktor-added: negative control, numbers of commits that compare as text.
  action mutantCommitsAsText: bool = all {
    state' = { left: "1.0.10+3-1234abcd", right: "1.0.10+10-1234abcd", answer: Compared(Newer) },
    lastAction' = MutantCommitsAsText({ left: "1.0.10+3-1234abcd", right: "1.0.10+10-1234abcd" }),
  }

  // fraktor-added: negative control, a version with four parts.
  action mutantFourPartsAccepted: bool = all {
    state' = { left: "1.2.3.1", right: "1.2.3.1", answer: Accepted },
    lastAction' = MutantFourPartsAccepted({ text: "1.2.3.1" }),
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:24-103
  val numbersDecideBeforeText: bool = match state.answer {
    | Compared(answer) => {
        val a = PARTS.get(state.left)
        val b = PARTS.get(state.right)
        and {
          weight(a) < weight(b) implies answer == Older,
          weight(a) > weight(b) implies answer == Newer,
          weight(a) == weight(b) and a.rest == b.rest implies answer == Same,
          weight(a) == weight(b) and a.rest == 0 and b.rest > 0 implies answer == Newer,
          weight(a) == weight(b) and a.rest > 0 and b.rest == 0 implies answer == Older,
          weight(a) == weight(b) and a.rest > 0 and b.rest > a.rest implies answer == Older,
          weight(a) == weight(b) and b.rest > 0 and a.rest > b.rest implies answer == Newer,
        }
      }
    | _ => true
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:33-75
  val onlyVersionsAreAccepted: bool = match state.answer {
    | Accepted => PARTS.keys().contains(state.left)
    | PartsRefused => TOO_MANY_PARTS.contains(state.left)
    | NumberRefused => NOT_NUMBERS.contains(state.left)
    | _ => true
  }

  // fraktor-added: everything that a caller can rely on.
  val invariant: bool = numbersDecideBeforeText and onlyVersionsAreAccepted

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:33-75
  run refusedTextsTest = init
    .then(parse("1.2.3")).expect(state.answer == Accepted and invariant)
    .then(parse("1.2.3.1")).expect(state.answer == PartsRefused and invariant)
    .then(parse("1.x.3")).expect(state.answer == NumberRefused and invariant)
    .then(parse("1.2x")).expect(state.answer == NumberRefused and invariant)
    .then(parse("foo")).expect(state.answer == Accepted and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:36-50
  run numbersTest = init
    .then(compare("1.2", "1.2.0")).expect(state.answer == Compared(Same) and invariant)
    .then(compare("1", "1.0.0")).expect(state.answer == Compared(Same) and invariant)
    .then(compare("3.2.1", "1.2.3")).expect(state.answer == Compared(Newer) and invariant)
    .then(compare("1.2", "1.2.1")).expect(state.answer == Compared(Older) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:56-65
  run qualifiersTest = init
    .then(compare("1.2.0-M1", "1.2-M1")).expect(state.answer == Compared(Same) and invariant)
    .then(compare("1.2-M1", "1.2.0")).expect(state.answer == Compared(Older) and invariant)
    .then(compare("1.2.0", "1.2.0-M1")).expect(state.answer == Compared(Newer) and invariant)
    .then(compare("1.2.3-M2", "1.2.3-M1")).expect(state.answer == Compared(Newer) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:78-92
  run commitsTest = init
    .then(compare("1.0.10+3-1234abcd", "1.0.11")).expect(state.answer == Compared(Older) and invariant)
    .then(compare("1.2+3-1234abcd", "1.2.1")).expect(state.answer == Compared(Newer) and invariant)
    .then(compare("1.0.10+3-1234abcd", "1.0.10+10-1234abcd")).expect(state.answer == Compared(Older) and invariant)
    .then(compare("0.0.0+3-2234abcd", "0.0.0+4-1234abcd")).expect(state.answer == Compared(Older) and invariant)
    .then(compare("1.0.10+3a-1234abcd", "1.0.10+3b-1234abcd")).expect(state.answer == Compared(Older) and invariant)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f actor-tests/src/test/scala/org/apache/pekko/util/VersionSpec.scala:95-103
  run withoutDigitsTest = init
    .then(compare("foo", "1.2.3")).expect(state.answer == Compared(Older) and invariant)
    .then(compare("foo", "bar")).expect(state.answer == Compared(Newer) and invariant)
    .then(compare("1-foo", "02-foo")).expect(state.answer == Compared(Newer) and invariant)
    .then(compare("2020-09-07", "2020-08-30")).expect(state.answer == Compared(Newer) and invariant)

  // fraktor-added: this negative control breaks the contract.
  run mutantQualifierIsNewerTest = init.then(mutantQualifierIsNewer).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantCommitsAsTextTest = init.then(mutantCommitsAsText).expect(not(invariant))

  // fraktor-added: this negative control breaks the contract.
  run mutantFourPartsAcceptedTest = init.then(mutantFourPartsAccepted).expect(not(invariant))
}
