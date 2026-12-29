// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
// spec-version: 0.2.0
//
// Message equality after expectMsgAnyOf and expectMsgAllOf receive their inputs.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:599-604, testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:648-665
// spec: testkit/src/test/java/org/apache/pekko/testkit/javadsl/TestKitApiTest.java:158-161
// Differences: none.
//
// Each observation uses a single message for any-of and a fresh batch of
// expected.size messages for all-of. The contract starts after receipt.
module message_match_contract {
  // fraktor-added: equal-length batches cover permutations, one-sided misses and different multiplicities.
  pure val BATCHES = Set(["a", "a", "a"], ["a", "a", "b"], ["b", "b", "a"], ["b", "b", "b"])

  // fraktor-added: alternative rules for the three replay controls.
  type Rule = Membership | AcceptAny | IgnoreMissing | IgnoreUnexpected

  // fraktor-added: arguments and verdicts for two independent expectations.
  type State = { expected: List[str], single: str, received: List[str], anyMatched: bool, allMatched: bool }

  // fraktor-added: one observation.
  var state: State

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:602
  pure def anyOf(xs: List[str], m: str): bool = xs.indices().exists(i => xs[i] == m)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:661-662
  pure def unmatched(xs: List[str], ys: List[str]): List[str] = xs.select(x => not(anyOf(ys, x)))

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:648-656
  pure def allOf(xs: List[str], ys: List[str]): bool = unmatched(xs, ys) == [] and unmatched(ys, xs) == []

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:599-665
  pure def observation(xs: List[str], m: str, ys: List[str]): State =
    { expected: xs, single: m, received: ys, anyMatched: anyOf(xs, m), allMatched: allOf(xs, ys) }

  // fraktor-added: no candidates match a single message, and two empty batches agree.
  action init: bool = state' = observation([], "a", [])

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:599-665
  action check(xs: List[str], m: str, ys: List[str]): bool =
    state' = observation(xs, m, ys)

  // fraktor-added: choose both receipts independently of the expected batch.
  action sample(rule: Rule): bool = {
    nondet wants = BATCHES.oneOf()
    nondet message = Set("a", "b").oneOf()
    nondet arrivals = BATCHES.oneOf()
    val observed = observation(wants, message, arrivals)
    state' = match rule {
      | Membership => observed
      | AcceptAny => { ...observed, anyMatched: true }
      | IgnoreMissing => { ...observed, allMatched: unmatched(arrivals, wants) == [] }
      | IgnoreUnexpected => { ...observed, allMatched: unmatched(wants, arrivals) == [] }
    }
  }

  // fraktor-added: normal observations use both directions of membership.
  action step: bool = sample(Membership)

  // fraktor-added: accept even a message outside the candidates.
  action mutantAny: bool = sample(AcceptAny)

  // fraktor-added: check only received messages.
  action mutantMissing: bool = sample(IgnoreMissing)

  // fraktor-added: check only expected entries.
  action mutantUnexpected: bool = sample(IgnoreUnexpected)

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:591-638
  val invariant: bool = {
    val wanted = state.expected.indices().map(i => state.expected[i])
    val seen = state.received.indices().map(i => state.received[i])
    and {
      state.anyMatched == wanted.contains(state.single),
      state.allMatched == (wanted == seen),
    }
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f testkit/src/main/scala/org/apache/pekko/testkit/TestKit.scala:634-638
  run membershipTest = init.expect(invariant)
    .then(check(["a", "a", "b"], "b", ["b", "b", "a"])).expect(invariant and state.anyMatched and state.allMatched)
    .then(check(["a", "a"], "b", ["a", "b"])).expect(invariant and not(state.anyMatched) and not(state.allMatched))
    .then(check(["a", "b"], "a", ["a", "a"])).expect(invariant and state.anyMatched and not(state.allMatched))
}
