// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// Pekko v2.0.0 InteractionPatternsSpec.scala:366-459.
// Start two requests together. A bounded caller wait leaves the child live.
// A stopped child cannot process a queued reply. There is no deferred callback
// or shared resource whose release depends on the child's destructor.
module classic_per_session_child_example {
  type Session = { keys: bool, wallet: bool, done: bool }
  var alice: Session
  var bobby: Session

  pure val empty = { keys: false, wallet: false, done: false }
  action init = all { alice' = empty, bobby' = empty }

  pure def collect(s: Session, kind: str): Session = {
    val hasKeys = s.keys or kind == "keys"
    val wallet = s.wallet or kind == "wallet"
    if (s.done) s else { keys: hasKeys, wallet: wallet, done: hasKeys and wallet }
  }

  action deliver(person: str, kind: str): bool = all {
    alice' = if (person == "Alice") collect(alice, kind) else alice,
    bobby' = if (person == "Bobby") collect(bobby, kind) else bobby,
  }

  action waitForAlice = all { not(alice.done), alice' = alice, bobby' = bobby }
  action step = any {
    deliver("Alice", "keys"), deliver("Alice", "wallet"),
    deliver("Bobby", "keys"), deliver("Bobby", "wallet"), waitForAlice,
  }

  pure def complete(s: Session): bool = s.done == (s.keys and s.wallet)
  val bothRequired = complete(alice) and complete(bobby)
  val invariant = bothRequired

  run interleavedTest = init.then(deliver("Alice", "keys")).then(deliver("Bobby", "wallet"))
    .then(waitForAlice).then(deliver("Bobby", "keys")).then(deliver("Alice", "wallet"))
    .expect(alice.done and bobby.done)
  run duplicateTest = init.then(deliver("Alice", "wallet")).then(deliver("Alice", "wallet"))
    .then(deliver("Alice", "keys")).then(deliver("Alice", "keys"))
    .expect(alice.done and not(bobby.done))
}
