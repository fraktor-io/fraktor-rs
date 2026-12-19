// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_subscriptions {
  // Two local watchers share A. The first also watches B on another peer.
  var firstA: bool
  var secondA: bool
  var firstB: bool
  var publishing: bool
  var published: bool
  var pending: int
  var output: str

  action init = all {
    firstA' = false, secondA' = false, firstB' = false,
    publishing' = false, published' = false, pending' = 0, output' = "none"
  }

  action change(pair: str, add: bool): bool = all {
    not(publishing),
    firstA' = if (pair == "a1") add else firstA,
    secondA' = if (pair == "a2") add else secondA,
    firstB' = if (pair == "b1") add else firstB,
    publishing' = false, pending' = 0,
    published' = (published and (pair == "b1" or add or (if (pair == "a1") secondA else firstA))),
    output' = if (pair == "b1")
      (if (firstB == add) "none" else if (add) "watchB" else "unwatchB")
    else if (add and not(firstA or secondA)) "watchA"
    else if (not(add) and (if (pair == "a1") firstA and not(secondA) else secondA and not(firstA))) "unwatchA"
    else "none"
  }

  // RemoteDeathWatch completes publication synchronously. Exercise the underlying
  // RemoteWatcher directly while its AddressTerminated publication is open.
  action publication(active: bool, count: int, result: str): bool = all {
    firstA' = firstA, secondA' = secondA, firstB' = firstB,
    published' = true, publishing' = active, pending' = count, output' = result
  }
  action publish = all { firstA, not(published), publication(true, 0, "publishA") }
  action deferWatch = all { publishing, pending == 0, publication(true, 1, "none") }
  action deferUnwatch = all { publishing, pending == 1, publication(true, 2, "none") }
  action finish = all { pending == 2, publication(false, 0, "watchBThenUnwatchA") }

  action step = any {
    change("a1", true), change("a1", false), change("a2", true), change("a2", false),
    change("b1", true), change("b1", false), publish, deferWatch, deferUnwatch, finish
  }

  val subscriptionEffects = all {
    output == "watchA" implies (firstA != secondA),
    output == "unwatchA" implies not(firstA or secondA),
    output == "watchB" implies firstB,
    output == "unwatchB" implies not(firstB)
  }
  val serialized = all {
    pending >= 0, pending <= 2, pending > 0 implies publishing,
    publishing implies (published and firstA and (output == "none" or output == "publishA")),
    output == "watchBThenUnwatchA" implies (published and not(publishing) and pending == 0)
  }
  val invariant = subscriptionEffects and serialized

  run sharedTest = init.then(change("a1", true)).then(change("a1", true))
    .then(change("a2", true)).expect(output == "none")
    .then(change("b1", true)).then(change("a1", false)).expect(output == "none")
    .then(change("a1", false)).then(change("a2", false)).expect(output == "unwatchA")
    .then(change("b1", false)).then(change("b1", false)).then(change("a2", true))
    .expect(output == "watchA" and secondA and not(firstA or firstB))

  run deferredTest = init.then(change("a1", true)).then(publish)
    .then(deferWatch).then(deferUnwatch).then(finish)
    .expect(output == "watchBThenUnwatchA" and pending == 0 and firstA and not(firstB))
    .then(change("b1", true)).then(change("a1", false))
    .expect(firstB and not(firstA) and output == "unwatchA")
}
