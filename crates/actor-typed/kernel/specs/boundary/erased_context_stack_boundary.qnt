// spec-kind: boundary
// A live child runs its deferred setup before it handles messages, reporting
// its starting Behavior<u8> at depth zero. During delivery each interceptor
// exposes its own input type and regains that view when its target returns.
//
// Pekko v2.0.0 has no counterpart for these views. The JVM erases the message
// type, so InterceptorImpl.scala:58-79 casts one context for every nested
// behavior.
module erased_context_stack {
  var depth: int
  var current: str

  action init = all { depth' = 0, current' = "Byte" }
  action receiveRoot = all { current == "Byte", depth' = 0, current' = "Byte" }
  action enterMiddle = all { current == "Byte", depth' = depth + 1, current' = "Word" }
  action enterLeaf = all { current == "Word", depth' = depth + 1, current' = "DoubleWord" }
  action returnMiddle = all { depth == 2, depth' = depth - 1, current' = "Word" }
  action returnRoot = all { current == "Word", depth' = depth - 1, current' = "Byte" }

  action step = any { receiveRoot, enterMiddle, enterLeaf, returnMiddle, returnRoot }

  val invariant = or {
    depth == 0 and current == "Byte",
    depth == 1 and current == "Word",
    depth == 2 and current == "DoubleWord",
  }

  run nestedDeliveryTest = init.then(receiveRoot).then(enterMiddle).then(enterLeaf)
    .then(returnMiddle).then(returnRoot).expect(invariant)
}
