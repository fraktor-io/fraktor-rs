// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface
module remote_inbound_deserialization {
  // Each observation covers one input chunk. Unknown compressed manifests are
  // dropped before deserialization (Codecs.scala:462-489,671-711).
  type Call = { serializer: int, manifest: str, bytes: List[int] }
  type Observation = { calls: List[Call], dropped: List[str], delivered: List[str] }
  var observation: Observation

  pure val valid = { serializer: 99, manifest: "s", bytes: List(65, 66) }
  pure val invalid = { ...valid, bytes: List(255) }
  pure val nextRequest = { ...valid, bytes: List(67) }

  action init = observation' = { calls: List(), dropped: List(), delivered: List() }
  action receive(request: Call, messages: List[str]): bool = {
    val accepted = request.serializer == 99 and request.manifest == "s" and request.bytes != List(255)
    observation' = {
      calls: List(request),
      dropped: if (accepted) List() else List("payload"),
      delivered: messages,
    }
  }
  action unadmitted = observation' = { calls: List(), dropped: List(), delivered: List() }
  action first = receive(valid, List("AB"))
  action invalidBytes = receive(invalid, List())
  action unknownId = receive({ ...valid, serializer: 100 }, List())
  action unknownManifest = receive({ ...valid, manifest: "other" }, List())
  action nextMessage = receive(nextRequest, List("C"))

  // Version 1 for this peer maps index 1 to "s". Index 0 names another manifest.
  action compressed(version: int, index: int): bool =
    if (version == 1 and index == 1) receive(valid, List("AB"))
    else if (version == 1 and index == 0) unknownManifest
    else observation' = { calls: List(), dropped: List("manifest"), delivered: List() }

  action recoverInChunk = observation' = {
    calls: List(invalid, nextRequest), dropped: List("payload"), delivered: List("C"),
  }

  action step = any {
    first, invalidBytes, unknownId, unknownManifest, nextMessage, recoverInChunk,
    unadmitted, compressed(1, 0), compressed(1, 1), compressed(1, 2), compressed(2, 1), compressed(255, 1),
  }

  val singleDelivery = observation.delivered.length() <= 1
  val rejectsUndecodable =
    observation.delivered.length() + observation.dropped.select(reason => reason == "payload").length()
      == observation.calls.length()
  val invariant = singleDelivery and rejectsUndecodable

  run inboundDeliveryTest = init.then(first).then(invalidBytes).then(nextMessage)
    .then(unknownId).then(unknownManifest).then(recoverInChunk).expect(invariant)
  run compressedDeliveryTest = init.then(compressed(1, 1)).then(compressed(1, 0))
    .then(compressed(1, 2))
    .then(compressed(2, 1)).then(compressed(255, 1))
    .then(unadmitted).then(compressed(1, 1)).expect(invariant)

  action duplicate = receive(valid, List("AB", "AB"))
  action dispatchFailed = receive(invalid, List("AB"))
  run duplicateTest = init.then(duplicate).expect(not(singleDelivery))
  run dispatchFailedTest = init.then(first).then(dispatchFailed).expect(not(rejectsUndecodable))
}
