// SPDX-License-Identifier: Apache-2.0
// spec-kind: interface

// Which stream a message to a remote actor takes, and how large it may be there.
//
// Pekko v2.0.0, remote/src/test/scala/org/apache/pekko/remote/artery/LargeMessagesStreamSpec.scala:
// - "not affect regular communication" (:52-70): a regular recipient uses an ordinary queue.
// - "pass small regular messages over the large-message stream" (:72-93): the recipient decides,
//   not the size of the message.
// - "accept wildcard suffixes in actor path" (:95-115).
// - "allow for normal communication while simultaneously sending large messages" (:117-162): the
//   queues are independent, and a message of 2000000 bytes arrives.
//
// Pekko v2.0.0, remote/src/main/scala/org/apache/pekko/remote/artery:
// - `selectQueue` (Association.scala:478-514) looks the path of the recipient up in the large
//   message destinations (:491).
// - The stream ids 2 and 3 (ArteryTransport.scala:1036-1037), each with buffers of its own size
//   (`largeEnvelopeBufferPool` :816, `envelopeBufferPool` :821).
// - A message that does not fit the buffer of its stream is discarded, and the stream goes on
//   (Codecs.scala:185-199).
//
// Left out: the priority destinations and the lanes, the bytes of the header, and full queues.
module remote_large_message_stream_contract {
  type State = {
    // The stream that the last message took, 0 before the first one, and whether it fitted there.
    stream: int,
    accepted: bool,
    ordinary: int,
    large: int,
  }

  pure val ORDINARY = 2
  pure val LARGE = 3
  // `maximum-frame-size` and `maximum-large-frame-size` of reference.conf.
  pure val ORDINARY_LIMIT = 262144
  pure val LARGE_LIMIT = 2097152
  // `/user/large1` is a large message destination by name, `/user/largeWildcard123` by a wildcard.
  pure val LARGE_PATHS = Set("/user/large1", "/user/largeWildcard123")
  pure val PATHS = LARGE_PATHS.union(Set("/user/regular"))
  pure val SIZES = Set(0, 262144, 262145, 2000000, 2097152, 2097153)
  pure val MOST = 3

  pure def streamOf(path: str): int = if (path.in(LARGE_PATHS)) LARGE else ORDINARY
  pure def limitOf(stream: int): int = if (stream == LARGE) LARGE_LIMIT else ORDINARY_LIMIT

  var s: State
  // The last message, for the invariants.
  var last: { path: str, bytes: int }
  // The rule that the replayed walks of a negative control break; "none" otherwise.
  var mutant: str

  action initWith(broken: str): bool = all {
    s' = { stream: 0, accepted: false, ordinary: 0, large: 0 },
    last' = { path: "", bytes: 0 },
    mutant' = broken,
  }

  action init = initWith("none")
  action initSizeDecides = initWith("sizeDecides")
  action initNoWildcards = initWith("noWildcards")
  action initSharedLimit = initWith("sharedLimit")

  action send(path: str, bytes: int): bool = {
    val stream =
      if (mutant == "sizeDecides") (if (bytes > ORDINARY_LIMIT) LARGE else ORDINARY)
      else if (mutant == "noWildcards" and path == "/user/largeWildcard123") ORDINARY
      else streamOf(path)
    val limit = if (mutant == "sharedLimit") LARGE_LIMIT else limitOf(stream)
    val fits = bytes <= limit
    all {
      s.ordinary < MOST,
      s.large < MOST,
      s' = {
        stream: stream, accepted: fits,
        ordinary: if (fits and stream == ORDINARY) s.ordinary + 1 else s.ordinary,
        large: if (fits and stream == LARGE) s.large + 1 else s.large,
      },
      last' = { path: path, bytes: bytes },
      mutant' = mutant,
    }
  }

  // The stream takes the oldest message of its queue.
  action takeOrdinary: bool = all {
    s.ordinary > 0,
    s' = { ...s, ordinary: s.ordinary - 1 },
    last' = last,
    mutant' = mutant,
  }

  action takeLarge: bool = all {
    s.large > 0,
    s' = { ...s, large: s.large - 1 },
    last' = last,
    mutant' = mutant,
  }

  action step = {
    nondet path = PATHS.oneOf()
    nondet bytes = SIZES.oneOf()
    any { send(path, bytes), takeOrdinary, takeLarge }
  }

  val largeDestinationsUseTheLargeStream = s.stream != 0 implies (s.stream == LARGE iff last.path.in(LARGE_PATHS))
  val everythingAcceptedFits = s.accepted implies last.bytes <= limitOf(s.stream)
  val queuesAreCounted = s.ordinary >= 0 and s.large >= 0

  val invariant = and { largeDestinationsUseTheLargeStream, everythingAcceptedFits, queuesAreCounted }

  run smallMessageToALargeDestinationTest =
    init.then(send("/user/large1", 0)).expect(and { s.stream == LARGE, s.accepted, s.large == 1, invariant })

  run wildcardDestinationTest =
    init.then(send("/user/largeWildcard123", 2000000)).expect(and { s.stream == LARGE, s.accepted, invariant })

  run regularTrafficGoesOnTest =
    init.then(send("/user/large1", 2000000)).then(send("/user/regular", 0)).then(send("/user/regular", 0))
      .then(takeOrdinary).then(takeOrdinary)
      .expect(and { s.ordinary == 0, s.large == 1, invariant })

  run oversizedMessageIsDiscardedTest =
    init.then(send("/user/regular", 2000000)).expect(and { not(s.accepted), s.ordinary == 0, invariant })
      .then(send("/user/regular", 262144)).expect(and { s.accepted, s.ordinary == 1, invariant })
}
