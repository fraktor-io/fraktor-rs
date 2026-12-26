// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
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

// What the TLS stage promises to its user and to the peer about the end of a session: accepted plaintext
// leaves before the outbound side closes, the `close_notify` of the peer ends the session, the cancel that is
// not ignored closes the outbound side, the stage then waits for the peer
// without a word to the user, and the buffers go back once.
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:246-261, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:330-373, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:398-434, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:447-476, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:540-544, stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:771-823
// spec: stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:570-586, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageIsolatedSpec.scala:835-847, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsGraphStageCancellationSpec.scala:317-327, stream-tests/src/test/scala/org/apache/pekko/stream/io/TlsTransportOutputCancelSpec.scala:396-436
// Differences: none.
module io_tls_rules {
  // fraktor-added: the promises that are broken, kept once they are, and the number of the releases.
  type Contract = {
    // The outbound side closed before accepted plaintext was wrapped.
    lostPlaintext: bool,
    // The session went on after the `close_notify` of the peer.
    outlivedPeer: bool,
    // A cancel that the closing mode does not ignore left the outbound side open.
    ignoredCancel: bool,
    // The stage let go of the transport while the peer could still send its `close_notify`.
    leftPeer: bool,
    // The `close_notify` of the stage is flushed.
    sentClose: bool,
    // The user got plaintext or a truncation from behind that flush.
    spokeAfterClose: bool,
    releases: int,
  }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:109-124
  pure val initial: Contract = {
    lostPlaintext: false,
    outlivedPeer: false,
    ignoredCancel: false,
    leftPeer: false,
    sentClose: false,
    spokeAfterClose: false,
    releases: 0,
  }

  // The outbound side closes with `accepted` elements that are not wrapped.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:363-372
  pure def outboundCloses(c: Contract, accepted: int): Contract =
    { ...c, lostPlaintext: c.lostPlaintext or accepted > 0 }

  // The `close_notify` of the peer is read. `ends`: the session ends, at once or behind a flush or a drain.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:540-544
  pure def peerCloses(c: Contract, ends: bool): Contract = { ...c, outlivedPeer: c.outlivedPeer or not(ends) }

  // The plaintext output cancels. `obeyed`: the outbound side closes, drains first, or may ignore the cancel.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:359-373
  pure def userCancels(c: Contract, obeyed: bool): Contract = { ...c, ignoredCancel: c.ignoredCancel or not(obeyed) }

  // The stage lets go of the transport. `peerGone`: nothing more is to come from the peer.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:463-466
  pure def leaves(c: Contract, peerGone: bool): Contract = { ...c, leftPeer: c.leftPeer or not(peerGone) }

  // The `close_notify` of the stage is flushed.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:463-466
  pure def sendsClose(c: Contract): Contract = { ...c, sentClose: true }

  // The user gets plaintext or the report of a truncation. The wait for the peer discards both.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:250-254
  pure def speaks(c: Contract): Contract = { ...c, spokeAfterClose: c.spokeAfterClose or c.sentClose }

  // The transport buffers go back.
  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/TlsGraphStage.scala:791-823
  pure def releases(c: Contract): Contract = { ...c, releases: c.releases + 1 }

  // fraktor-added: every promise is kept.
  pure def contractHolds(c: Contract): bool = and {
    not(c.lostPlaintext),
    not(c.outlivedPeer),
    not(c.ignoredCancel),
    not(c.leftPeer),
    not(c.spokeAfterClose),
    c.releases <= 1,
  }
}
