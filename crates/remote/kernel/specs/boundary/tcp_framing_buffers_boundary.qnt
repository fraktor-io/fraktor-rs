// SPDX-License-Identifier: Apache-2.0
// spec-kind: boundary
// spec-version: 0.2.0
//
// What the framing stage of a connection promises about the bytes that it buffers: a frame
// has its own bytes and no others, no input is lost behind a frame, and a stage that has
// ended holds nothing (`../impl/tcp_framing_buffers_impl.qnt`, #3165).
//
// Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f
// impl: remote/src/main/scala/org/apache/pekko/remote/artery/tcp/TcpFraming.scala:114-143, stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:61-149
// spec: remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala:97-111, remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala:154-157
// Differences: none.
module tcp_framing_buffers_rules {
  // fraktor-added: the frames that came out, and a flag for each broken promise.
  type Contract = { delivered: int, strayed: bool, lost: bool, kept: bool }

  // fraktor-added: a stage that has read nothing.
  pure val initial: Contract = { delivered: 0, strayed: false, lost: false, kept: false }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/main/scala/org/apache/pekko/remote/artery/tcp/TcpFraming.scala:130-141
  pure def delivers(c: Contract, held: int, declared: int): Contract =
    { ...c, delivered: c.delivered + 1, strayed: c.strayed or held != declared }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:73-85
  pure def reads(c: Contract, offered: int, accounted: int): Contract =
    { ...c, lost: c.lost or offered != accounted }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f stream/src/main/scala/org/apache/pekko/stream/impl/io/ByteStringParser.scala:92-93
  pure def ends(c: Contract, holdsBuffers: bool): Contract = { ...c, kept: c.kept or holdsBuffers }

  // Pekko 9fbd2283b1cf701c90a1223bf621942c191db61f remote/src/test/scala/org/apache/pekko/remote/artery/tcp/TcpFramingSpec.scala:97-111
  pure def contractHolds(c: Contract): bool = not(c.strayed or c.lost or c.kept)
}
