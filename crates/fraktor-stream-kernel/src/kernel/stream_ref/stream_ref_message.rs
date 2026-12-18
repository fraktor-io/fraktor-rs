// SPDX-License-Identifier: Apache-2.0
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

//! The messages of `StreamRefsProtocol`.

/// A message one side of a stream reference sends its partner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamRefMessage {
  /// `OnSubscribeHandshake`: the `SinkRef` side tells its partner where to
  /// send demand.
  OnSubscribeHandshake,
  /// `CumulativeDemand(seqNr)`: the `SourceRef` side asks for elements up to
  /// this total.
  CumulativeDemand {
    /// The total number of elements demanded so far.
    seq_nr: u64,
  },
  /// `SequencedOnNext(seqNr, payload)`: the stage sends the element it
  /// grabbed with this sequence number.
  SequencedOnNext {
    /// The sequence number of the element.
    seq_nr: u64,
  },
  /// `RemoteStreamCompleted(seqNr)`: the sender completed, or its downstream
  /// cancelled.
  RemoteStreamCompleted {
    /// The sequence number of the next element the sender would have handled.
    seq_nr: u64,
  },
  /// `RemoteStreamFailure(msg)`: the sender's upstream failed; the stage
  /// sends the failure's message with it.
  RemoteStreamFailure,
  /// `Ack`: the `SinkRef` side saw the cancellation and stops.
  Ack,
}
