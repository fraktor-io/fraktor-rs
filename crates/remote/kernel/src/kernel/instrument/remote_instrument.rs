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

//! One instrument (`RemoteInstrument.scala:35-107`).

use core::time::Duration;

use fraktor_remote_kernel_domain::instrument_metadata::InstrumentId;

use super::{InstrumentError, InstrumentedMessage};

/// Attaches metadata to outbound remote messages and reads it from inbound ones. The two sides are
/// matched by [`Self::identifier`], which no two instruments of a system may share.
///
/// One encoder or decoder calls it, on one thread at a time but not always the same thread, so it is
/// [`Send`] and needs no lock of its own.
///
/// A failure is reported and skips this instrument for the message, which is still sent or delivered.
pub trait RemoteInstrument<M>: Send {
  /// The identifier in front of the metadata this instrument writes.
  fn identifier(&self) -> InstrumentId;

  /// Whether the time of serialization is to be measured; otherwise the times are zero.
  fn serialization_timing_enabled(&self) -> bool {
    false
  }

  /// Writes the metadata of `message`. Writing nothing, or more than the frame has room for, leaves this
  /// instrument out of the envelope.
  ///
  /// # Errors
  ///
  /// The reason why there is no metadata; what was written before is discarded.
  fn write_metadata(
    &mut self,
    message: &InstrumentedMessage<'_, M>,
    write: &mut dyn FnMut(&[u8]),
  ) -> Result<(), InstrumentError>;

  /// The message is about to go onto the wire with `size` bytes, headers and metadata included, after
  /// `time` spent on serialization.
  ///
  /// # Errors
  ///
  /// The reason why the message was not recorded.
  fn message_sent(
    &mut self,
    message: &InstrumentedMessage<'_, M>,
    size: usize,
    time: Duration,
  ) -> Result<(), InstrumentError>;

  /// Reads the metadata that this instrument wrote on the other side. `frame` starts with that metadata
  /// and goes on to the end of the received frame, as Pekko hands over the buffer of the frame at the
  /// position of the entry (`RemoteInstrument.scala:301-311`). An instrument whose metadata has no fixed
  /// size writes its length as well. A frame that ends inside the entry holds less than was written.
  ///
  /// # Errors
  ///
  /// The reason why the metadata was not used.
  fn read_metadata(&mut self, message: &InstrumentedMessage<'_, M>, frame: &[u8]) -> Result<(), InstrumentError>;

  /// The message of `size` bytes, headers and metadata included, was deserialized in `time`.
  ///
  /// # Errors
  ///
  /// The reason why the message was not recorded.
  fn message_received(
    &mut self,
    message: &InstrumentedMessage<'_, M>,
    size: usize,
    time: Duration,
  ) -> Result<(), InstrumentError>;
}
