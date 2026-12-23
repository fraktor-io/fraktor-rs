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

//! All instruments of one encoder or decoder (`RemoteInstrument.scala:189-432`).

use alloc::{boxed::Box, vec::Vec};
use core::time::Duration;

use fraktor_remote_kernel_domain::{
  envelope_header::LeWord,
  framing::FrameLimits,
  instrument_metadata::{EntryMatch, MetadataEntry},
};

use super::{InstrumentDiagnostic, InstrumentError, InstrumentedMessage, MetadataEntries, RemoteInstrument};

/// Receives what the instruments missed.
type DiagnosticLog = Box<dyn FnMut(InstrumentDiagnostic<'_>) + Send>;

/// The instruments of an encoder or decoder, sorted by identifier.
pub struct RemoteInstruments<M> {
  instruments: Vec<Box<dyn RemoteInstrument<M>>>,
  log: DiagnosticLog,
  times_serialization: bool,
}

impl<M> RemoteInstruments<M> {
  /// The given instruments, in any order. What they miss goes to `log`.
  #[must_use]
  pub fn new(
    mut instruments: Vec<Box<dyn RemoteInstrument<M>>>,
    log: impl FnMut(InstrumentDiagnostic<'_>) + Send + 'static,
  ) -> Self {
    instruments.sort_by_key(|instrument| instrument.identifier());
    let times_serialization = instruments.iter().any(|instrument| instrument.serialization_timing_enabled());
    Self { instruments, log: Box::new(log), times_serialization }
  }

  /// Whether there is no instrument.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.instruments.is_empty()
  }

  /// Whether an instrument wants the time of serialization (`timeSerialization`).
  #[must_use]
  pub const fn times_serialization(&self) -> bool {
    self.times_serialization
  }

  /// The metadata section of `message` for `EnvelopeHeader::metadata`, which writes its length. `None`
  /// when no instrument wrote anything: the envelope then has no section.
  ///
  /// The section takes at most `room` bytes. An instrument whose entry does not fit is left out, and
  /// the next one may still fit (`RemoteInstrument.scala:222-240`).
  #[must_use]
  pub fn serialize(&mut self, message: &InstrumentedMessage<'_, M>, room: usize) -> Option<Vec<u8>> {
    let mut section = Vec::new();
    for instrument in &mut self.instruments {
      let start = section.len();
      if let Err(error) = Self::write_entry(instrument.as_mut(), message, &mut section, room - start) {
        section.truncate(start);
        (self.log)(InstrumentDiagnostic::WriteFailed(instrument.identifier(), error));
      }
    }
    (!section.is_empty()).then_some(section)
  }

  /// Appends the entry of `instrument` within `room` bytes, or nothing when it wrote nothing.
  fn write_entry(
    instrument: &mut dyn RemoteInstrument<M>,
    message: &InstrumentedMessage<'_, M>,
    section: &mut Vec<u8>,
    room: usize,
  ) -> Result<(), InstrumentError> {
    let too_large = || InstrumentError::new("no room for the metadata");
    let start = section.len();
    let word = LeWord::encode(0);
    let mut remaining = FrameLimits::remaining_after(Some(room), word.len());
    if remaining.is_none() {
      return Err(too_large());
    }
    section.extend_from_slice(&word);
    let data = section.len();
    instrument.write_metadata(message, &mut |bytes| {
      remaining = FrameLimits::remaining_after(remaining, bytes.len());
      if remaining.is_some() {
        section.extend_from_slice(bytes);
      }
    })?;
    if remaining.is_none() {
      return Err(too_large());
    }
    if section.len() == data {
      section.truncate(start);
      return Ok(());
    }
    let length = u32::try_from(section.len() - data).ok();
    let entry = length.and_then(|length| MetadataEntry::new(instrument.identifier(), length)).ok_or_else(too_large)?;
    section[start..data].copy_from_slice(&LeWord::encode(entry.word()));
    Ok(())
  }

  /// Hands each entry of the metadata `section` to the instrument that wrote it. Entries without a
  /// local instrument and instruments without an entry are skipped.
  pub fn deserialize(&mut self, message: &InstrumentedMessage<'_, M>, section: &[u8]) {
    let mut entries = MetadataEntries::new(section);
    if self.instruments.is_empty() {
      (self.log)(InstrumentDiagnostic::NoLocalInstruments(entries));
      return;
    }
    let mut next = 0;
    while next < self.instruments.len() && !entries.is_finished() {
      let Some((id, metadata)) = entries.next() else {
        (self.log)(InstrumentDiagnostic::Malformed);
        return;
      };
      while let Some(local) = self.instruments.get(next) {
        if EntryMatch::decide(local.identifier(), id) != EntryMatch::SkipLocal {
          break;
        }
        (self.log)(InstrumentDiagnostic::NoData(local.identifier()));
        next += 1;
      }
      let Some(local) = self.instruments.get_mut(next) else {
        return;
      };
      if EntryMatch::decide(local.identifier(), id) == EntryMatch::Read {
        if let Err(error) = local.read_metadata(message, metadata) {
          (self.log)(InstrumentDiagnostic::ReadFailed(id, error));
        }
        next += 1;
      } else {
        (self.log)(InstrumentDiagnostic::NoLocalMatch(id));
      }
    }
  }

  /// Tells every instrument that `message` goes onto the wire with `size` bytes.
  pub fn message_sent(&mut self, message: &InstrumentedMessage<'_, M>, size: usize, time: Duration) {
    for instrument in &mut self.instruments {
      if let Err(error) = instrument.message_sent(message, size, time) {
        (self.log)(InstrumentDiagnostic::SentFailed(instrument.identifier(), error));
      }
    }
  }

  /// Tells every instrument that `message` of `size` bytes was deserialized.
  pub fn message_received(&mut self, message: &InstrumentedMessage<'_, M>, size: usize, time: Duration) {
    for instrument in &mut self.instruments {
      if let Err(error) = instrument.message_received(message, size, time) {
        (self.log)(InstrumentDiagnostic::ReceivedFailed(instrument.identifier(), error));
      }
    }
  }
}
