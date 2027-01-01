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

use fraktor_actor_kernel::kernel::actor::{actor_system::ActorSystem, logging::LogLevel};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_remote_domain::{
  envelope_header::LeWord,
  framing::FrameLimits,
  instrument_metadata::{EntryMatch, MetadataEntry},
};
use fraktor_remote_port::RemoteClockPort;

use super::{
  InstrumentDiagnostic, InstrumentError, InstrumentedMessage, LoggingRemoteInstrument, MetadataEntries,
  RemoteInstrument,
};
use crate::kernel::artery::artery_settings::ArterySettings;

/// Receives what the instruments missed.
type DiagnosticLog = Box<dyn FnMut(InstrumentDiagnostic<'_>) + Send>;

/// Gives the nanoseconds since a fixed origin.
type Clock = Box<dyn Fn() -> u64 + Send>;

/// The instruments of an encoder or decoder, sorted by identifier.
pub struct RemoteInstruments<M> {
  instruments: DropOneByOne<Vec<Box<dyn RemoteInstrument<M>>>>,
  log: DiagnosticLog,
  clock: Clock,
  times_serialization: bool,
}

impl<M> RemoteInstruments<M> {
  /// The given instruments, in any order. What they miss goes to `log`, and `clock` measures the
  /// serialization when one of them asks for it.
  #[must_use]
  pub fn new(
    mut instruments: Vec<Box<dyn RemoteInstrument<M>>>,
    clock: impl RemoteClockPort + Send + 'static,
    log: impl FnMut(InstrumentDiagnostic<'_>) + Send + 'static,
  ) -> Self {
    // An instrument may panic when it is asked, and the others then drop while that panic unwinds.
    let mut sorted = DropOneByOne(Vec::new());
    sorted.append(&mut instruments);
    sorted.sort_by_key(|instrument| instrument.identifier());
    let times_serialization = sorted.iter().any(|instrument| instrument.serialization_timing_enabled());
    Self { instruments: sorted, log: Box::new(log), clock: Box::new(move || clock.now_nanos()), times_serialization }
  }

  /// The `configured` instruments and, when `log-frame-size-exceeding` is on in `settings`, a
  /// [`LoggingRemoteInstrument`] that names user messages with `user_class`
  /// (`RemoteInstrument.scala:452-481`). What they miss is logged on the event stream of `system` at
  /// debug level. Each encoder and decoder is to have instruments of its own.
  #[must_use]
  pub fn create(
    system: &ActorSystem,
    settings: &ArterySettings,
    mut configured: Vec<Box<dyn RemoteInstrument<M>>>,
    user_class: fn(&M) -> &'static str,
    clock: impl RemoteClockPort + Send + 'static,
  ) -> Self
  where
    M: 'static,
  {
    if let Some(threshold) = settings.values().log_frame_size_exceeding {
      configured.push(Box::new(LoggingRemoteInstrument::new(system, threshold, user_class)));
    }
    let log = LoggingRemoteInstrument::<M>::system_log(system, "RemoteInstruments");
    Self::new(configured, clock, move |diagnostic| log.log(LogLevel::Debug, "{}", &[diagnostic]))
  }

  /// No instruments, which a connection has until it is given some.
  #[must_use]
  pub(crate) fn none() -> Self {
    Self {
      instruments: DropOneByOne::default(),
      log: Box::new(|_| {}),
      clock: Box::new(|| 0),
      times_serialization: false,
    }
  }

  /// When the serialization starts, or 0 when no instrument wants its time (`Codecs.scala:153,676`).
  pub(crate) fn start_time(&self) -> u64 {
    if self.times_serialization {
      (self.clock)()
    } else {
      0
    }
  }

  /// The time since `start`, or zero when no instrument wants it (`Codecs.scala:160,689`).
  pub(crate) fn time_since(&self, start: u64) -> Duration {
    Duration::from_nanos(self.start_time().saturating_sub(start))
  }

  /// Whether there is no instrument.
  #[must_use]
  pub const fn is_empty(&self) -> bool {
    self.instruments.0.is_empty()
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
    for instrument in self.instruments.iter_mut() {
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
    // A frame is shorter than 2^31 bytes.
    let entry = MetadataEntry::new(instrument.identifier(), (section.len() - data) as u32);
    section[start..data].copy_from_slice(&LeWord::encode(entry.word()));
    Ok(())
  }

  /// Hands each entry of the metadata section to the instrument that wrote it. Entries without a
  /// local instrument and instruments without an entry are skipped.
  ///
  /// An instrument is also called for an entry that runs past the section or the frame. The entries
  /// behind it are skipped (`RemoteInstrument.scala:291-341`).
  pub fn deserialize(&mut self, message: &InstrumentedMessage<'_, M>, mut entries: MetadataEntries<'_>) {
    if self.instruments.is_empty() {
      let mut rest = entries.clone();
      rest.by_ref().for_each(drop);
      let skipped = if rest.is_finished() {
        InstrumentDiagnostic::NoLocalInstruments(entries)
      } else {
        InstrumentDiagnostic::Malformed
      };
      (self.log)(skipped);
    } else if self.read_entries(message, &mut entries).is_none() {
      (self.log)(InstrumentDiagnostic::Malformed);
    }
  }

  /// One pass over the entries and the instruments; `None` when an entry runs past the frame.
  fn read_entries(&mut self, message: &InstrumentedMessage<'_, M>, entries: &mut MetadataEntries<'_>) -> Option<()> {
    for local in self.instruments.iter_mut() {
      let id = local.identifier();
      loop {
        if entries.is_finished() {
          return Some(());
        }
        // The key of a word without an entry is above every identifier.
        let entry = MetadataEntry::from_word(entries.word()?);
        let Some(entry) = entry.filter(|entry| EntryMatch::decide(id, entry.id()) != EntryMatch::SkipLocal) else {
          (self.log)(InstrumentDiagnostic::NoData(id));
          break;
        };
        if EntryMatch::decide(id, entry.id()) == EntryMatch::Read {
          if let Err(error) = local.read_metadata(message, entries.rest()) {
            (self.log)(InstrumentDiagnostic::ReadFailed(id, error));
          }
          entries.advance(entry)?;
          break;
        }
        (self.log)(InstrumentDiagnostic::NoLocalMatch(entry.id()));
        entries.advance(entry)?;
      }
    }
    Some(())
  }

  /// Tells every instrument that `message` goes onto the wire with `size` bytes.
  pub fn message_sent(&mut self, message: &InstrumentedMessage<'_, M>, size: usize, time: Duration) {
    for instrument in self.instruments.iter_mut() {
      if let Err(error) = instrument.message_sent(message, size, time) {
        (self.log)(InstrumentDiagnostic::SentFailed(instrument.identifier(), error));
      }
    }
  }

  /// Tells every instrument that `message` of `size` bytes was deserialized.
  pub fn message_received(&mut self, message: &InstrumentedMessage<'_, M>, size: usize, time: Duration) {
    for instrument in self.instruments.iter_mut() {
      if let Err(error) = instrument.message_received(message, size, time) {
        (self.log)(InstrumentDiagnostic::ReceivedFailed(instrument.identifier(), error));
      }
    }
  }
}
