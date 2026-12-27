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

//! Port of `RemoteInstrumentsSerializationSpec.scala` (Pekko v2.0.0). A recipient that records what
//! the instruments read stands in for the test probe.

use std::{
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_remote_kernel::kernel::instrument::{
  InstrumentDiagnostic, InstrumentError, InstrumentedMessage, MetadataEntries, RemoteInstrument, RemoteInstruments,
  RemoteMessage,
};
use fraktor_remote_kernel_domain::instrument_metadata::InstrumentId;
use fraktor_remote_testkit::FakeClock;

type Probe = Arc<Mutex<Vec<String>>>;

fn take(probe: &Probe) -> Vec<String> {
  mem::take(&mut probe.lock().expect("no instrument panicked"))
}

/// The size of the buffer in the upstream spec.
const ROOM: usize = 1024;

/// Writes `metadata` with its length and tells the probe what it reads.
#[derive(Clone)]
struct TestInstrument {
  id: u8,
  metadata: &'static str,
  write_fails: bool,
  read_fails: bool,
  probe: Probe,
}

impl RemoteInstrument<&'static str> for TestInstrument {
  fn identifier(&self) -> InstrumentId {
    InstrumentId::new(self.id).expect("an identifier")
  }

  fn write_metadata(
    &mut self,
    _: &InstrumentedMessage<'_, &'static str>,
    write: &mut dyn FnMut(&[u8]),
  ) -> Result<(), InstrumentError> {
    write(&u32::try_from(self.metadata.len()).expect("a length").to_le_bytes());
    if self.write_fails {
      return Err(InstrumentError::new("boom"));
    }
    write(self.metadata.as_bytes());
    Ok(())
  }

  fn message_sent(
    &mut self,
    _: &InstrumentedMessage<'_, &'static str>,
    _: usize,
    _: Duration,
  ) -> Result<(), InstrumentError> {
    Ok(())
  }

  fn read_metadata(
    &mut self,
    message: &InstrumentedMessage<'_, &'static str>,
    frame: &[u8],
  ) -> Result<(), InstrumentError> {
    if self.read_fails {
      return Err(InstrumentError::new("boom"));
    }
    let RemoteMessage::User(message) = message.message else { panic!("a user message, got {message:?}") };
    let (size, rest) = frame.split_first_chunk::<4>().expect("the length");
    let text = str::from_utf8(&rest[..u32::from_le_bytes(*size) as usize]).expect("the text");
    self.probe.lock().expect("no instrument panicked").push(format!("{message}-{}-{text}", self.id));
    Ok(())
  }

  fn message_received(
    &mut self,
    _: &InstrumentedMessage<'_, &'static str>,
    _: usize,
    _: Duration,
  ) -> Result<(), InstrumentError> {
    Ok(())
  }
}

fn test_instrument(probe: &Probe, id: u8, metadata: &'static str) -> TestInstrument {
  TestInstrument { id, metadata, write_fails: false, read_fails: false, probe: probe.clone() }
}

fn remote_instruments(
  instruments: &[TestInstrument],
  log: impl FnMut(InstrumentDiagnostic<'_>) + Send + 'static,
) -> RemoteInstruments<&'static str> {
  let boxed = |instrument: &TestInstrument| Box::new(instrument.clone()) as Box<dyn RemoteInstrument<&'static str>>;
  RemoteInstruments::new(instruments.iter().map(boxed).collect(), FakeClock::default(), log)
}

/// Sends `message` between the two sides and returns the debug log.
fn serialize_deserialize(from: &[TestInstrument], to: &[TestInstrument], message: &'static str) -> Vec<String> {
  let message = InstrumentedMessage { recipient: None, message: RemoteMessage::User(&message), sender: None };
  let log = Probe::default();
  let text_log = || {
    let log = log.clone();
    move |diagnostic: InstrumentDiagnostic<'_>| log.lock().expect("no panic").push(diagnostic.to_string())
  };
  let section = remote_instruments(from, text_log()).serialize(&message, ROOM);
  let section = section.expect("an instrument wrote metadata");
  remote_instruments(to, text_log()).deserialize(&message, MetadataEntries::new(&section, section.len()));
  take(&log)
}

#[test]
fn not_write_anything_in_the_buffer_if_not_deserializing() {
  let message = InstrumentedMessage { recipient: None, message: RemoteMessage::User(&"foo"), sender: None };
  let section = remote_instruments(&[], |diagnostic| panic!("{diagnostic}")).serialize(&message, ROOM);
  assert_eq!(section, None);
}

#[test]
fn serialize_and_deserialize_a_single_remote_instrument() {
  let probe = Probe::default();
  let instruments = [test_instrument(&probe, 1, "!")];
  assert_eq!(serialize_deserialize(&instruments, &instruments, "foo"), Vec::<String>::new());
  assert_eq!(take(&probe), ["foo-1-!"]);
}

#[test]
fn serialize_and_deserialize_multiple_remote_instruments_in_the_correct_order() {
  let probe = Probe::default();
  let instruments =
    [test_instrument(&probe, 1, "!"), test_instrument(&probe, 31, "???"), test_instrument(&probe, 10, "..")];
  assert_eq!(serialize_deserialize(&instruments, &instruments, "bar"), Vec::<String>::new());
  assert_eq!(take(&probe), ["bar-1-!", "bar-10-..", "bar-31-???"]);
}

#[test]
fn skip_existing_remote_instruments_not_in_the_message() {
  let probe = Probe::default();
  let instruments =
    [test_instrument(&probe, 7, "!"), test_instrument(&probe, 10, ".."), test_instrument(&probe, 21, "???")];
  let sent = [instruments[0].clone(), instruments[2].clone()];
  assert_eq!(
    serialize_deserialize(&sent, &instruments, "baz"),
    ["Skipping local RemoteInstrument 10 that has no matching data in the message"]
  );
  assert_eq!(take(&probe), ["baz-7-!", "baz-21-???"]);
}

#[test]
fn skip_remote_instruments_in_the_message_that_are_not_existing() {
  let probe = Probe::default();
  let instruments =
    [test_instrument(&probe, 6, "!"), test_instrument(&probe, 11, ".."), test_instrument(&probe, 19, "???")];
  let local = [instruments[0].clone(), instruments[2].clone()];
  assert_eq!(
    serialize_deserialize(&instruments, &local, "buz"),
    ["Skipping serialized data in message for RemoteInstrument 11 that has no local match"]
  );
  assert_eq!(take(&probe), ["buz-6-!", "buz-19-???"]);
}

#[test]
fn skip_all_remote_instruments_in_the_message_if_none_are_existing() {
  let probe = Probe::default();
  let instruments =
    [test_instrument(&probe, 1, "!"), test_instrument(&probe, 10, ".."), test_instrument(&probe, 31, "???")];
  assert_eq!(
    serialize_deserialize(&instruments, &[], "boz"),
    ["Skipping serialized data in message for RemoteInstrument(s) [1, 10, 31] that has no local match"]
  );
  assert_eq!(take(&probe), Vec::<String>::new());
}

#[test]
fn skip_serializing_remote_instrument_that_fails() {
  let probe = Probe::default();
  let failing = TestInstrument { write_fails: true, ..test_instrument(&probe, 7, "!") };
  let instruments = [failing, test_instrument(&probe, 10, ".."), test_instrument(&probe, 21, "???")];
  assert_eq!(
    serialize_deserialize(&instruments, &instruments, "woot"),
    [
      "Skipping serialization of RemoteInstrument 7 since it failed with boom",
      "Skipping local RemoteInstrument 7 that has no matching data in the message",
    ]
  );
  assert_eq!(take(&probe), ["woot-10-..", "woot-21-???"]);
}

#[test]
fn skip_deserializing_remote_instrument_that_fails() {
  let probe = Probe::default();
  let failing = |id, metadata| TestInstrument { read_fails: true, ..test_instrument(&probe, id, metadata) };
  let instruments = [failing(7, "!"), test_instrument(&probe, 10, ".."), failing(21, "???")];
  assert_eq!(
    serialize_deserialize(&instruments, &instruments, "waat"),
    [
      "Skipping deserialization of RemoteInstrument 7 since it failed with boom",
      "Skipping deserialization of RemoteInstrument 21 since it failed with boom",
    ]
  );
  assert_eq!(take(&probe), ["waat-10-.."]);
}
