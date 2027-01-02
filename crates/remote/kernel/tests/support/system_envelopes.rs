// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Encoders that get the messages of Artery itself.

use super::{
  codec_pipeline::{pipe, record_reports, Failures, Report},
  flush_serializer::FlushSerializer,
  scripted_failure::ScriptedFailure,
  serializing_system,
};
use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::logging::{Debug, LogEvent, LogLevel},
  event::EventClass,
  message::Message,
};
use fraktor_remote_kernel::kernel::{
  artery::codec_stages::EncoderStage,
  control::UniqueAddress,
  envelope::{EnvelopeBufferPool, OutboundEnvelope, OutboundEnvelopePool},
  serialization::{artery::SystemMessageDeliveryEnvelope, ArteryMessageSerializer},
};
use fraktor_remote_port::RemoteSerializerPort;
use std::{
  borrow::Cow,
  mem,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
};

/// What goes wrong for the envelope.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FailedStep {
  Identifier,
  Manifest,
  Payload,
  Size,
}

/// How the serializer refuses the envelope.
#[derive(Clone, Copy)]
pub struct Refusal {
  pub step: FailedStep,
  pub panics: bool,
  pub failures: Failures,
}

#[derive(Clone)]
struct Refusing(Refusal);

impl Refusing {
  fn check(&self, step: FailedStep) -> Result<(), ScriptedFailure> {
    match self.0 {
      | Refusal { step: failed, .. } if failed != step => Ok(()),
      | Refusal { panics: true, failures, .. } => failures.panic("refused"),
      | Refusal { failures, .. } => Err(failures.returned("refused")),
    }
  }
}

impl RemoteSerializerPort<Message> for Refusing {
  type Error = ScriptedFailure;
  fn identifier(&self, _: &Message) -> Result<u32, ScriptedFailure> {
    self.check(FailedStep::Identifier).map(|()| 17)
  }
  fn manifest<'a>(&'a self, _: &'a Message) -> Result<Cow<'a, str>, ScriptedFailure> {
    self.check(FailedStep::Manifest).map(|()| ArteryMessageSerializer::SYSTEM_MESSAGE_ENVELOPE_MANIFEST.into())
  }
  fn serialize(&self, _: &Message, write: &mut dyn FnMut(&[u8])) -> Result<(), ScriptedFailure> {
    write(&[0; 513][..if self.0.step == FailedStep::Size { 513 } else { 1 }]);
    self.check(FailedStep::Payload)
  }
  fn deserialize(&self, _: u32, _: &str, _: &[u8]) -> Result<Message, ScriptedFailure> {
    Err(Failures::default().returned("unreadable"))
  }
}

#[derive(Clone)]
struct OwnBinding;

impl RemoteSerializerPort<Message> for OwnBinding {
  type Error = ScriptedFailure;
  fn identifier(&self, _: &Message) -> Result<u32, ScriptedFailure> {
    Ok(FlushSerializer::ID)
  }
  fn manifest<'a>(&'a self, _: &'a Message) -> Result<Cow<'a, str>, ScriptedFailure> {
    Ok(FlushSerializer::MANIFEST.into())
  }
  fn serialize(&self, _: &Message, _: &mut dyn FnMut(&[u8])) -> Result<(), ScriptedFailure> {
    Ok(())
  }
  fn deserialize(&self, _: u32, _: &str, _: &[u8]) -> Result<Message, ScriptedFailure> {
    Err(Failures::default().returned("unreadable"))
  }
}

/// Returns the entries of an encoder that sends `message`, for the values of `log-sent-messages` and of the
/// log level when it starts. The log level is `later` when the message comes.
pub fn log_of_sent(message: Message, asked: bool, level: LogLevel, later: LogLevel) -> Vec<String> {
  let mut system = serializing_system::start_system();
  let entries = Arc::new(Mutex::new(Vec::new()));
  let noted = entries.clone();
  let subscriber = system.function_ref("entries", move |_, message| {
    let entry = message.downcast_ref::<Debug>().expect("a debug entry");
    let text = entry.message().map(ToString::to_string).unwrap_or_default();
    noted.lock().unwrap().push(format!("{}: {text}", entry.log_source()));
  });
  system.event_stream().set_log_level(level);
  assert!(system.event_stream().subscribe(Some(subscriber), EventClass::of::<Debug>()));
  let frames = Arc::new(EnvelopeBufferPool::new(512, 1));
  let encoder = EncoderStage::new(system.downgrade(), 4, frames, OwnBinding).with_debug_log_send(asked);
  let mut encoder = pipe(encoder);
  system.event_stream().set_log_level(later);
  let envelope = OutboundEnvelope::new(message).with_recipient(Arc::from("pekko://peer@remote:2500/user/a"));
  encoder.push(Arc::new(OutboundEnvelopePool::new(1)).acquire(envelope));
  assert!(!encoder.is_stopped());
  let entries = mem::take(&mut *entries.lock().unwrap());
  entries.into_iter().filter(|entry| entry.contains("Encoder")).collect()
}

/// Returns whether the encoder asks for the compression tables of the peer to write `message`.
pub fn compresses(message: Message) -> bool {
  let system = serializing_system::start_system();
  let asked = Arc::new(AtomicBool::new(false));
  let seen = asked.clone();
  let encoder = EncoderStage::new(system.downgrade(), 4, Arc::new(EnvelopeBufferPool::new(512, 1)), OwnBinding);
  let mut encoder = pipe(encoder.with_association(move || {
    seen.store(true, Ordering::Relaxed);
    None
  }));
  encoder.push(Arc::new(OutboundEnvelopePool::new(1)).acquire(OutboundEnvelope::new(message)));
  asked.load(Ordering::Relaxed)
}

/// Returns whether the stage failed, and what the event stream carried.
pub fn encode_system_envelope(refusal: Refusal) -> (bool, Vec<Report>) {
  let mut system = serializing_system::start_system();
  let reports = record_reports(&mut system);
  let frames = Arc::new(EnvelopeBufferPool::new(512, 1));
  let slots = Arc::new(OutboundEnvelopePool::new(1));
  let mut encoder = pipe(EncoderStage::new(system.downgrade(), 4, frames.clone(), Refusing(refusal)));
  let peer = UniqueAddress::new(Address::with_host_port("pekko", "peer", "remote", 2500), 4);
  let envelope = SystemMessageDeliveryEnvelope::new(Message::new(String::from("watch")), 1, peer);
  let lease = slots.acquire(OutboundEnvelope::new(Message::new(envelope)));
  encoder.push(lease);
  let failed = encoder.is_stopped();
  assert_eq!((slots.available(), frames.available()), (1, 1), "a buffer is still held");
  let reports = mem::take(&mut *reports.lock().unwrap());
  (failed, reports)
}
