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

//! An encoder that gets a system message envelope its serializer refuses.

use super::{
  codec_pipeline::{record_reports, Pipe},
  serializing_system,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  artery::codec_stages::EncoderStage,
  control::UniqueAddress,
  envelope::{EnvelopeBufferPool, OutboundEnvelope, OutboundEnvelopePool},
  serialization::{artery::SystemMessageDeliveryEnvelope, ArteryMessageSerializer},
};
use fraktor_remote_port::RemoteSerializerPort;
use std::{borrow::Cow, mem, sync::Arc};

/// What goes wrong for the envelope.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum FailedStep {
  Identifier,
  Manifest,
  Payload,
  Size,
}

#[derive(Clone)]
struct Refusing(FailedStep);

impl Refusing {
  fn check(&self, step: FailedStep) -> Result<(), &'static str> {
    if self.0 == step {
      Err("refused")
    } else {
      Ok(())
    }
  }
}

impl RemoteSerializerPort<Message> for Refusing {
  type Error = &'static str;
  fn identifier(&self, _: &Message) -> Result<u32, &'static str> {
    self.check(FailedStep::Identifier).map(|()| 17)
  }
  fn manifest<'a>(&'a self, _: &'a Message) -> Result<Cow<'a, str>, &'static str> {
    self.check(FailedStep::Manifest).map(|()| ArteryMessageSerializer::SYSTEM_MESSAGE_ENVELOPE_MANIFEST.into())
  }
  fn serialize(&self, _: &Message, write: &mut dyn FnMut(&[u8])) -> Result<(), &'static str> {
    write(&[0; 513][..if self.0 == FailedStep::Size { 513 } else { 1 }]);
    self.check(FailedStep::Payload)
  }
  fn deserialize(&self, _: u32, _: &str, _: &[u8]) -> Option<Message> {
    None
  }
}

/// Returns whether the stage failed, and what the event stream carried.
pub fn encode_system_envelope(step: FailedStep) -> (bool, Vec<String>) {
  let mut system = serializing_system::start_system();
  let reports = record_reports(&mut system);
  let frames = Arc::new(EnvelopeBufferPool::new(512, 1));
  let slots = Arc::new(OutboundEnvelopePool::new(1));
  let mut encoder = Pipe::new(EncoderStage::new(system.downgrade(), 4, frames.clone(), Refusing(step)));
  let peer = UniqueAddress::new(Address::with_host_port("pekko", "peer", "remote", 2500), 4);
  let envelope = SystemMessageDeliveryEnvelope::new(Message::new(String::from("watch")), 1, peer);
  let lease = slots.acquire(OutboundEnvelope::new(Message::new(envelope)));
  encoder.push(lease);
  let failed = encoder.is_stopped();
  assert_eq!((slots.available(), frames.available()), (1, 1), "a buffer is still held");
  let reports = mem::take(&mut *reports.lock().unwrap());
  (failed, reports)
}
