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

//! A decoder stage that receives frames of two peers and shows the advertisements that its timers send.

use std::{
  collections::BTreeMap,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_remote_domain::{compression_table::TableVersion, envelope_header::FixedHeader, framing::FrameLength};
use fraktor_remote_kernel::kernel::{
  artery::{artery_settings::CompressionValues, codec_stages::DecoderStage},
  compression::{AdvertisementContext, CompressionMessage, InboundCompressions, TableKind},
  control::UniqueAddress,
  envelope::{CodecAssociation, EnvelopeBufferPool, EnvelopeHeader, HeaderRef, LaneEnvelope, PooledFrame},
};
use fraktor_stream_kernel::kernel::async_time::ManualClock;

use super::{serializing_system, stage_pipe::Pipe};

/// Kind, peer, table version, and the peers whose names are in the table.
type Offer = (TableKind, u64, u8, Vec<u64>);

const UNIT: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Eq)]
enum Link {
  Absent,
  Connected,
  Quarantined,
}

struct Peer {
  association: CodecAssociation,
  link: Link,
  runs: bool,
}

/// The associations of the transport and what it sent on the control streams.
struct Transport {
  local: UniqueAddress,
  peers: Mutex<BTreeMap<u64, Peer>>,
  sent: Mutex<Vec<(u64, CompressionMessage)>>,
}

impl Transport {
  fn of<R>(&self, uid: u64, read: impl FnOnce(&mut Peer) -> R) -> R {
    read(self.peers.lock().unwrap().get_mut(&uid).expect("one of the two peers"))
  }

  fn association(&self, uid: u64) -> Option<CodecAssociation> {
    self.of(uid, |peer| (peer.link != Link::Absent).then(|| peer.association.clone()))
  }
}

struct Context(Arc<Transport>);

impl AdvertisementContext for Context {
  fn local(&self) -> &UniqueAddress {
    &self.0.local
  }

  fn is_quarantined(&self, origin_uid: u64) -> bool {
    self.0.of(origin_uid, |peer| peer.link == Link::Quarantined)
  }

  fn is_ordinary_stream_active(&self, origin_uid: u64) -> bool {
    self.0.of(origin_uid, |peer| peer.runs)
  }

  fn send_control(&self, origin_uid: u64, message: CompressionMessage) {
    self.0.sent.lock().unwrap().push((origin_uid, message));
  }
}

fn address(uid: u64) -> UniqueAddress {
  UniqueAddress::new(Address::with_host_port("pekko", "peer", "remote", 2500 + uid as u16), uid)
}

/// Actor refs are due every two units of time and manifests every three, as in the contract.
pub struct TwoPeerDecoder {
  system: ActorSystem,
  transport: Arc<Transport>,
  compressions: Arc<InboundCompressions>,
  frames: Arc<EnvelopeBufferPool>,
  clock: Arc<ManualClock>,
  stage: Pipe<PooledFrame, LaneEnvelope<PooledFrame>>,
  /// The versions that were offered last, which the peers acknowledge.
  offered: BTreeMap<(u64, bool), TableVersion>,
}

impl TwoPeerDecoder {
  pub fn new() -> Self {
    let mut settings = CompressionValues::default();
    settings.actor_refs.advertisement_interval = UNIT * 2;
    settings.manifests.advertisement_interval = UNIT * 3;
    Self::with_settings(settings)
  }

  pub fn without_actor_refs() -> Self {
    let mut settings = CompressionValues::default();
    settings.actor_refs.max = None;
    settings.manifests.advertisement_interval = UNIT * 3;
    Self::with_settings(settings)
  }

  fn with_settings(settings: CompressionValues) -> Self {
    let peer = |uid| Peer {
      association: CodecAssociation::new(address(uid), settings).expect("supported table sizes"),
      link: Link::Absent,
      runs: true,
    };
    let transport = Arc::new(Transport {
      local: address(1),
      peers: Mutex::new([10, 20].map(|uid| (uid, peer(uid))).into()),
      sent: Mutex::default(),
    });
    let compressions = InboundCompressions::new(settings, Context(transport.clone())).expect("supported table sizes");
    let (system, compressions) = (serializing_system::start_system(), Arc::new(compressions));
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let stage = Self::stage(&system, &transport, &compressions, &clock);
    let frames = Arc::new(EnvelopeBufferPool::new(512, 2));
    Self { system, transport, compressions, frames, clock, stage, offered: BTreeMap::new() }
  }

  fn stage(
    system: &ActorSystem,
    transport: &Arc<Transport>,
    compressions: &Arc<InboundCompressions>,
    clock: &Arc<ManualClock>,
  ) -> Pipe<PooledFrame, LaneEnvelope<PooledFrame>> {
    let (associations, now) = (transport.clone(), clock.clone());
    let decoder = DecoderStage::new(
      system.downgrade(),
      None,
      move |uid| associations.association(uid),
      move || now.now().as_nanos() as u64,
    );
    Pipe::with_clock(decoder.with_inbound_compressions(compressions.clone()), clock.clone())
  }

  pub fn connect(&self, uid: u64) {
    self.transport.of(uid, |peer| peer.link = Link::Connected);
  }

  pub fn quarantine(&self, uid: u64) {
    self.transport.of(uid, |peer| peer.link = Link::Quarantined);
  }

  pub fn forget(&self, uid: u64) {
    self.transport.of(uid, |peer| peer.link = Link::Absent);
  }

  pub fn close(&self, uid: u64) {
    self.compressions.close(uid);
  }

  pub fn toggle_stream(&self, uid: u64) {
    self.transport.of(uid, |peer| peer.runs = !peer.runs);
  }

  /// A message from an actor of `uid`, both named after it.
  pub fn receive(&mut self, uid: u64) {
    let sender = format!("pekko://peer@remote:2500/user/{uid}");
    let received = self.push(uid, Some(HeaderRef::Literal(sender.into())), HeaderRef::Literal(uid.to_string().into()));
    assert_eq!(received, 1, "the frame is decoded");
  }

  /// A message with a manifest id of a table that was never offered.
  pub fn look_up(&mut self, uid: u64) {
    assert_eq!(self.push(uid, None, HeaderRef::Compressed(0)), 0, "the frame is dropped");
  }

  fn push(&mut self, origin_uid: u64, sender: Option<HeaderRef>, manifest: HeaderRef) -> usize {
    let header = EnvelopeHeader {
      version: FixedHeader::HIGHEST_VERSION,
      actor_ref_table_version: 100,
      manifest_table_version: 100,
      origin_uid,
      serializer: 71,
      sender,
      recipient: None,
      manifest,
      metadata: None,
    };
    let mut body = Vec::new();
    header.encode(&mut body).expect("an encodable header");
    let mut buffer = self.frames.acquire();
    buffer.bytes_mut().extend_from_slice(&FrameLength::encode_header(body.len() as u32));
    buffer.bytes_mut().extend_from_slice(&body);
    self.stage.run(PooledFrame::new(self.frames.clone(), buffer)).len()
  }

  /// `uid` acknowledges the version that it was offered last.
  pub fn acknowledge(&self, uid: u64, kind: TableKind) {
    if let Some(version) = self.offered.get(&(uid, kind == TableKind::ActorRef)) {
      let ack = CompressionMessage::Ack { kind, from: address(uid), version: *version };
      let association = self.transport.of(uid, |peer| peer.association.clone());
      assert_eq!(association.receive(ack, &self.transport.local), None);
    }
  }

  pub fn advance(&mut self, units: u32) {
    for _ in 0..units {
      self.stage.advance(UNIT);
    }
    for (uid, message) in self.transport.sent.lock().unwrap().iter() {
      let CompressionMessage::Advertisement { kind, table, .. } = message else {
        panic!("a timer sends an advertisement, got {message:?}");
      };
      self.offered.insert((*uid, *kind == TableKind::ActorRef), table.version());
    }
  }

  pub fn stop(&mut self) {
    self.stage.cancel();
  }

  pub fn restart(&mut self) {
    self.stage = Self::stage(&self.system, &self.transport, &self.compressions, &self.clock);
  }

  pub fn clear_sent(&self) {
    self.transport.sent.lock().unwrap().clear();
  }

  pub fn sent(&self) -> Vec<Offer> {
    let sent = self.transport.sent.lock().unwrap();
    sent
      .iter()
      .map(|(uid, message)| {
        let CompressionMessage::Advertisement { kind, from, table } = message else {
          panic!("a timer sends an advertisement, got {message:?}");
        };
        assert_eq!((from, table.origin_uid()), (&self.transport.local, *uid));
        let owner = |name: &str| name.rsplit('/').next().and_then(|name| name.parse().ok()).expect("a name of a peer");
        let mut entries: Vec<u64> = table.dictionary().iter().map(|(name, _)| owner(name)).collect();
        entries.sort_unstable();
        (*kind, *uid, table.version().value(), entries)
      })
      .collect()
  }
}
