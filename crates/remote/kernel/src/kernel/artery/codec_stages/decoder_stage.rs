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

//! Resolve the inbound header before partitioning (Codecs.scala:420-627).

use alloc::boxed::Box;
use core::time::Duration;

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef, actor_system::WeakActorSystem},
  sync::{Arc, SpinLockFactory},
};
use fraktor_actor_port::sync::LockFactory;
use fraktor_remote_domain::compression_table::HitSampler;
use fraktor_stream_kernel::kernel::{
  async_time::{TimerHandler, TimerKey},
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, StageContext, StageLogic},
  traversal::NotUsed,
};

use super::{
  encoder_stage as logic,
  remote_recipients::{RemoteRecipients, RETRY},
};
use crate::kernel::{
  artery::artery_settings::CompressionValues,
  compression::{AssociationCompression, InboundCompressions, TableKind},
  envelope::{CodecAssociation, EnvelopeDecoder, EnvelopeError, EnvelopeHeader, HeaderRef, LaneEnvelope, PooledFrame},
  serialization::{ActorRefResolveCache, RemoteDaemonLookup, SerializerIdentities},
  sync::LockCell,
};

/// Adapts the sampling to the rate of the last second, also while no frame arrives
/// (Codecs.scala:407-409,580-595).
const SAMPLING: TimerKey = TimerKey::new(1);
const SAMPLING_INTERVAL: Duration = Duration::from_nanos(HitSampler::NANOS_PER_SECOND);

/// `AdvertiseActorRefsCompressionTable` and `AdvertiseClassManifestsCompressionTable` (Codecs.scala:344-345).
const ADVERTISE_ACTOR_REFS: TimerKey = TimerKey::new(2);
const ADVERTISE_MANIFESTS: TimerKey = TimerKey::new(3);

/// Decodes framed headers, resolves actor references and samples compression hits per peer.
///
/// An envelope for a remote-deployed actor that is not created yet waits here for about a second,
/// and holds back what follows it. The stage needs the timers of its materialization.
pub struct DecoderStage {
  system: WeakActorSystem,
  address: Option<Address>,
  lookup: Arc<dyn Fn(u64) -> Option<CodecAssociation> + Send + Sync>,
  clock: Arc<dyn Fn() -> u64 + Send + Sync>,
  remote_daemon: RemoteDaemonLookup,
  compressions: Option<Arc<InboundCompressions>>,
}

impl DecoderStage {
  /// Creates a decoder with an association lookup and a monotonic nanosecond clock.
  #[must_use]
  pub fn new(
    system: WeakActorSystem,
    address: Option<Address>,
    lookup: impl Fn(u64) -> Option<CodecAssociation> + Send + Sync + 'static,
    clock: impl Fn() -> u64 + Send + Sync + 'static,
  ) -> Self {
    Self {
      system,
      address,
      lookup: Arc::new(lookup),
      clock: Arc::new(clock),
      remote_daemon: Arc::new(|_: &ActorPath| None),
      compressions: None,
    }
  }

  /// Looks up the actors that peers deployed here, whose paths begin with `/remote`.
  ///
  /// The actor tree of the system does not hold them. `find` returns nothing for an actor that is
  /// not created yet, and the decoder then asks again.
  #[must_use]
  pub fn with_remote_daemon(mut self, find: impl Fn(&ActorPath) -> Option<ActorRef> + Send + Sync + 'static) -> Self {
    self.remote_daemon = Arc::new(find);
    self
  }

  /// Offers the peers tables of what they send, on one timer for each enabled kind (Codecs.scala:411-418).
  ///
  /// Without it, the stage offers nothing, as in Pekko with `NoInboundCompressions`.
  #[must_use]
  pub fn with_inbound_compressions(mut self, compressions: Arc<InboundCompressions>) -> Self {
    self.compressions = Some(compressions);
    self
  }
}

fn resolve(header: &mut EnvelopeHeader, mut tables: Option<&mut AssociationCompression>) -> Result<(), EnvelopeError> {
  header.resolve_actor_refs(tables.as_deref_mut().map(|c| c.actor_refs_mut().inbound_mut()))?;
  let manifest = header.resolve_manifest(tables.map(|c| c.manifests_mut().inbound_mut()))?;
  header.manifest = HeaderRef::Literal(manifest);
  Ok(())
}

// A recipient that did not resolve is no hit (Codecs.scala:494-501).
fn count_hits(header: &EnvelopeHeader, unresolved: bool, tables: &mut AssociationCompression) {
  for reference in [&header.sender, if unresolved { &None } else { &header.recipient }] {
    if let Some(HeaderRef::Literal(path)) = reference {
      tables.hit_actor_ref(path);
    }
  }
  if let HeaderRef::Literal(manifest) = &header.manifest {
    tables.hit_manifest(manifest);
  }
}

struct Decoder {
  recipients: RemoteRecipients,
  serializers: SerializerIdentities,
  lookup: Arc<dyn Fn(u64) -> Option<CodecAssociation> + Send + Sync>,
  clock: Arc<dyn Fn() -> u64 + Send + Sync>,
  sampler: HitSampler,
  compressions: Option<Arc<InboundCompressions>>,
}

impl Decoder {
  fn samples(&mut self) -> bool {
    let (next, sample) = self.sampler.record_message(true);
    self.sampler = next;
    sample
  }

  /// An advertisement timer fired (Codecs.scala:597-603).
  fn advertise(&self, kind: TableKind) {
    if let Some(compressions) = &self.compressions {
      compressions.run_next_advertisement(kind, &*self.lookup);
    }
  }

  /// Ids are looked up before anything is known about the origin (InboundCompressions.scala:145-146,178-179).
  fn look_up(&self, header: &EnvelopeHeader, association: Option<&CodecAssociation>) {
    let Some(compressions) = &self.compressions else {
      return;
    };
    let is_id = |reference: &HeaderRef| matches!(reference, HeaderRef::Compressed(_));
    if [&header.recipient, &header.sender].into_iter().flatten().any(is_id) {
      compressions.look_up(header.origin_uid, TableKind::ActorRef, association);
    }
    if is_id(&header.manifest) {
      compressions.look_up(header.origin_uid, TableKind::Manifest, association);
    }
  }

  /// Returns the envelope and whether its recipient is still to be created.
  fn decode(&mut self, frame: PooledFrame) -> Option<(LaneEnvelope<PooledFrame>, bool)> {
    let sample = self.samples();
    let (mut header, offset) = EnvelopeDecoder::decode_frame(frame.bytes())?;
    let is_literal = matches!(header.recipient, Some(HeaderRef::Literal(_)));
    let association = (self.lookup)(header.origin_uid).filter(|a| a.remote().uid() == header.origin_uid);
    self.look_up(&header, association.as_ref());
    match &association {
      | Some(peer) => peer.with_compression(|tables| resolve(&mut header, Some(tables))),
      | None => resolve(&mut header, None),
    }
    .ok()?;
    let recipient = self.recipients.resolve(&header.recipient);
    // A compressed recipient was resolved when its table was built (Codecs.scala:432-439).
    let unresolved = is_literal && recipient.as_ref().is_some_and(ActorRefResolveCache::is_unresolved_remote);
    let sender = self.recipients.resolve(&header.sender);
    if let Some(peer) = association.as_ref().filter(|_| sample) {
      peer.with_compression(|tables| count_hits(&header, unresolved, tables));
      if let Some(compressions) = &self.compressions {
        compressions.track(peer);
      }
    }
    let serializers = self.serializers;
    let envelope =
      LaneEnvelope { recipient, sender, association, lane: 0, offset, serializers, header, message: frame };
    Some((envelope, unresolved))
  }
}

#[derive(Clone)]
struct Shared(Arc<LockCell<Option<Decoder>>>);

impl Shared {
  // All handlers run on this interpreter. Move the decoder out, because it calls the actor system
  // and drops frames.
  fn advance<R>(&self, run: impl FnOnce(&mut Decoder) -> R) -> Result<R, StreamError> {
    let mut decoder = self.0.with(Option::take).ok_or_else(|| StreamError::from_message("decoder stopped"))?;
    let result = run(&mut decoder);
    self.0.with(|slot| *slot = Some(decoder));
    Ok(result)
  }
}

impl TimerHandler for Shared {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, key: TimerKey) -> Result<(), StreamError> {
    match key {
      | RETRY => match self.advance(|decoder| decoder.recipients.retry())?? {
        | Some(envelope) => logic::forward(cx, Some(envelope)),
        | None => Ok(()),
      },
      | ADVERTISE_ACTOR_REFS => self.advance(|decoder| decoder.advertise(TableKind::ActorRef)),
      | ADVERTISE_MANIFESTS => self.advance(|decoder| decoder.advertise(TableKind::Manifest)),
      | _ => self.advance(|decoder| decoder.sampler = decoder.sampler.on_tick((decoder.clock)())),
    }
  }
}

impl FlowStage for DecoderStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let registry = cx.env().timers().ok_or_else(|| StreamError::from_message("the decoder requires stage timers"))?;
    let id = cx.stage_id().ok_or_else(|| StreamError::from_message("missing decoder stage index"))?;
    let serializers = SerializerIdentities::of(&self.system)?;
    let timers = registry.stage_timers(id);
    let cache = ActorRefResolveCache::with_remote_daemon(
      self.system.clone(),
      self.address.clone(),
      Arc::clone(&self.remote_daemon),
    );
    let decoder = Decoder {
      recipients: RemoteRecipients::new(cache, timers.clone()),
      serializers,
      lookup: Arc::clone(&self.lookup),
      clock: Arc::clone(&self.clock),
      sampler: HitSampler::new((self.clock)()),
      compressions: self.compressions.clone(),
    };
    let shared = Shared(Arc::new(LockCell::new(SpinLockFactory.new_lock(), Some(decoder))));
    registry.attach(id, Box::new(shared.clone()));
    let receiver = shared.clone();
    let (mut stage, mat) = logic::stage("Artery.Decoder", input, output, cx, move |frame: PooledFrame, cx| {
      let decoded = receiver.advance(|decoder| {
        decoder.decode(frame).map(|(envelope, unresolved)| decoder.recipients.admit(envelope, unresolved)).transpose()
      })??;
      match decoded {
        // The retry timer pushes the envelope later. Pull nothing until then.
        | Some(None) => Ok(()),
        | Some(envelope) => logic::forward(cx, envelope),
        | None => logic::forward::<LaneEnvelope<PooledFrame>>(cx, None),
      }
    });
    let scheduled = timers.clone();
    let advertised = self.compressions.as_ref().map(|compressions| *compressions.settings());
    stage.set_pre_start(move |_| {
      scheduled
        .schedule_with_fixed_delay(SAMPLING, SAMPLING_INTERVAL, SAMPLING_INTERVAL)
        .map_err(StreamError::from_error)?;
      if let Some(CompressionValues { actor_refs, manifests, .. }) = advertised {
        for (key, table) in [(ADVERTISE_ACTOR_REFS, actor_refs), (ADVERTISE_MANIFESTS, manifests)] {
          let interval = table.advertisement_interval;
          if table.enabled() && !interval.is_zero() {
            scheduled.schedule_with_fixed_delay(key, interval, interval).map_err(StreamError::from_error)?;
          }
        }
      }
      Ok(())
    });
    stage.set_post_stop(move || {
      drop(shared.0.with(Option::take));
      timers.release();
    });
    Ok((stage, mat))
  }
}

impl TypedFlowStage for DecoderStage {
  type In = PooledFrame;
  type Out = LaneEnvelope<PooledFrame>;
}
