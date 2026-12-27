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

//! Resolve the inbound header before partitioning (Codecs.scala:420-522).

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  operators::{FlowStage, TypedFlowStage},
  stage::{CreateContext, StageLogic},
  traversal::NotUsed,
};

use super::encoder_stage as logic;
use crate::kernel::{
  compression::AssociationCompression,
  envelope::{CodecAssociation, EnvelopeDecoder, EnvelopeError, EnvelopeHeader, HeaderRef, LaneEnvelope, PooledFrame},
  serialization::ActorRefResolveCache,
};
use alloc::string::ToString;
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::WeakActorSystem},
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::compression_table::HitSampler;

/// Decodes framed headers, resolves actor references and samples compression hits per peer.
pub struct DecoderStage {
  system: WeakActorSystem,
  address: Option<Address>,
  lookup: Arc<dyn Fn(u64) -> Option<CodecAssociation> + Send + Sync>,
  clock: Arc<dyn Fn() -> u64 + Send + Sync>,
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
    Self { system, address, lookup: Arc::new(lookup), clock: Arc::new(clock) }
  }
}

fn resolve(
  header: &mut EnvelopeHeader,
  mut tables: Option<&mut AssociationCompression>,
  sample: bool,
) -> Result<(), EnvelopeError> {
  header.resolve_actor_refs(tables.as_deref_mut().map(|c| c.actor_refs_mut().inbound_mut()))?;
  let manifest = header.resolve_manifest(tables.as_deref_mut().map(|c| c.manifests_mut().inbound_mut()))?;
  if let Some(tables) = tables.filter(|_| sample) {
    for reference in [&header.sender, &header.recipient] {
      if let Some(HeaderRef::Literal(path)) = reference {
        tables.hit_actor_ref(path);
      }
    }
    tables.hit_manifest(&manifest);
  }
  header.manifest = HeaderRef::Literal(manifest);
  Ok(())
}

fn actor(cache: &mut ActorRefResolveCache, reference: &Option<HeaderRef>) -> Option<ActorRef> {
  match reference {
    | Some(HeaderRef::Literal(text)) => Some(cache.resolve(text.to_string())),
    | _ => None,
  }
}

fn decode(
  frame: PooledFrame,
  cache: &mut ActorRefResolveCache,
  lookup: &dyn Fn(u64) -> Option<CodecAssociation>,
  sample: bool,
) -> Option<LaneEnvelope<PooledFrame>> {
  let (mut header, offset) = EnvelopeDecoder::decode_frame(frame.bytes())?;
  let association = lookup(header.origin_uid).filter(|a| a.remote().uid() == header.origin_uid);
  match &association {
    | Some(peer) => peer.with_compression(|tables| resolve(&mut header, Some(tables), sample)),
    | None => resolve(&mut header, None, false),
  }
  .ok()?;
  Some(LaneEnvelope {
    recipient: actor(cache, &header.recipient),
    sender: actor(cache, &header.sender),
    association,
    lane: 0,
    offset,
    header,
    message: frame,
  })
}

impl FlowStage for DecoderStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    input: usize,
    output: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut cache = ActorRefResolveCache::new(self.system.clone(), self.address.clone());
    let lookup = Arc::clone(&self.lookup);
    let clock = Arc::clone(&self.clock);
    let mut sampler = HitSampler::new(clock());
    Ok(logic::stage("Artery.Decoder", input, output, cx, move |frame: PooledFrame, cx| {
      let now = clock();
      if now.saturating_sub(sampler.tick_timestamp_nanos()) >= HitSampler::NANOS_PER_SECOND {
        sampler = sampler.on_tick(now);
      }
      let (next, sample) = sampler.record_message(true);
      sampler = next;
      logic::forward(cx, decode(frame, &mut cache, lookup.as_ref(), sample))
    }))
  }
}

impl TypedFlowStage for DecoderStage {
  type In = PooledFrame;
  type Out = LaneEnvelope<PooledFrame>;
}
