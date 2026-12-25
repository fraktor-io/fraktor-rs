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

//! The router configurations that `MiscMessageSerializer` writes (`WireFormats.proto:154-206`).

use alloc::{format, vec::Vec};
use core::{any::Any, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::WeakActorSystem, deploy::DefaultResizer},
  dispatch::DEFAULT_DISPATCHER_ID,
  message::Message,
  routing::{
    router_config::{FromConfig, PoolKind, RouterConfig},
    Resizer,
  },
  serialization::{DeserializeContext, SerializationError, SerializationErrorKind},
};

use super::{payload_support::PayloadSupport, wire_fields::WireFields};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// Writes and reads pools, `FromConfig`, and the default resizer
/// (`MiscMessageSerializer.scala:214-305, 558-668`).
pub(super) struct RouterFormat<'a> {
  payloads: PayloadSupport<'a>,
}

impl<'a> RouterFormat<'a> {
  /// The wire's time units, `NANOSECONDS = 1` to `DAYS = 7`, in nanoseconds.
  const UNITS: [u128; 7] = [1, 1_000, 1_000_000, 1_000_000_000, 60_000_000_000, 3_600_000_000_000, 86_400_000_000_000];

  pub(super) const fn new(system: &'a WeakActorSystem) -> Self {
    Self { payloads: PayloadSupport::new(system) }
  }

  pub(super) fn encode_pool(&self, router: &RouterConfig) -> Result<Vec<u8>, SerializationError> {
    let generic = self.encode_generic_pool(router)?;
    let mut writer = ProtoWriter::new();
    match &router.pool {
      | PoolKind::ScatterGatherFirstCompleted { within } => {
        writer.bytes::<1>(&generic);
        writer.bytes::<2>(&Self::encode_duration(*within)?);
      },
      | PoolKind::TailChopping { within, interval } => {
        writer.bytes::<1>(&generic);
        writer.bytes::<2>(&Self::encode_duration(*within)?);
        writer.bytes::<3>(&Self::encode_duration(*interval)?);
      },
      | _ => return Ok(generic),
    }
    Ok(writer.finish())
  }

  fn encode_generic_pool(&self, router: &RouterConfig) -> Result<Vec<u8>, SerializationError> {
    let instances = router.negative_nr_of_instances().map_or_else(|| i32::try_from(router.nr_of_instances), Ok);
    let instances = instances
      .map_err(|_| Self::illegal(&format!("A pool of [{}] routees could not be serialized", router.nr_of_instances)))?;
    let mut writer = ProtoWriter::new();
    writer.varint::<1>(u64::from(instances as u32));
    if let Some(dispatcher) = Self::named(router.router_dispatcher.as_deref()) {
      writer.bytes::<2>(dispatcher.as_bytes());
    }
    writer.varint::<3>(u64::from(router.use_pool_dispatcher()));
    if let Some(resizer) = router.resizer() {
      writer.bytes::<4>(&self.encode_resizer(resizer)?);
    }
    Ok(writer.finish())
  }

  pub(super) fn encode_from_config(&self, config: &FromConfig) -> Result<Vec<u8>, SerializationError> {
    let mut writer = ProtoWriter::new();
    if let Some(resizer) = config.resizer() {
      writer.bytes::<1>(&self.encode_resizer(resizer)?);
    }
    if let Some(dispatcher) = Self::named(config.router_dispatcher.as_deref()) {
      writer.bytes::<2>(dispatcher.as_bytes());
    }
    Ok(writer.finish())
  }

  pub(super) fn encode_default_resizer(resizer: &DefaultResizer) -> Vec<u8> {
    let mut writer = ProtoWriter::new();
    writer.varint::<1>(u64::from(resizer.lower_bound()));
    writer.varint::<2>(u64::from(resizer.upper_bound()));
    writer.varint::<3>(u64::from(resizer.pressure_threshold() as u32));
    writer.double::<4>(resizer.rampup_rate());
    writer.double::<5>(resizer.backoff_threshold());
    writer.double::<6>(resizer.backoff_rate());
    writer.varint::<7>(u64::from(resizer.messages_per_resize()));
    writer.finish()
  }

  pub(super) fn decode_default_resizer(bytes: &[u8]) -> Result<DefaultResizer, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let fields = WireFields::new("DefaultResizer", &payload);
    let resizer = DefaultResizer::new(
      fields.int(1, "lowerBound")? as u32,
      fields.int(2, "upperBound")? as u32,
      fields.int(3, "pressureThreshold")?,
      fields.double(4, "rampupRate")?,
      fields.double(5, "backoffThreshold")?,
      fields.double(6, "backoffRate")?,
      fields.int(7, "messagesPerResize")? as u32,
    );
    resizer.map_err(|error| Self::illegal(&format!("{error}")))
  }

  pub(super) fn decode_from_config(
    bytes: &[u8],
    cx: &mut DeserializeContext<'_>,
  ) -> Result<FromConfig, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let fields = WireFields::new("FromConfig", &payload);
    let mut config = FromConfig::default();
    config.router_dispatcher = fields.optional_text(2)?;
    if fields.optional_bytes(1)?.is_some() {
      config = config.with_resizer(Self::decode_resizer(&payload.nested(1), cx)?);
    }
    Ok(config)
  }

  /// Reads the pools whose message is `GenericRoutingPool` itself. A balancing pool takes neither the
  /// resizer nor the pool dispatcher from the wire (`MiscMessageSerializer.scala:568-573`).
  pub(super) fn decode_generic_pool(
    kind: PoolKind,
    bytes: &[u8],
    cx: &mut DeserializeContext<'_>,
  ) -> Result<RouterConfig, SerializationError> {
    let balancing = kind == PoolKind::Balancing;
    let (pool, resizer, use_pool_dispatcher) =
      Self::decode_pool(kind, &ControlPayload::Message(bytes), cx, !balancing)?;
    Ok(Self::with_resizer(pool, resizer).with_pool_dispatcher(use_pool_dispatcher && !balancing))
  }

  /// The pool dispatcher is not read (`MiscMessageSerializer.scala:608-620`).
  pub(super) fn decode_scatter_gather_pool(
    bytes: &[u8],
    cx: &mut DeserializeContext<'_>,
  ) -> Result<RouterConfig, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let kind = PoolKind::ScatterGatherFirstCompleted { within: Self::decode_duration(&payload.nested(2))? };
    let (pool, resizer, _) = Self::decode_pool(kind, &payload.nested(1), cx, true)?;
    Ok(Self::with_resizer(pool, resizer))
  }

  pub(super) fn decode_tail_chopping_pool(
    bytes: &[u8],
    cx: &mut DeserializeContext<'_>,
  ) -> Result<RouterConfig, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let within = Self::decode_duration(&payload.nested(2))?;
    let interval = Self::decode_duration(&payload.nested(3))?;
    let kind = PoolKind::TailChopping { within, interval };
    let (pool, resizer, use_pool_dispatcher) = Self::decode_pool(kind, &payload.nested(1), cx, true)?;
    Ok(Self::with_resizer(pool, resizer).with_pool_dispatcher(use_pool_dispatcher))
  }

  fn decode_pool(
    kind: PoolKind,
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
    reads_resizer: bool,
  ) -> Result<(RouterConfig, Option<DefaultResizer>, bool), SerializationError> {
    let fields = WireFields::new("GenericRoutingPool", payload);
    let mut pool = RouterConfig::with_written_size(kind, fields.int(1, "nrOfInstances")?);
    pool.router_dispatcher = fields.optional_text(2)?;
    let use_pool_dispatcher = fields.flag(3, "usePoolDispatcher")?;
    let resizer = if reads_resizer && fields.optional_bytes(4)?.is_some() {
      Some(Self::decode_resizer(&payload.nested(4), cx)?)
    } else {
      None
    };
    Ok((pool, resizer, use_pool_dispatcher))
  }

  fn with_resizer(pool: RouterConfig, resizer: Option<DefaultResizer>) -> RouterConfig {
    match resizer {
      | Some(resizer) => pool.with_resizer(resizer),
      | None => pool,
    }
  }

  fn encode_resizer(&self, resizer: &dyn Resizer) -> Result<Vec<u8>, SerializationError> {
    let resizer: &dyn Any = resizer;
    let Some(resizer) = resizer.downcast_ref::<DefaultResizer>() else {
      return Err(SerializationError::new(
        SerializationErrorKind::NotSerializable,
        "No configured serialization-bindings for the resizer of the pool",
      ));
    };
    self.payloads.encode(&Message::new(resizer.clone()))
  }

  fn decode_resizer(
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<DefaultResizer, SerializationError> {
    let message = PayloadSupport::decode(payload, cx)?;
    message.downcast_ref::<DefaultResizer>().cloned().ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::ClassCast,
        format!("class [{}] cannot be cast to class [Resizer]", message.payload_type_name()),
      )
    })
  }

  /// Writes `duration` in the largest unit that keeps it exact. Pekko writes the unit the program
  /// used, which a Rust duration does not keep, and compares durations by their length.
  fn encode_duration(duration: Duration) -> Result<Vec<u8>, SerializationError> {
    let nanos = duration.as_nanos();
    // One nanosecond, the first unit, divides every length.
    let index = Self::UNITS.iter().rposition(|length| nanos.is_multiple_of(*length)).unwrap_or(0);
    let length = Self::UNITS[index];
    let value = i64::try_from(nanos / length)
      .map_err(|_| Self::illegal(&format!("Duration [{duration:?}] could not be serialized")))?;
    let mut writer = ProtoWriter::new();
    writer.varint::<1>(value as u64);
    writer.varint::<2>(index as u64 + 1);
    Ok(writer.finish())
  }

  fn decode_duration(payload: &ControlPayload<'_>) -> Result<Duration, SerializationError> {
    let fields = WireFields::new("FiniteDuration", payload);
    let value = fields.varint(1, "value")? as i64;
    let unit = fields.varint(2, "unit")?;
    let length = usize::try_from(unit).ok().and_then(|unit| Self::UNITS.get(unit.checked_sub(1)?));
    let length = length.ok_or_else(|| fields.invalid(&format!("unknown unit [{unit}]")))?;
    let nanos = u128::try_from(value).ok().and_then(|value| value.checked_mul(*length));
    // Scala's `FiniteDuration` is limited to `Long.MaxValue` nanoseconds.
    let nanos = nanos.and_then(|nanos| i64::try_from(nanos).ok()).and_then(|nanos| u64::try_from(nanos).ok());
    nanos.map(Duration::from_nanos).ok_or_else(|| fields.invalid(&format!("the length [{value}] is out of range")))
  }

  /// Returns the dispatcher to write, which the default one is not.
  fn named(dispatcher: Option<&str>) -> Option<&str> {
    dispatcher.filter(|dispatcher| *dispatcher != DEFAULT_DISPATCHER_ID)
  }

  fn illegal(message: &str) -> SerializationError {
    SerializationError::new(SerializationErrorKind::IllegalArgument, message)
  }
}
