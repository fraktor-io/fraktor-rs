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

//! How a [`Deploy`] crosses the wire (`WireFormats.proto:91-109`).

use alloc::{collections::BTreeSet, format, string::String, vec::Vec};
use core::any::TypeId;

use fraktor_actor_kernel::kernel::{
  actor::{
    deploy::{Deploy, DeployedRouter, DeploymentSection},
    Props,
  },
  message::Message,
  routing::router_config::{FromConfig, RouterConfig},
  serialization::{DeserializeContext, Serialization, SerializationError, SerializationErrorKind, SerializerId},
};
use fraktor_actor_kernel_domain::actor::DeploySetting;
use fraktor_remote_kernel_domain::envelope_header::WireType;

use super::{
  super::{payload_support::PayloadSupport, wire_fields::WireFields, SerializedMessage},
  config::Config,
  section_format::SectionFormat,
};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// Writes and reads `DeployData` (`DaemonMsgCreateSerializer.scala:59-90, 120-180`). The mailbox has no
/// field there, so it stays behind.
pub(super) struct DeployFormat<'a> {
  payloads: &'a PayloadSupport<'a>,
}

impl<'a> DeployFormat<'a> {
  const CONFIG: &'static str = "com.typesafe.config.Config";
  const ROUTER: &'static str = "org.apache.pekko.routing.RouterConfig";
  const SCOPE: &'static str = "org.apache.pekko.actor.Scope";

  pub(super) const fn new(payloads: &'a PayloadSupport<'a>) -> Self {
    Self { payloads }
  }

  pub(super) fn encode(&self, deploy: &Deploy) -> Result<Vec<u8>, SerializationError> {
    let config = self.payloads.serialize(&Message::new(SectionFormat::to_config(&deploy.section)?))?;
    let router = Self::router_message(&deploy.router)?.map(|router| self.payloads.serialize(&router)).transpose()?;
    let scope = deploy.scope.given().map(|scope| self.payloads.serialize(&scope.to_message())).transpose()?;
    let id = |serialized: &SerializedMessage| i64::from(serialized.serializer_id().value()) as u64;

    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(deploy.path.as_bytes());
    writer.bytes::<2>(config.message());
    if let Some(router) = &router {
      writer.bytes::<3>(router.message());
    }
    if let Some(scope) = &scope {
      writer.bytes::<4>(scope.message());
    }
    if let Some(dispatcher) = deploy.dispatcher.clone().name().given() {
      writer.bytes::<5>(dispatcher.as_bytes());
    }
    if let Some(scope) = &scope {
      writer.varint::<6>(id(scope));
      writer.bytes::<7>(scope.manifest().as_bytes());
    }
    writer.varint::<8>(id(&config));
    writer.bytes::<9>(config.manifest().as_bytes());
    if let Some(router) = &router {
      writer.varint::<10>(id(router));
      writer.bytes::<11>(router.manifest().as_bytes());
    }
    for tag in &deploy.tags {
      writer.bytes::<12>(tag.as_bytes());
    }
    Ok(writer.finish())
  }

  /// The value that has a serializer. Pekko binds none to a group or to a router of a user.
  fn router_message(router: &DeployedRouter) -> Result<Option<Message>, SerializationError> {
    match router {
      | DeployedRouter::NoRouter => Ok(None),
      | DeployedRouter::FromConfig(from_config) => Ok(Some(Message::new(from_config.clone()))),
      | DeployedRouter::PoolConfig(pool) => Ok(Some(Message::new(pool.clone()))),
      | DeployedRouter::Pool { .. } => {
        // A recipe holds the pool of a section as the one built in code, which is what the wire has.
        let props = Props::empty().with_replaced_deploy(&Deploy { router: router.clone(), ..Deploy::default() });
        Ok(props.router().cloned().map(Message::new))
      },
      | DeployedRouter::Group { .. } | DeployedRouter::GroupConfig(_) => Err(Self::unbound("Group")),
      | DeployedRouter::Custom(_) => Err(Self::unbound("CustomRouterConfig")),
    }
  }

  fn unbound(class_name: &str) -> SerializationError {
    SerializationError::new(
      SerializationErrorKind::NotSerializable,
      format!("No configured serialization-bindings for class [org.apache.pekko.routing.{class_name}]"),
    )
  }

  /// Refuses a message without the required fields, before anything in it is read.
  pub(super) fn check(payload: &ControlPayload<'_>) -> Result<(), SerializationError> {
    WireFields::new("DeployData", payload).bytes(1, "path").map(drop)
  }

  pub(super) fn decode(
    payload: &ControlPayload<'_>,
    serialization: &Serialization,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Deploy, SerializationError> {
    let fields = WireFields::new("DeployData", payload);
    let section =
      match Self::decode_part(&fields, [2, 8, 9], (Self::CONFIG, Some(TypeId::of::<Config>())), serialization, cx)? {
        | Some(config) => SectionFormat::from_config(&Self::cast::<Config>(&config, Self::CONFIG)?)?,
        | None => DeploymentSection::empty(),
      };
    let router = match Self::decode_part(
      &fields,
      [3, 10, 11],
      (Self::ROUTER, Some(TypeId::of::<RouterConfig>())),
      serialization,
      cx,
    )? {
      | Some(router) => match router.downcast_ref::<FromConfig>() {
        | Some(from_config) => DeployedRouter::FromConfig(from_config.clone()),
        | None => DeployedRouter::PoolConfig(Self::cast::<RouterConfig>(&router, Self::ROUTER)?),
      },
      | None => DeployedRouter::NoRouter,
    };
    let scope = match Self::decode_part(&fields, [4, 6, 7], (Self::SCOPE, None), serialization, cx)? {
      | Some(scope) => DeploySetting::Given(
        serialization.types().scope_of(&scope).ok_or_else(|| Self::class_cast(&scope, Self::SCOPE))?,
      ),
      | None => DeploySetting::NotGiven,
    };
    Ok(Deploy {
      path: fields.text(1, "path")?,
      section,
      router,
      scope,
      dispatcher: fields.optional_text(5)?.map_or(DeploySetting::NotGiven, DeploySetting::Given).name(),
      mailbox: DeploySetting::NotGiven,
      tags: Self::decode_tags(payload, &fields)?,
    })
  }

  /// Reads a value from the numbers of its bytes, its serializer id, and its manifest.
  ///
  /// Before 2.4 the id was missing. Then the serializer that is bound to the class reads the value
  /// (`DaemonMsgCreateSerializer.scala:130-133, 300-318`). Pekko tries Java serialization after that one and
  /// answers with the first failure; nobody here can read Java serialization.
  ///
  /// `rust_type` is the type that stands for the class here. `Scope` is a trait and has none.
  fn decode_part(
    fields: &WireFields<'_, '_>,
    [bytes, id, manifest]: [u32; 3],
    (class_name, rust_type): (&str, Option<TypeId>),
    serialization: &Serialization,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Option<Message>, SerializationError> {
    let Some(bytes) = fields.optional_bytes(bytes)? else {
      return Ok(None);
    };
    if fields.optional_varint(id)?.is_some() {
      let id = SerializerId::new(fields.int(id, class_name)?);
      return cx.deserialize_nested(bytes, id, &fields.optional_text(manifest)?.unwrap_or_default()).map(Some);
    }
    let types = serialization.types();
    let class = types.by_name(class_name).or_else(|| types.by_type_id(rust_type?)).ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!("No type is registered for class [{class_name}]"),
      )
    })?;
    let serializer = serialization.serializer_for(class)?;
    // A string manifest is the name of the class that Pekko asks for. The types here may know it by another.
    let manifest = if serializer.as_string_manifest().is_some() { class_name } else { class.name() };
    cx.deserialize_nested(bytes, serializer.identifier(), manifest).map(Some)
  }

  fn cast<T: Clone + 'static>(message: &Message, class_name: &str) -> Result<T, SerializationError> {
    message.downcast_ref::<T>().cloned().ok_or_else(|| Self::class_cast(message, class_name))
  }

  fn class_cast(message: &Message, class_name: &str) -> SerializationError {
    SerializationError::new(
      SerializationErrorKind::ClassCast,
      format!("class [{}] cannot be cast to class [{class_name}]", message.payload_type_name()),
    )
  }

  fn decode_tags(
    payload: &ControlPayload<'_>,
    fields: &WireFields<'_, '_>,
  ) -> Result<BTreeSet<String>, SerializationError> {
    let mut tags = BTreeSet::new();
    let visited = payload.for_each_field(|field, message| {
      if field.key.field() == 12 && field.key.wire_type() == WireType::LengthDelimited {
        tags.insert(String::from_utf8_lossy(&message[field.value_start..field.value_end]).into_owned());
      }
    });
    visited.map_err(|error| fields.invalid(&format!("{error:?}")))?;
    Ok(tags)
  }
}
