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

//! `DaemonMsgCreateSerializer` (`DaemonMsgCreateSerializer.scala:36-322`, `WireFormats.proto:63-109`).

use alloc::{borrow::Cow, format, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::WeakActorSystem,
    logging::{marker::LogMarkerAdapter, LogClass, LogMarker},
  },
  message::Message,
  serialization::{
    DeserializeContext, NullSerializer, SerializableType, Serialization, SerializationError, SerializationErrorKind,
    SerializationExtension, Serializer, SerializerId,
  },
  sync::Arc,
};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel_domain::{
  envelope_header::{Varint, WireType},
  remote_deployment::{ArgumentLayout, DeploymentAdmission},
};

use super::{
  super::{
    actor_ref_format::ActorRefFormat, actor_ref_resolve_caches::ActorRefResolveCaches, payload_support::PayloadSupport,
    wire_fields::WireFields,
  },
  deploy_format::DeployFormat,
  ActorFactoryRegistry, DaemonMsgCreate, RemoteDeploymentAllowList, RemoteDeploymentError, RemoteProps,
};
use crate::kernel::control::{ControlPayload, ProtoWriter};

/// Wire serializer of [`DaemonMsgCreate`] (`serializer id = 3`).
///
/// Mirrors `org.apache.pekko.remote.serialization.DaemonMsgCreateSerializer`. It refuses a class that
/// has no factory or that the allow list does not have before it reads the constructor arguments, which
/// the peer enclosed with serializers of its choice.
#[derive(Clone)]
pub struct DaemonMsgCreateSerializer {
  system: WeakActorSystem,
  identifier: SerializerId,
  default_address: Option<Address>,
  resolve_caches: Option<Arc<ActorRefResolveCaches>>,
  factories: ActorFactoryRegistry,
  allow_list: RemoteDeploymentAllowList,
}

/// The parallel fields of `PropsData`, as they arrived.
#[derive(Default)]
struct ArgumentFields<'a> {
  args: Vec<&'a [u8]>,
  manifests: Vec<String>,
  serializer_ids: Vec<u64>,
  has_manifest: Vec<u64>,
}

impl DaemonMsgCreateSerializer {
  /// Default Pekko wire identifier (`3`).
  pub const DEFAULT_ID: SerializerId = SerializerId::new(3);
  /// Upstream class name used in serialization configuration.
  pub const NAME: &'static str = "org.apache.pekko.remote.serialization.DaemonMsgCreateSerializer";

  /// Creates a serializer that writes local references with `default_address`, and that accepts the
  /// classes of `factories` that `allow_list` does not refuse.
  #[must_use]
  pub const fn new(
    system: WeakActorSystem,
    identifier: SerializerId,
    default_address: Option<Address>,
    factories: ActorFactoryRegistry,
    allow_list: RemoteDeploymentAllowList,
  ) -> Self {
    Self { system, identifier, default_address, resolve_caches: None, factories, allow_list }
  }

  /// Resolves the supervisor through `caches`, which belong to the same system and address.
  pub(in crate::kernel::serialization) fn with_resolve_caches(mut self, caches: Arc<ActorRefResolveCaches>) -> Self {
    self.resolve_caches = Some(caches);
    self
  }

  fn actor_refs(&self) -> ActorRefFormat<'_> {
    ActorRefFormat::new(&self.system, self.default_address.as_ref(), self.resolve_caches.as_deref())
  }

  fn serialization(&self) -> Result<Arc<Serialization>, SerializationError> {
    self.system.extension(&SerializationExtension).map_err(|error| {
      SerializationError::new(
        SerializationErrorKind::IllegalState,
        format!("SerializationExtension unavailable: {error}"),
      )
    })
  }

  fn encode(&self, create: &DaemonMsgCreate) -> Result<Vec<u8>, SerializationError> {
    let payloads = PayloadSupport::new(&self.system);
    let deploys = DeployFormat::new(&payloads);
    let mut writer = ProtoWriter::new();
    writer.bytes::<1>(&self.encode_props(create.props(), &deploys)?);
    writer.bytes::<2>(&deploys.encode(create.deploy())?);
    writer.bytes::<3>(create.path().as_bytes());
    writer.bytes::<4>(&self.actor_refs().encode(create.supervisor()));
    Ok(writer.finish())
  }

  fn encode_props(&self, props: &RemoteProps, deploys: &DeployFormat<'_>) -> Result<Vec<u8>, SerializationError> {
    let serialization = self.serialization()?;
    let mut writer = ProtoWriter::new();
    writer.bytes::<2>(&deploys.encode(&props.props().deploy())?);
    writer.bytes::<3>(props.class_name().as_bytes());
    let serializers = props.args().iter().map(|arg| serialization.find_serializer_for(arg));
    let serializers = serializers.collect::<Result<Vec<_>, _>>()?;
    for (arg, serializer) in props.args().iter().zip(&serializers) {
      writer.bytes::<4>(&serializer.to_binary(arg)?);
    }
    for (arg, serializer) in props.args().iter().zip(&serializers) {
      writer.bytes::<5>(Self::manifest(arg, serializer.as_ref(), &serialization)?.as_bytes());
    }
    for serializer in &serializers {
      writer.varint::<6>(i64::from(serializer.identifier().value()) as u64);
    }
    for serializer in &serializers {
      writer.varint::<7>(u64::from(serializer.include_manifest()));
    }
    Ok(writer.finish())
  }

  /// The manifest of an argument: the name of its class also when its serializer needs none, for the
  /// nodes before 2.4 (`DaemonMsgCreateSerializer.scala:260-290`).
  fn manifest(
    arg: &Message,
    serializer: &dyn Serializer,
    serialization: &Serialization,
  ) -> Result<Cow<'static, str>, SerializationError> {
    if let Some(serializer) = serializer.as_string_manifest() {
      return serializer.try_manifest(arg);
    }
    if NullSerializer::is_null_message(arg) {
      return Ok(Cow::Borrowed("null"));
    }
    serialization.types().for_message(arg).map(|class| Cow::Owned(String::from(class.name()))).ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!("No registered serialization name for [{}]", arg.payload_type_name()),
      )
    })
  }

  fn decode(&self, bytes: &[u8], cx: &mut DeserializeContext<'_>) -> Result<DaemonMsgCreate, SerializationError> {
    let payload = ControlPayload::Message(bytes);
    let (props, deploy, supervisor) = (payload.nested(1), payload.nested(2), payload.nested(4));
    let fields = WireFields::new("DaemonMsgCreateData", &payload);
    fields.bytes(1, "props")?;
    fields.bytes(2, "deploy")?;
    let path = fields.text(3, "path")?;
    fields.bytes(4, "supervisor")?;
    WireFields::new("PropsData", &props).bytes(2, "deploy")?;
    DeployFormat::check(&props.nested(2))?;
    DeployFormat::check(&deploy)?;
    WireFields::new("ActorRefData", &supervisor).bytes(1, "path")?;

    let props = self.decode_props(&props, cx)?;
    let deploy = DeployFormat::decode(&deploy, &*self.serialization()?, cx)?;
    Ok(DaemonMsgCreate::new(props, deploy, path, self.actor_refs().decode(&supervisor)?))
  }

  fn decode_props(
    &self,
    payload: &ControlPayload<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<RemoteProps, SerializationError> {
    let class_name = WireFields::new("PropsData", payload).text(3, "clazz")?;
    self.check_class(&class_name)?;
    let args = self.decode_args(&ArgumentFields::read(payload)?, cx)?;
    let deploy = DeployFormat::decode(&payload.nested(2), &*self.serialization()?, cx)?;
    let props = self.factories.props(&class_name, args)?;
    // `Props(deploy, actorClass, args)`: what the factory deploys with does not count (line 222).
    Ok(props.with_replaced_deploy(&deploy))
  }

  fn check_class(&self, class_name: &str) -> Result<(), RemoteDeploymentError> {
    match self.allow_list.admission(self.factories.canonical_name(class_name)) {
      | DeploymentAdmission::Admitted => Ok(()),
      | DeploymentAdmission::NotRegistered => {
        Err(RemoteDeploymentError::NotRegistered { class_name: String::from(class_name) })
      },
      | DeploymentAdmission::NotAllowed => {
        let error = RemoteDeploymentError::NotAllowed {
          class_name: String::from(class_name),
          allowed_class_names: self.allow_list.allowed_class_names(),
        };
        self.report(class_name, &error);
        Err(error)
      },
    }
  }

  /// Logs a refusal under the security marker (`DaemonMsgCreateSerializer.scala:248-254`).
  fn report(&self, class_name: &str, error: &RemoteDeploymentError) {
    let Some(stream) = self.system.event_stream() else {
      return;
    };
    let dead_letters = self.system.dead_letters();
    let path = dead_letters.path();
    let root = path.root();
    let address = root.address();
    let source = format!("DaemonMsgCreateSerializer({}://{})", address.protocol(), address.system());
    LogMarkerAdapter::new(stream, &source, LogClass::new(0)).error(
      LogMarker::security(),
      error,
      &format!(
        "Received command to create remote Actor, but class [{class_name}] is not allow-listed! Rejected before \
         deserializing the constructor arguments."
      ),
    );
  }

  fn decode_args(
    &self,
    fields: &ArgumentFields<'_>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Vec<Message>, SerializationError> {
    let args = fields.args.iter().zip(&fields.manifests);
    match fields.layout() {
      | ArgumentLayout::Uneven => Err(fields.uneven().into()),
      | ArgumentLayout::ClassNames => {
        args.map(|(bytes, class_name)| self.decode_by_class_name(bytes, class_name, cx)).collect()
      },
      | ArgumentLayout::SerializerIds => args
        .zip(fields.serializer_ids.iter().zip(&fields.has_manifest))
        .map(|((bytes, manifest), (id, has_manifest))| {
          let manifest = if *has_manifest == 0 { "" } else { manifest };
          cx.deserialize_nested(bytes, SerializerId::new(*id as u32 as i32), manifest)
        })
        .collect(),
    }
  }

  /// Reads an argument with the serializer that is bound to the class it names
  /// (`DaemonMsgCreateSerializer.scala:292-319`). There is no Java serialization to fall back to.
  fn decode_by_class_name(
    &self,
    bytes: &[u8],
    class_name: &str,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    if bytes.is_empty() && class_name == "null" {
      return Ok(NullSerializer::null_message());
    }
    let serialization = self.serialization()?;
    let class = serialization.types().by_name(class_name).ok_or_else(|| {
      SerializationError::new(
        SerializationErrorKind::NotSerializable,
        format!("No type is registered for class [{class_name}]"),
      )
    })?;
    let read = cx.deserialize_nested(bytes, serialization.serializer_for(class)?.identifier(), class_name)?;
    let is_instance =
      serialization.types().for_message(&read).is_some_and(|own| serialization.types().is_assignable_from(class, own));
    if is_instance {
      Ok(read)
    } else {
      Err(SerializationError::new(
        SerializationErrorKind::IllegalArgument,
        format!("Can't deserialize to [{class_name}], got [{}]", read.payload_type_name()),
      ))
    }
  }
}

impl<'a> ArgumentFields<'a> {
  /// Reads the fields. A number may be written alone or packed with others.
  fn read(payload: &ControlPayload<'a>) -> Result<Self, SerializationError> {
    let mut fields = Self::default();
    let mut is_packed_well = true;
    let visited = payload.for_each_field(|field, message| {
      let value = message.get(field.value_start..field.value_end).unwrap_or_default();
      match (field.key.field(), field.key.wire_type()) {
        | (4, WireType::LengthDelimited) => fields.args.push(value),
        | (5, WireType::LengthDelimited) => fields.manifests.push(String::from_utf8_lossy(value).into_owned()),
        | (6, WireType::Varint) => fields.serializer_ids.push(field.value),
        | (7, WireType::Varint) => fields.has_manifest.push(field.value),
        | (6, WireType::LengthDelimited) => is_packed_well &= Self::unpack(value, &mut fields.serializer_ids),
        | (7, WireType::LengthDelimited) => is_packed_well &= Self::unpack(value, &mut fields.has_manifest),
        | _ => {},
      }
    });
    let invalid = |reason: &str| WireFields::new("PropsData", payload).invalid(reason);
    visited.map_err(|error| invalid(&format!("{error:?}")))?;
    if is_packed_well {
      Ok(fields)
    } else {
      Err(invalid("malformed packed numbers"))
    }
  }

  fn unpack(bytes: &[u8], numbers: &mut Vec<u64>) -> bool {
    let mut position = 0;
    while position < bytes.len() {
      let Some(read) = Varint::decode(bytes, position) else {
        return false;
      };
      numbers.push(read.value);
      position = read.next;
    }
    true
  }

  const fn layout(&self) -> ArgumentLayout {
    ArgumentLayout::of(self.args.len(), self.manifests.len(), self.serializer_ids.len(), self.has_manifest.len())
  }

  /// Names the first field whose length differs, compared as Pekko does.
  fn uneven(&self) -> RemoteDeploymentError {
    let manifests = ("manifests", self.manifests.len());
    let (expected, others) = if self.serializer_ids.is_empty() {
      (self.args.len(), [manifests; 3])
    } else {
      (self.serializer_ids.len(), [("args", self.args.len()), manifests, ("hasManifest", self.has_manifest.len())])
    };
    let (field, count) = others.into_iter().find(|(_, count)| *count != expected).unwrap_or(manifests);
    RemoteDeploymentError::UnevenArguments { expected, field, count }
  }
}

impl Serializer for DaemonMsgCreateSerializer {
  fn identifier(&self) -> SerializerId {
    self.identifier
  }

  fn class_name(&self) -> &str {
    Self::NAME
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let Some(create) = message.downcast_ref::<DaemonMsgCreate>() else {
      return Err(SerializationError::new(
        SerializationErrorKind::IllegalArgument,
        format!(
          "Can't serialize a non-DaemonMsgCreate message using DaemonMsgCreateSerializer [{}]",
          message.payload_type_name()
        ),
      ));
    };
    self.encode(create)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _manifest: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.decode(bytes, cx).map(Message::new)
  }
}
