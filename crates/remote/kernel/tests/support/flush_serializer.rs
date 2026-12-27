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

//! A serializer that a system binds to `Flush` alone, with a manifest of its own.

use fraktor_actor_kernel::kernel::{
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, Serializer, SerializerId, SerializerWithStringManifest,
  },
};
use fraktor_remote_kernel::kernel::serialization::artery::Flush;
use std::{borrow::Cow, sync::Arc};

pub struct FlushSerializer;

impl FlushSerializer {
  pub const ID: u32 = 88;
  pub const MANIFEST: &'static str = "own-flush";

  pub fn setup() -> SerializationSetup {
    SerializationSetup::new(|cx| {
      let types = vec![cx.types().register::<Flush>("org.apache.pekko.remote.artery.Flush$")];
      vec![SerializerDetails::new("own-flush", Arc::new(Self), types)]
    })
  }
}

impl Serializer for FlushSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(Self::ID as i32)
  }
  fn class_name(&self) -> &str {
    "FlushSerializer"
  }
  fn include_manifest(&self) -> bool {
    true
  }
  fn as_string_manifest(&self) -> Option<&dyn SerializerWithStringManifest> {
    Some(self)
  }
  fn to_binary(&self, _: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }
  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    cx: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    self.deserialize_binary_with_manifest(bytes, Self::MANIFEST, cx)
  }
}

impl SerializerWithStringManifest for FlushSerializer {
  fn manifest(&self, _: &Message) -> Cow<'static, str> {
    Cow::Borrowed(Self::MANIFEST)
  }
  fn deserialize_binary_with_manifest(
    &self,
    _: &[u8],
    _: &str,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Message::new(Flush))
  }
}
