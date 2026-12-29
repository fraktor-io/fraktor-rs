// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Serializers for types that the original specs mark with `CborSerializable` or `JavaSerializable`.

use std::{any::Any, marker::PhantomData, sync::Arc};

use fraktor_actor_kernel::kernel::{
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, SerializationErrorKind, Serializer, SerializerId,
  },
};
use serde::{de::DeserializeOwned, Serialize};

/// Keeps values of one type as JSON.
struct JsonSerializer<T> {
  identifier: SerializerId,
  name: &'static str,
  values: PhantomData<fn() -> T>,
}

fn refused(cause: impl ToString) -> SerializationError {
  SerializationError::new(SerializationErrorKind::NotSerializable, cause.to_string())
}

impl<T: Any + Send + Sync + DeserializeOwned + Serialize> Serializer for JsonSerializer<T> {
  fn identifier(&self) -> SerializerId {
    self.identifier
  }

  fn class_name(&self) -> &str {
    self.name
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, message: &Message) -> Result<Vec<u8>, SerializationError> {
    let value = message.downcast_ref::<T>().ok_or_else(|| refused(format!("not a [{}]", self.name)))?;
    serde_json::to_vec(value).map_err(refused)
  }

  fn deserialize_binary(
    &self,
    bytes: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    serde_json::from_slice::<T>(bytes).map(Message::new).map_err(refused)
  }
}

/// Stores `A` and `B`, and no other type of a spec, as JSON.
pub(crate) fn json_serialization<A, B>(first: &'static str, second: &'static str) -> SerializationSetup
where
  A: Any + Send + Sync + DeserializeOwned + Serialize,
  B: Any + Send + Sync + DeserializeOwned + Serialize,
{
  SerializationSetup::new(move |cx| {
    let (a, b) = (cx.types().register::<A>(first), cx.types().register::<B>(second));
    vec![
      SerializerDetails::new(first, Arc::new(serializer::<A>(9_490, first)), vec![a]),
      SerializerDetails::new(second, Arc::new(serializer::<B>(9_491, second)), vec![b]),
    ]
  })
}

const fn serializer<T>(identifier: i32, name: &'static str) -> JsonSerializer<T> {
  JsonSerializer { identifier: SerializerId::new(identifier), name, values: PhantomData }
}
