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

//! One message type of a [`ProtobufTypeRegistry`](super::ProtobufTypeRegistry).

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::{any::Any, fmt};

use fraktor_actor_kernel::kernel::{
  drop_one_by_one::DropOneByOne, message::Message, serialization::SerializableTypes, sync::Arc,
};

use super::protobuf_serializer_error::ProtobufSerializerError;

type Writer = dyn Fn(&Message) -> Result<Vec<u8>, String> + Send + Sync;
type Parser = dyn Fn(&[u8]) -> Result<Message, String> + Send + Sync;

/// What Pekko finds by reflection: the name of a class, its parents, `toByteArray` and `parseFrom`.
#[derive(Clone)]
pub(super) struct ProtobufType {
  name: String,
  parents: Vec<String>,
  has: fn(&Message) -> bool,
  register: fn(&mut SerializableTypes, &str),
  /// Always there, as `parser` is. The drop of what either of them captured may panic.
  writer: DropOneByOne<Option<Arc<Writer>>>,
  parser: DropOneByOne<Option<Arc<Parser>>>,
}

impl ProtobufType {
  pub(super) fn new<T, W, P>(
    name: &str,
    parents: &[&str],
    write: impl Fn(&T) -> Result<Vec<u8>, W> + Send + Sync + 'static,
    parse: impl Fn(&[u8]) -> Result<T, P> + Send + Sync + 'static,
  ) -> Self
  where
    T: Any + Send + Sync,
    W: fmt::Display,
    P: fmt::Display,
  {
    let writer = move |message: &Message| match message.downcast_ref::<T>() {
      | Some(value) => write(value).map_err(|cause| cause.to_string()),
      | None => Err(format!("class [{}] cannot be cast to it", message.payload_type_name())),
    };
    let parser = move |bytes: &[u8]| parse(bytes).map(Message::new).map_err(|cause| cause.to_string());
    Self {
      name: name.to_string(),
      parents: parents.iter().map(ToString::to_string).collect(),
      has: Message::is::<T>,
      register: |types, name| {
        types.register::<T>(name);
      },
      writer: DropOneByOne(Some(Arc::from(Box::new(writer) as Box<Writer>))),
      parser: DropOneByOne(Some(Arc::from(Box::new(parser) as Box<Parser>))),
    }
  }

  pub(super) fn name(&self) -> &str {
    &self.name
  }

  /// The names of the superclass and of the interfaces, without their own parents.
  pub(super) fn parents(&self) -> &[String] {
    &self.parents
  }

  /// Returns whether `message` is a value of the type.
  pub(super) fn has(&self, message: &Message) -> bool {
    (self.has)(message)
  }

  /// Names the type for bindings and manifests.
  pub(super) fn register_in(&self, types: &mut SerializableTypes) {
    (self.register)(types, &self.name);
  }

  /// Declares the parents of the type. A parent that no one has named by now is an abstract type.
  pub(super) fn declare_parents_in(&self, types: &mut SerializableTypes) {
    for parent in &self.parents {
      if types.by_name(parent).is_none() {
        types.register_abstract(parent);
      }
      types.declare_subclass(&self.name, parent);
    }
  }

  pub(super) fn write(&self, message: &Message) -> Result<Vec<u8>, ProtobufSerializerError> {
    let writer = self.writer.as_ref().expect("nobody takes the writer out");
    writer(message).map_err(|cause| ProtobufSerializerError::WriterFailed { class: self.name.clone(), cause })
  }

  pub(super) fn parse(&self, bytes: &[u8]) -> Result<Message, ProtobufSerializerError> {
    let parser = self.parser.as_ref().expect("nobody takes the parser out");
    parser(bytes).map_err(|cause| ProtobufSerializerError::ParserFailed { class: self.name.clone(), cause })
  }
}

impl fmt::Debug for ProtobufType {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("ProtobufType")
      .field("name", &self.name)
      .field("parents", &self.parents)
      .finish_non_exhaustive()
  }
}
