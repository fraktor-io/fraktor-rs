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

//! Serializer interfaces, typed configuration, and the classic serialization extension.
//!
//! Mirrors the serializers and extension in `org.apache.pekko.serialization`.

mod async_delegating_serializer;
mod async_serializer;
mod async_serializer_with_string_manifest;
mod byte_array_serializer;
mod byte_buffer_serializer;
mod deserialize_context;
mod error;
mod error_kind;
mod null_serializer;
mod primitive_serializers;
mod serializable_type;
mod serializable_types;
mod serialization_builder;
mod serialization_extension;
mod serialization_settings;
mod serialization_value;
mod serializer;
mod serializer_id;
mod serializer_registry;
mod serializer_with_string_manifest;
mod serializers;
pub mod setup;

pub use async_delegating_serializer::AsyncDelegatingSerializer;
pub use async_serializer::AsyncSerializer;
pub use async_serializer_with_string_manifest::AsyncSerializerWithStringManifest;
pub use byte_array_serializer::ByteArraySerializer;
pub use byte_buffer_serializer::ByteBufferSerializer;
pub use deserialize_context::DeserializeContext;
pub use error::SerializationError;
pub use error_kind::SerializationErrorKind;
pub use null_serializer::NullSerializer;
pub use serializable_type::SerializableType;
pub use serializable_types::SerializableTypes;
pub use serialization_extension::SerializationExtension;
pub use serialization_settings::SerializationSettings;
pub use serialization_value::Serialization;
pub use serializer::Serializer;
pub use serializer_id::SerializerId;
pub use serializer_with_string_manifest::SerializerWithStringManifest;
pub use serializers::Serializers;
