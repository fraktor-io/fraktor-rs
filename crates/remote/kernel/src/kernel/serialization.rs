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

//! Remote serializers wired to `fraktor-actor-kernel`'s serialization framework.

mod actor_ref_format;
mod actor_ref_resolve_cache;
mod actor_ref_resolve_caches;
pub mod artery;
mod artery_message_serializer;
mod artery_serialization_setup;
mod compression_limits;
mod java_optional;
mod marker_identity;
mod message_container_serializer;
mod message_serializer;
mod misc_message_serializer;
mod payload_support;
pub mod protobuf;
pub mod remote_deployment;
mod router_format;
mod serialized_message;
mod serializer_failure;
mod serializer_identities;
mod system_message_serializer;
pub mod throwable;
mod throwable_not_serializable_error;
mod wire_fields;

pub(crate) use actor_ref_resolve_cache::{ActorRefResolveCache, RemoteDaemonLookup};
pub use artery_message_serializer::ArteryMessageSerializer;
pub use artery_serialization_setup::ArterySerializationSetup;
pub use compression_limits::CompressionLimits;
pub use java_optional::JavaOptional;
pub(crate) use marker_identity::MarkerIdentity;
pub use message_container_serializer::MessageContainerSerializer;
pub use message_serializer::MessageSerializer;
pub use misc_message_serializer::MiscMessageSerializer;
pub use serialized_message::SerializedMessage;
pub(crate) use serializer_failure::{catch_panic, SerializerFailure};
pub(crate) use serializer_identities::SerializerIdentities;
pub use system_message_serializer::SystemMessageSerializer;
pub use throwable_not_serializable_error::ThrowableNotSerializableError;
