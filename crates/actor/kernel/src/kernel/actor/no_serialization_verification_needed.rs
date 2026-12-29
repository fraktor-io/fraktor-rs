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

//! The marker for messages that are never verified for serializability.

use core::any::Any;

/// Marks a message type that only travels between local actors, so that a
/// system with
/// [`with_serialize_messages`](crate::kernel::serialization::SerializationSettings::with_serialize_messages)
/// does not verify that it can be serialized.
///
/// Mirrors `org.apache.pekko.actor.NoSerializationVerificationNeeded`. Pekko
/// tests the marker with a type pattern at run time. Rust cannot test trait
/// membership at run time, so a type that implements this trait must also be
/// registered with
/// [`SerializableTypes::register_no_verification`](crate::kernel::serialization::SerializableTypes::register_no_verification).
pub trait NoSerializationVerificationNeeded: Any {}
