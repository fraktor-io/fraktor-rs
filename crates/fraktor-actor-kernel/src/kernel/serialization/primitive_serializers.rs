// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The built-in serializers for primitive values.
//!
//! Mirrors the serializers in Pekko's `serialization/PrimitiveSerializers.scala`.

mod boolean_serializer;
mod byte_string_serializer;
mod int_serializer;
mod long_serializer;
mod string_serializer;

pub(super) use boolean_serializer::BooleanSerializer;
pub(super) use byte_string_serializer::ByteStringSerializer;
pub(super) use int_serializer::IntSerializer;
pub(super) use long_serializer::LongSerializer;
pub(super) use string_serializer::StringSerializer;
