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

//! Programmatic serialization setup: the serializers an actor system creates
//! at startup, and the context their factories receive.
//!
//! Mirrors `org.apache.pekko.serialization.SerializationSetup` and
//! `org.apache.pekko.serialization.SerializerDetails`.

mod serialization_setup;
mod serialization_setup_error;
mod serializer_details;
mod serializer_factory_context;

pub use serialization_setup::SerializationSetup;
pub(crate) use serialization_setup_error::SerializationSetupError;
pub use serializer_details::SerializerDetails;
pub use serializer_factory_context::SerializerFactoryContext;
