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

//! The configuration of `MiscMessageSerializerSpec.scala:41-50`.

use fraktor_actor_kernel::kernel::{actor::setup::ActorSystemSetup, serialization::SerializationSettings};
use fraktor_remote_kernel::kernel::serialization::throwable::ThrowableTypeRegistry;

use super::{BoundError, UnboundError};

/// Registers [`BoundError`] and [`UnboundError`], and binds the first one.
pub(crate) fn failure_setup() -> ActorSystemSetup {
  let registry = ThrowableTypeRegistry::default()
    .with_caused_type(BoundError::NAME, &[], BoundError::new, BoundError::caused)
    .with_type(UnboundError::NAME, &[], UnboundError::new);
  let bindings = SerializationSettings::default().with_binding(BoundError::NAME, "pekko-misc");
  ActorSystemSetup::empty().with_setup(registry).with_setup(bindings)
}
