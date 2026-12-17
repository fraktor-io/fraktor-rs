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

//! A concrete or abstract message type with a stable serialization name.

use core::any::TypeId;

use crate::kernel::sync::Arc;

/// A registered type that can be named in bindings and manifests.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SerializableType {
  pub(super) type_id: Option<TypeId>,
  pub(super) name: Arc<str>,
}

impl SerializableType {
  /// Returns the registered name of the type.
  pub fn name(&self) -> &str {
    &self.name
  }
}
