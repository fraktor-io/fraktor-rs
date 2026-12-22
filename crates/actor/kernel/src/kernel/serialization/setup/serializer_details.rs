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

//! A programmatically provided serializer and its optional direct bindings.

use alloc::{string::String, vec::Vec};

use crate::kernel::sync::Arc;

use super::super::{SerializableType, Serializer};

/// Provides a serializer under an alias and optionally binds concrete types to it.
pub struct SerializerDetails {
  pub(in super::super) alias: String,
  pub(in super::super) serializer: Arc<dyn Serializer>,
  pub(in super::super) use_for: Vec<SerializableType>,
}

impl SerializerDetails {
  /// Associates an instance and its direct bindings with an alias.
  /// Each binding must match a type registered in the system's [`SerializableTypes`](super::super::SerializableTypes).
  pub fn new(alias: &str, serializer: Arc<dyn Serializer>, use_for: Vec<SerializableType>) -> Self {
    Self { alias: String::from(alias), serializer, use_for }
  }
}
