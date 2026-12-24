// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the registry of extensions finds an extension by.

use alloc::string::{String, ToString};
use core::any::TypeId;

use super::ExtensionId;

/// The type of an extension id, and the name that tells ids of one type apart.
#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct ExtensionKey {
  id_type: TypeId,
  instance_name: String,
}

impl ExtensionKey {
  pub(crate) fn of<E: ExtensionId>(id: &E) -> Self {
    Self { id_type: TypeId::of::<E>(), instance_name: id.instance_name().to_string() }
  }

  pub(crate) fn of_type<T: 'static>() -> Self {
    Self { id_type: TypeId::of::<T>(), instance_name: String::new() }
  }
}
