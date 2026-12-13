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

//! Trait implemented by all stream attributes (`Attributes.Attribute`, `Attributes.scala:386-399`).

use core::{
  any::{Any, TypeId},
  fmt::Debug,
};

use fraktor_stream_kernel_domain::attributes::AttributeKind;

/// Trait for built-in and user-defined stream attributes.
pub trait Attribute: Debug + Send + Sync + 'static {
  /// Returns a type-erased reference for downcasting.
  fn as_any(&self) -> &dyn Any;

  /// Returns the concrete [`TypeId`] of this attribute.
  fn attribute_type_id(&self) -> TypeId {
    TypeId::of::<Self>()
  }

  /// Classifies this attribute for pure domain priority and async checks.
  fn attribute_kind(&self) -> AttributeKind {
    AttributeKind::Custom
  }

  /// Returns `true` when this attribute is a mandatory attribute (`MandatoryAttribute`).
  fn is_mandatory(&self) -> bool {
    false
  }
}
