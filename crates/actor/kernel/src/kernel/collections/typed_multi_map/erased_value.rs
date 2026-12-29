// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A value of a typed multi-map without its type.

use core::{any::Any, fmt::Debug};

/// A value that can be compared with a value of any type, as every value on the
/// JVM can.
pub(super) trait ErasedValue: Any + Debug + Send + Sync {
  /// Whether `other` has the type of this value and equals it.
  fn is_equal_to(&self, other: &dyn Any) -> bool;
}

impl<V: Any + Debug + Eq + Send + Sync> ErasedValue for V {
  fn is_equal_to(&self, other: &dyn Any) -> bool {
    other.downcast_ref::<V>() == Some(self)
  }
}
