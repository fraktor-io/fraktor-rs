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

//! The value type of each key type of a typed multi-map.

use core::{any::Any, fmt::Debug};

/// A type function from the key type `Q` to the type of its values.
///
/// Stands for the type constructor `K` of Pekko's `TypedMultiMap[T, K]`. A
/// type that maps `Key<V>` to `MyValue<V>` implements this trait for every
/// `Key<V>`, and a type that maps every key to a `String` implements it for all
/// key types.
pub trait TypeFunction<Q> {
  /// The type of the values that belong to `Q`.
  ///
  /// The bounds stand for the `equals` and `toString` that every value has on
  /// the JVM, and let one map hold values of several types.
  type Value: Any + Debug + Eq + Send + Sync;
}
