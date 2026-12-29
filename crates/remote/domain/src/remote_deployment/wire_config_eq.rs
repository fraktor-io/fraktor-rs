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

//! Equality of configurations sent by the miscellaneous message serializer.

/// Compares configuration roots by value (`MiscMessageSerializerSpec.scala:127-128,195-205`).
///
/// The concise JSON encoder gives `2.0` and `2` the same bytes and keeps `"2"` distinct.
/// A root that cannot be encoded is equal only to itself.
#[must_use]
pub fn wire_config_eq<Root: PartialEq, Bytes: PartialEq, Error>(
  left: &Root,
  right: &Root,
  encode: impl Fn(&Root) -> Result<Bytes, Error>,
) -> bool {
  left == right || matches!((encode(left), encode(right)), (Ok(a), Ok(b)) if a == b)
}
