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

//! How the constructor arguments of a remote deployment are laid out on the wire.

/// The form of the parallel repeated fields of `PropsData` (`WireFormats.proto:76-89`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArgumentLayout {
  /// Each argument has a serializer id, a manifest, and a flag that says whether the manifest counts.
  SerializerIds,
  /// No argument has a serializer id: a node before 2.4 wrote the class names as manifests. A message
  /// without arguments looks the same.
  ClassNames,
  /// The fields differ in length, so no node wrote them (`DaemonMsgCreateSerializer.scala:232-244`).
  Uneven,
}

impl ArgumentLayout {
  /// Reads the layout from the lengths of the fields (`DaemonMsgCreateSerializer.scala:194-215`).
  #[must_use]
  pub const fn of(args: usize, manifests: usize, serializer_ids: usize, has_manifest: usize) -> Self {
    if manifests != args {
      Self::Uneven
    } else if serializer_ids == 0 {
      Self::ClassNames
    } else if serializer_ids == args && has_manifest == args {
      Self::SerializerIds
    } else {
      Self::Uneven
    }
  }
}
