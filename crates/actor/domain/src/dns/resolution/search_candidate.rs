// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One of the names that a resolution asks for.

/// A name that a resolution asks for, told apart from the others by how it is made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearchCandidate {
  /// The name as it was given.
  Given,
  /// The name followed by the search domain at this index of the configured ones.
  WithSearchDomain(usize),
}
