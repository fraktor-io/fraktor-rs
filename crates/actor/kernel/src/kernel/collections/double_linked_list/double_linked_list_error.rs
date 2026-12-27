// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The failure of a call that names a node of a doubly linked list.

use core::{error::Error, fmt};

/// Why a [`DoubleLinkedList`](super::DoubleLinkedList) refused a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DoubleLinkedListError {
  /// The id names no node of this list: the node was removed, or the id came
  /// from another list. Pekko's list would follow the stale links of the node
  /// (`DoubleLinkedList.scala`).
  NodeNotInList,
}

impl fmt::Display for DoubleLinkedListError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NodeNotInList => f.write_str("the node is not in this list"),
    }
  }
}

impl Error for DoubleLinkedListError {}
