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

use fraktor_distributed_data_kernel_domain::pruning_state::AddressedNode;

/// Port and uid of a node on one host. The derived order compares the address and then the signed uid, as
/// `Member.scala:352-356` does.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Node {
  pub port: u16,
  pub uid: i64,
}

impl AddressedNode for Node {
  type Address = u16;

  fn address(&self) -> &u16 {
    &self.port
  }
}

pub const NODE_1: Node = Node { port: 7354, uid: 1 };
pub const NODE_2: Node = Node { port: 7355, uid: 2 };
pub const NODE_3: Node = Node { port: 7356, uid: 3 };
pub const NODE_4: Node = Node { port: 7357, uid: 4 };
