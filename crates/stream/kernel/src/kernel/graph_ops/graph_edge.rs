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

//! Wire between an outlet and an inlet of a [`GraphDsl`](super::GraphDsl).

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GraphEdge {
  pub(crate) from_stage: usize,
  pub(crate) from_port: usize,
  pub(crate) to_stage: usize,
  pub(crate) to_port: usize,
}

impl GraphEdge {
  pub(crate) const fn offset(self, by: usize) -> Self {
    Self {
      from_stage: self.from_stage + by,
      from_port: self.from_port,
      to_stage: self.to_stage + by,
      to_port: self.to_port,
    }
  }
}
