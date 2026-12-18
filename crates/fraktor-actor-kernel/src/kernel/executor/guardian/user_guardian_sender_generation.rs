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

/// Identifies the failure sender record that `/user` holds during a receive.
#[derive(Clone, Copy)]
pub(in crate::kernel::executor) struct UserGuardianSenderGeneration(u64);

impl UserGuardianSenderGeneration {
  pub(in crate::kernel::executor) const fn initial() -> Self {
    Self(0)
  }

  pub(in crate::kernel::executor) fn advance(&mut self) {
    self.0 += 1;
  }

  pub(in crate::kernel::executor) fn matches(self, started_with: Self) -> bool {
    self.0 == started_with.0
  }
}
