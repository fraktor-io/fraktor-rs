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

//! The number that names one run of a mailbox.

/// Names one run of a mailbox: a mailbox never gives the same number twice.
///
/// Only [`WaitingRunWord`](super::WaitingRunWord) makes one, when the mailbox
/// draws it.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct RunNumber(u64);

impl RunNumber {
  pub(super) const fn new(number: u64) -> Self {
    Self(number)
  }

  pub(super) const fn get(self) -> u64 {
    self.0
  }
}
