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

use core::cmp::Ordering;

use super::{DifferentDataCenters, UpNumber};

/// What decides whether one member is older than another.
pub(super) struct AgeComparison {
  pub(super) same_data_center: bool,
  pub(super) up_number: Option<UpNumber>,
  pub(super) other_up_number: Option<UpNumber>,
  /// How the address compares with the other one, without the uid.
  pub(super) address: Ordering,
}

impl AgeComparison {
  /// `Member.scala:83-92`.
  pub(super) const fn is_older(&self) -> Result<bool, DifferentDataCenters> {
    if !self.same_data_center {
      return Err(DifferentDataCenters);
    }
    Ok(match UpNumber::compare_rise(self.up_number, self.other_up_number) {
      | Ordering::Less => true,
      | Ordering::Equal => matches!(self.address, Ordering::Less),
      | Ordering::Greater => false,
    })
  }
}
