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

use super::{DifferentDataCenters, MemberStatus};

/// What decides which of two views of a member a merge keeps.
pub(super) struct MergeComparison {
  pub(super) status: MemberStatus,
  pub(super) other_status: MemberStatus,
  /// Whether the first view is older. It counts only when the statuses are the same.
  pub(super) older: Result<bool, DifferentDataCenters>,
}

impl MergeComparison {
  /// Whether the first view is kept (`Member.scala:205-228`).
  pub(super) const fn keeps_first(&self) -> Result<bool, DifferentDataCenters> {
    let (priority, other_priority) = (self.status.merge_priority(), self.other_status.merge_priority());
    if priority == other_priority {
      self.older
    } else {
      Ok(priority > other_priority)
    }
  }
}
