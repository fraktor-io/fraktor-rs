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

//! Unit tests for [`RestartLimit`](super::RestartLimit).

use crate::kernel::actor::supervision::RestartLimit;

mod restart_permission_mbt_test;
mod restart_window_mbt_test;

#[test]
fn the_domain_allowance_keeps_the_maximum() {
  assert_eq!(RestartLimit::new(3).retry_limit().maximum(), Some(3));
  assert_eq!(RestartLimit::new(0).retry_limit().maximum(), Some(0));
  assert_eq!(RestartLimit::unlimited().retry_limit().maximum(), None);
}
