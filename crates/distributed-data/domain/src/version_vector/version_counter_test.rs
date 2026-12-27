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

use super::VersionCounter;

#[test]
fn the_versions_wrap_after_the_highest_one() {
  let mut counter = VersionCounter { next: i64::MAX };
  assert_eq!(counter.take().get(), i64::MAX);
  assert_eq!(counter.take().get(), i64::MIN);
  assert_eq!(counter.take().get(), i64::MIN + 1);
}
