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

use std::panic::resume_unwind;

use super::contain;

/// Panics when it is dropped, with a payload that does so one time less.
struct Panics(u32);

impl Drop for Panics {
  fn drop(&mut self) {
    if let Some(left) = self.0.checked_sub(1) {
      resume_unwind(Box::new(Panics(left)));
    }
  }
}

#[test]
fn a_payload_whose_drop_panics_again_and_again_is_contained() {
  for depth in 0..4 {
    contain(|| drop(Panics(depth)));
  }
}
