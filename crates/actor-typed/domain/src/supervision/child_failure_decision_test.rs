// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use super::ChildFailureDecision::{self, Restart, Stop};

const BOOLS: [bool; 2] = [false, true];

#[test]
fn only_an_unsupervised_classic_child_that_the_default_decider_keeps_restarts() {
  for supervised in BOOLS {
    for typed in BOOLS {
      for stops in BOOLS {
        let expected = if (supervised, typed, stops) == (false, false, false) { Restart } else { Stop };
        assert_eq!(ChildFailureDecision::decide(supervised, typed, stops), expected);
      }
    }
  }
}

#[test]
fn the_parent_logs_what_typed_supervision_has_not_handled() {
  assert!(ChildFailureDecision::should_parent_log(false));
  assert!(!ChildFailureDecision::should_parent_log(true));
}
