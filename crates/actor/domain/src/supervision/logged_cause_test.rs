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

use alloc::vec::Vec;

use super::super::InitializationWrapperKind;
use super::super::SupervisionFailureKind;
use super::LoggedCause;

const KINDS: [SupervisionFailureKind; 6] = [
  SupervisionFailureKind::Initialization,
  SupervisionFailureKind::Killed,
  SupervisionFailureKind::DeathPact,
  SupervisionFailureKind::MessageHandling,
  SupervisionFailureKind::PostRestart,
  SupervisionFailureKind::NonException,
];

const WRAPPERS: [InitializationWrapperKind; 5] = [
  InitializationWrapperKind::Creation,
  InitializationWrapperKind::CellCreation,
  InitializationWrapperKind::Whole,
  InitializationWrapperKind::Nameless,
  InitializationWrapperKind::Raised,
];

#[test]
fn only_an_initialization_failure_with_a_cause_logs_the_message_of_the_cause() {
  let mut underlying = Vec::new();
  for kind in KINDS {
    for has_underlying in [false, true] {
      if LoggedCause::of_message(kind, has_underlying) == LoggedCause::Underlying {
        underlying.push((kind, has_underlying));
      }
    }
  }
  assert_eq!(underlying, [(SupervisionFailureKind::Initialization, true)]);
}

#[test]
fn only_a_failed_start_with_a_thrown_value_keeps_that_value() {
  let mut underlying = Vec::new();
  for kind in KINDS {
    for wrapper in WRAPPERS {
      for has_value in [false, true] {
        if LoggedCause::of_value(kind, wrapper, has_value) == LoggedCause::Underlying {
          underlying.push((kind, wrapper, has_value));
        }
      }
    }
  }
  let initialization = SupervisionFailureKind::Initialization;
  assert_eq!(
    underlying,
    [
      (initialization, InitializationWrapperKind::Creation, true),
      (initialization, InitializationWrapperKind::CellCreation, true),
    ]
  );
}
