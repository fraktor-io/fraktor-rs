// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which cipher suite an enabled name stands for (`enabled-algorithms`, `reference.conf:1226-1235`).

/// What becomes of one name in `enabled-algorithms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CipherSuiteChoice {
  /// The cipher suite at this place among those that are available.
  Available(usize),
  /// No available cipher suite has the name, which refuses the settings.
  Missing,
}

impl CipherSuiteChoice {
  /// Chooses among the available cipher suites, where `has_name` tells of each whether it has the enabled name
  /// (`engine.setEnabledCipherSuites`, `ConfigSSLEngineProvider.scala:164`). The first one with the name counts.
  #[must_use]
  pub const fn of(has_name: &[bool]) -> Self {
    let mut index = 0;
    while index < has_name.len() {
      if has_name[index] {
        return Self::Available(index);
      }
      index += 1;
    }
    Self::Missing
  }
}
