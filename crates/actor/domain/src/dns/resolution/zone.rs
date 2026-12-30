// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The zone following an IPv6 literal.

/// A percent sign needs at least one character. Only decimal signed-Int scopes are numeric.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Zone {
  Absent,
  Empty,
  Named,
  Number(u32),
}

impl Zone {
  pub(super) const fn after_percent(len: usize, decimal: bool, value: Option<u32>) -> Self {
    if len == 0 {
      return Self::Empty;
    }
    match value {
      | Some(number) if decimal && number <= 2_147_483_647 => Self::Number(number),
      | _ => Self::Named,
    }
  }
}
