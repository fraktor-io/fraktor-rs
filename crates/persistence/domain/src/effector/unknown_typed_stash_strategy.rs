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

//! Invalid value of the typed persistence stash setting.

use core::{error::Error, fmt};

/// A value other than `drop` or `fail` (EventSourcedSettings.scala:57-61).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UnknownTypedStashStrategy<'a>(pub(super) &'a str);

impl fmt::Display for UnknownTypedStashStrategy<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Unknown value for stash-overflow-strategy: [")?;
    for c in self.0.chars().flat_map(char::to_lowercase) {
      write!(f, "{c}")?;
    }
    f.write_str("]")
  }
}

impl Error for UnknownTypedStashStrategy<'_> {}
