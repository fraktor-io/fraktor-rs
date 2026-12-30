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

//! The policy to apply before the resolver notifies the askers.

/// Which policy governs the cache write for a successful resolution.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnswerCache {
  /// Apply the positive policy capped by the shortest record TTL, including a policy of Never.
  Positive,
  /// Cache the empty answer with the negative policy.
  Negative,
  /// Leave the cache untouched.
  Skip,
}

impl AnswerCache {
  /// Mirrors the two cache writes in `AsyncDnsResolver.receive`.
  #[must_use]
  pub const fn for_answer(empty: bool, negative_never: bool) -> Self {
    if !empty {
      Self::Positive
    } else if negative_never {
      Self::Skip
    } else {
      Self::Negative
    }
  }
}
