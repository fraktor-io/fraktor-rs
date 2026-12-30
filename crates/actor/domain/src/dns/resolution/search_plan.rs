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

//! The order of the names that a resolution asks for.

use super::SearchCandidate;

#[cfg(test)]
#[path = "search_plan_test.rs"]
mod tests;

/// The names that a resolution asks each name server for, in their order.
///
/// Mirrors `namesToResolve` of `AsyncDnsResolver.DnsResolutionActor`: the given name together with each
/// search domain, in the configured order, and the given name itself before or after all of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SearchPlan {
  search_domains: usize,
  given_first: bool,
}

impl SearchPlan {
  /// Plans the names for a given name with `dots` dots and this many `search_domains`.
  ///
  /// A name with at least `ndots` dots is taken for a fully qualified one and comes first. Otherwise it
  /// comes last.
  #[must_use]
  pub const fn new(dots: usize, ndots: i32, search_domains: usize) -> Self {
    Self { search_domains, given_first: ndots <= 0 || dots >= ndots as usize }
  }

  /// Returns the name at `index`, or `None` after the last one.
  #[must_use]
  pub const fn candidate(self, index: usize) -> Option<SearchCandidate> {
    if self.given_first {
      if index == 0 {
        Some(SearchCandidate::Given)
      } else if index <= self.search_domains {
        Some(SearchCandidate::WithSearchDomain(index - 1))
      } else {
        None
      }
    } else if index < self.search_domains {
      Some(SearchCandidate::WithSearchDomain(index))
    } else if index == self.search_domains {
      Some(SearchCandidate::Given)
    } else {
      None
    }
  }

  /// Returns whether a name follows the one at `index`.
  pub(super) const fn has_name_after(self, index: usize) -> bool {
    index < self.search_domains
  }
}
