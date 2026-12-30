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

//! Where a resolution stands.

use super::{ResolutionState, SearchCandidate, SearchPlan};

/// The name and the name server of the current attempt.
///
/// Mirrors the arguments of `activelyResolving` of `AsyncDnsResolver.DnsResolutionActor`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ResolutionCursor {
  plan: SearchPlan,
  candidate: usize,
  server: usize,
  last_server: usize,
}

impl ResolutionCursor {
  /// Stands at the first name and the first name server.
  pub(super) const fn first(plan: SearchPlan, last_server: usize) -> Self {
    Self { plan, candidate: 0, server: 0, last_server }
  }

  /// Returns the name to ask for.
  #[must_use]
  pub const fn candidate(self) -> Option<SearchCandidate> {
    self.plan.candidate(self.candidate)
  }

  /// Returns the index of the name server to ask.
  #[must_use]
  pub const fn server(self) -> usize {
    self.server
  }

  /// Goes to the next name on the same name server, or ends with the answer that was got.
  pub(super) const fn after_answer(self, is_empty: bool) -> ResolutionState {
    if is_empty && self.plan.has_name_after(self.candidate) {
      ResolutionState::Resolving(Self { candidate: self.candidate + 1, ..self })
    } else {
      ResolutionState::Resolved
    }
  }

  /// Goes to the first name on the next name server, or fails when there is none.
  pub(super) const fn after_failure(self) -> ResolutionState {
    if self.server < self.last_server {
      ResolutionState::Resolving(Self { candidate: 0, server: self.server + 1, ..self })
    } else {
      ResolutionState::Failed
    }
  }
}
