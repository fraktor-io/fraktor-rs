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

//! The steps of a resolution.

use alloc::vec;
use alloc::vec::Vec;

use super::ResolutionState;
use crate::dns::resolution::SearchCandidate::{self, Given, WithSearchDomain};
use crate::dns::resolution::SearchPlan;

fn attempt(state: ResolutionState) -> (Option<SearchCandidate>, usize) {
  match state {
    | ResolutionState::Resolving(cursor) => (cursor.candidate(), cursor.server()),
    | ended => panic!("the resolution has ended: {ended:?}"),
  }
}

/// One search domain, asked before the given name.
fn started(servers: usize) -> ResolutionState {
  ResolutionState::start(SearchPlan::new(0, 1, 1), servers)
}

#[test]
fn an_empty_answer_goes_to_the_next_name_on_the_same_server() {
  let second = started(2).after_answer(true);
  assert_eq!(attempt(second), (Some(Given), 0));
  assert_eq!(second.after_answer(true), ResolutionState::Resolved);
}

#[test]
fn an_answer_with_records_ends_the_resolution() {
  assert_eq!(started(2).after_answer(false), ResolutionState::Resolved);
}

#[test]
fn a_failure_goes_back_to_the_first_name_on_the_next_server() {
  let second = started(2).after_answer(true).after_failure();
  assert_eq!(attempt(second), (Some(WithSearchDomain(0)), 1));
  assert_eq!(second.after_failure(), ResolutionState::Failed);
}

#[test]
fn a_resolution_without_a_server_fails_at_once() {
  assert_eq!(started(0), ResolutionState::Failed);
}

#[test]
fn a_resolution_that_has_ended_stays_as_it_is() {
  let steps: Vec<fn(ResolutionState) -> ResolutionState> =
    vec![|state| state.after_answer(true), |state| state.after_answer(false), ResolutionState::after_failure];
  for step in steps {
    assert_eq!(step(ResolutionState::Resolved), ResolutionState::Resolved);
    assert_eq!(step(ResolutionState::Failed), ResolutionState::Failed);
  }
}
