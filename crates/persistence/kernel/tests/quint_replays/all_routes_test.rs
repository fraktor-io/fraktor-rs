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

//! Shows that `AllRoutes` covers every route and names one that answers alone, wherever it stands.

use std::panic::{catch_unwind, AssertUnwindSafe};

use fraktor_testkit_itf::replay::StepView;
use serde::{Deserialize, Serialize};

use crate::{
  all_routes::{AllRoutes, Routes, Subject},
  mbt_support_test::replay_mbt,
  port_route::Route,
};

const SPEC: &str = "../port/specs/interface/persistence_state_error_contract.qnt";
const RUNS: [(&str, usize); 1] = [("conflictRevisionsTest", 5)];

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Answer {
  conflict: bool,
}

/// Answers as the spec does, except on the route `liar`.
struct Classifier {
  liar: Option<Route>,
}

impl Subject for Classifier {
  type Output = Answer;
  type Route = Route;

  fn call(&mut self, route: Route, step: &dyn StepView) -> Answer {
    let conflict = step.action_taken() == "ClassifyConflict";
    Answer { conflict: conflict && self.liar != Some(route) }
  }
}

fn replay(liar: Option<Route>) {
  replay_mbt(SPEC, &RUNS, || AllRoutes::new(|_| Classifier { liar }));
}

#[test]
fn all_routes_are_listed_once() {
  let fields = |Route { registry, awaiting, deferred }: Route| [registry, awaiting, deferred].len();
  let mut routes = Route::all();
  routes.sort_unstable();
  routes.dedup();
  assert_eq!(routes.len(), 1 << fields(routes[0]));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_route_that_answers_alone_is_named() {
  replay(None);
  for liar in Route::all() {
    let failure = catch_unwind(AssertUnwindSafe(|| replay(Some(liar)))).expect_err("one route answers alone");
    let message = failure.downcast_ref::<String>().expect("a formatted message");
    assert!(message.starts_with("the routes disagree after ClassifyConflict: "), "{message}");
    for route in Route::all() {
      let answer = Answer { conflict: route != liar };
      assert!(message.contains(&format!("({route:?}, {answer:?})")), "{message}");
    }
  }
}
