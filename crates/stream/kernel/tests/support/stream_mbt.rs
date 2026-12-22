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

use std::collections::BTreeMap;

use serde::{de::DeserializeOwned, Deserialize};

#[derive(Deserialize)]
pub(crate) struct Row<A, S> {
  action: A,
  #[serde(flatten)]
  state: S,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Mismatch<A, S> {
  pub(crate) step: usize,
  pub(crate) action: A,
  pub(crate) actual: S,
  pub(crate) expected: S,
}

pub(crate) fn load<A: DeserializeOwned, S: DeserializeOwned>(fixture: &str) -> BTreeMap<String, Vec<Row<A, S>>> {
  let runs: BTreeMap<String, Vec<Row<A, S>>> = serde_json::from_str(fixture).expect("decode Quint fixture");
  assert!(!runs.is_empty(), "fixture must contain at least one run");
  runs
}

pub(crate) fn mismatch<A: Copy, S: Clone + Eq>(
  rows: &[Row<A, S>],
  mut apply: impl FnMut(A) -> S,
) -> Option<Mismatch<A, S>> {
  assert!(rows.len() > 1, "run must include an action after initialization");
  for (step, row) in rows.iter().enumerate() {
    let actual = apply(row.action);
    if actual != row.state {
      return Some(Mismatch { step, action: row.action, actual, expected: row.state.clone() });
    }
  }
  None
}
