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
pub(crate) struct Row<S> {
  pub(crate) action: String,
  #[serde(flatten)]
  pub(crate) state: S,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Mismatch<S> {
  pub(crate) step: usize,
  pub(crate) action: String,
  pub(crate) actual: S,
  pub(crate) expected: S,
}

pub(crate) fn load<S: DeserializeOwned>(fixture: &str) -> BTreeMap<String, Vec<Row<S>>> {
  let runs: BTreeMap<String, Vec<Row<S>>> = serde_json::from_str(fixture).expect("decode Quint fixture");
  assert!(!runs.is_empty(), "fixture must contain at least one run");
  runs
}

pub(crate) fn mismatch<S: Clone + Eq>(rows: &[Row<S>], mut apply: impl FnMut(&str) -> S) -> Option<Mismatch<S>> {
  assert!(rows.len() > 1, "run must include an action after initialization");
  for (step, row) in rows.iter().enumerate() {
    let actual = apply(&row.action);
    if actual != row.state {
      return Some(Mismatch { step, action: row.action.clone(), actual, expected: row.state.clone() });
    }
  }
  None
}

/// Splits `name(arg, ...)` into its name and its top-level arguments.
pub(crate) fn call(action: &str) -> (&str, Vec<&str>) {
  let Some(open) = action.find('(') else {
    return (action, Vec::new());
  };
  let inner = &action[open + 1..action.len() - 1];
  let mut args = Vec::new();
  let (mut depth, mut start) = (0_i32, 0);
  for (index, ch) in inner.char_indices() {
    match ch {
      | '(' | '{' => depth += 1,
      | ')' | '}' => depth -= 1,
      | ',' if depth == 0 => {
        args.push(inner[start..index].trim());
        start = index + 1;
      },
      | _ => {},
    }
  }
  if !inner.trim().is_empty() {
    args.push(inner[start..].trim());
  }
  (&action[..open], args)
}
