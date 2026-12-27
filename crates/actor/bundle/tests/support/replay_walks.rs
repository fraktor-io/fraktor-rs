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

//! The walks that a replay takes through a model.

use quint_connect::runner::{Config, RunConfig};

/// Random walks of the module `main` of `spec` that take the steps of the action
/// `step`.
pub fn walks(
  (spec, main, seed): (&str, &str, &str),
  step: &str,
  (samples, steps): (usize, usize),
) -> Config<RunConfig> {
  let gen_config = RunConfig {
    spec: spec.to_string(),
    main: Some(main.to_string()),
    init: None,
    step: Some(step.to_string()),
    max_samples: Some(samples),
    max_steps: Some(steps),
    seed: seed.to_string(),
  };
  Config { test_name: format!("{main}::{step}"), gen_config }
}
