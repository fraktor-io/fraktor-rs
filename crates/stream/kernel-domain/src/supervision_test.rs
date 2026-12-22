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

use super::{SupervisionDirective, SupervisionOutcome};

#[test]
fn each_directive_selects_a_distinct_stage_outcome() {
  assert_eq!(SupervisionOutcome::resolve(SupervisionDirective::Stop), SupervisionOutcome::FailStage);
  assert_eq!(SupervisionOutcome::resolve(SupervisionDirective::Resume), SupervisionOutcome::DropAndPull);
  assert_eq!(SupervisionOutcome::resolve(SupervisionDirective::Restart), SupervisionOutcome::ResetAndPull);
}
