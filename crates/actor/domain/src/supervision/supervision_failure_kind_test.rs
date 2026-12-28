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

use super::SupervisionFailureKind;

#[test]
fn failure_kind_predicates_match_exact_variants() {
  assert!(SupervisionFailureKind::PostRestart.is_post_restart());
  assert!(!SupervisionFailureKind::DeathPact.is_post_restart());
  assert!(SupervisionFailureKind::Initialization.is_initialization());
  assert!(!SupervisionFailureKind::MessageHandling.is_initialization());
}
