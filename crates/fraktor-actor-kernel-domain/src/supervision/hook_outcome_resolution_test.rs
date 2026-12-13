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

use super::HookOutcomeResolution;

#[test]
fn resolve_covers_all_eight_boolean_combinations() {
  assert_eq!(HookOutcomeResolution::resolve(false, false, false), HookOutcomeResolution::Completed);
  assert_eq!(HookOutcomeResolution::resolve(false, false, true), HookOutcomeResolution::Completed);
  assert_eq!(HookOutcomeResolution::resolve(false, true, false), HookOutcomeResolution::ActorError);
  assert_eq!(HookOutcomeResolution::resolve(false, true, true), HookOutcomeResolution::DeathPact);
  assert_eq!(HookOutcomeResolution::resolve(true, false, false), HookOutcomeResolution::Panic);
  assert_eq!(HookOutcomeResolution::resolve(true, false, true), HookOutcomeResolution::DeathPact);
  assert_eq!(HookOutcomeResolution::resolve(true, true, false), HookOutcomeResolution::Panic);
  assert_eq!(HookOutcomeResolution::resolve(true, true, true), HookOutcomeResolution::DeathPact);
}

#[test]
fn is_failed_matches_non_completed_variants() {
  assert!(!HookOutcomeResolution::Completed.is_failed());
  assert!(HookOutcomeResolution::Panic.is_failed());
  assert!(HookOutcomeResolution::ActorError.is_failed());
  assert!(HookOutcomeResolution::DeathPact.is_failed());
}
