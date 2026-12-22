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

use super::GroupRouteeSource;

#[test]
fn prefers_local_reachable_when_enabled_and_present() {
  assert_eq!(GroupRouteeSource::select(true, true, true, false), GroupRouteeSource::LocalReachable);
  assert_eq!(GroupRouteeSource::select(true, true, true, true), GroupRouteeSource::LocalReachable);
}

#[test]
fn uses_all_reachable_when_local_preference_disabled_or_no_local_present() {
  assert_eq!(GroupRouteeSource::select(false, true, true, true), GroupRouteeSource::AllReachable);
  assert_eq!(GroupRouteeSource::select(false, false, true, true), GroupRouteeSource::AllReachable);
  assert_eq!(GroupRouteeSource::select(true, false, true, true), GroupRouteeSource::AllReachable);
  assert_eq!(GroupRouteeSource::select(true, false, true, false), GroupRouteeSource::AllReachable);
}

#[test]
fn falls_back_to_all_instances_only_when_reachable_is_empty_and_allowed() {
  assert_eq!(GroupRouteeSource::select(false, false, false, true), GroupRouteeSource::AllInstances);
  assert_eq!(GroupRouteeSource::select(true, false, false, true), GroupRouteeSource::AllInstances);
  assert_eq!(GroupRouteeSource::select(false, false, false, false), GroupRouteeSource::AllReachable);
  assert_eq!(GroupRouteeSource::select(true, false, false, false), GroupRouteeSource::AllReachable);
}
