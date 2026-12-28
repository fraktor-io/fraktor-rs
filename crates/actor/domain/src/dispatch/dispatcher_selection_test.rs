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

use super::{DispatcherRef, DispatcherSelection};

#[test]
fn a_deployment_can_explicitly_override_props_with_the_default_dispatcher() {
  assert_eq!(
    DispatcherSelection::resolve_for_actor(true, DispatcherRef::Default, DispatcherRef::BlockingIo),
    DispatcherSelection::FromDeploy,
  );
}

#[test]
fn a_custom_props_dispatcher_is_kept_without_a_deployment_override() {
  assert_eq!(
    DispatcherSelection::resolve_for_actor(false, DispatcherRef::NotGiven, DispatcherRef::Custom),
    DispatcherSelection::FromProps,
  );
  assert_eq!(
    DispatcherSelection::resolve_for_actor(true, DispatcherRef::NotGiven, DispatcherRef::Custom),
    DispatcherSelection::FromProps,
  );
}

#[test]
fn the_user_guardian_keeps_an_explicit_custom_dispatcher() {
  assert_eq!(DispatcherSelection::resolve_for_user_guardian(DispatcherRef::Custom), DispatcherSelection::FromProps);
}
