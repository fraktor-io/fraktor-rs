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

extern crate std;

use fraktor_actor_kernel::kernel::actor::deploy::Scope;
use portable_atomic::AtomicBool;

use super::{StreamSupervisor, SupervisorAborts};
use crate::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  materializer::RetainedRegistry,
  sync::{Arc, LockCell},
};

#[test]
fn supervisor_props_sets_local_deploy_dispatcher_and_stream_mailbox() {
  let default_props = StreamSupervisor::supervisor_props(
    &Attributes::defaults(),
    Arc::new(LockCell::new(SupervisorAborts::new())),
    Arc::new(AtomicBool::new(false)),
    Arc::new(RetainedRegistry::new()),
  );
  assert_eq!(default_props.deploy().scope, Scope::Local.into());
  assert_eq!(default_props.dispatcher(), Some(DispatcherAttribute::DEFAULT_DISPATCHER));
  assert_eq!(default_props.mailbox(), Some(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME));

  let custom_attributes = Attributes::none().and_attribute(DispatcherAttribute::new("custom-stream-dispatcher"));
  let custom_props = StreamSupervisor::supervisor_props(
    &custom_attributes,
    Arc::new(LockCell::new(SupervisorAborts::new())),
    Arc::new(AtomicBool::new(false)),
    Arc::new(RetainedRegistry::new()),
  );
  assert_eq!(custom_props.deploy().scope, Scope::Local.into());
  assert_eq!(custom_props.dispatcher(), Some("custom-stream-dispatcher"));
  assert_eq!(custom_props.mailbox(), Some(DispatcherAttribute::STREAM_MAILBOX_CONFIG_NAME));
}
