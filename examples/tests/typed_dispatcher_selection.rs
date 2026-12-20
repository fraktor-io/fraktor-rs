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

//! Checks the workers that handle real messages in the dispatcher selection example.

use std::{num::NonZeroUsize, sync::Arc};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_examples::typed_props::{observe_dispatcher_selection, observe_dispatcher_with_mailbox};
use fraktor_testkit_typed::TestKitSettings;

#[test]
fn children_handle_messages_on_the_selected_dispatchers() {
  let workers = observe_dispatcher_selection(
    Arc::new(ChannelBoundary::new()),
    Arc::new(CondvarSignalFactory),
    Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN)),
    TestKitSettings::new().default_timeout(),
  )
  .expect("the system, parent and all children report the workers that ran them");

  let default = workers["system-default"];
  let parent = workers["parent"];
  assert_ne!(default, parent, "the named parent pool must have its own worker");
  let on_expected_worker = [
    workers["implicit-default"] == default,
    workers["explicit-default"] == default,
    workers["same-as-parent"] == parent,
    workers["from-config"] == parent,
  ];
  assert_eq!(on_expected_worker, [true; 4], "implicit default, explicit default, same as parent, from config");
}

#[test]
fn a_child_with_a_dispatcher_and_a_bounded_mailbox_honors_both() {
  let reports = observe_dispatcher_with_mailbox(
    Arc::new(ChannelBoundary::new()),
    Arc::new(CondvarSignalFactory),
    Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN)),
    TestKitSettings::new().default_timeout(),
  )
  .expect("the parent and the child report each round");

  let names: Vec<&str> = reports.iter().map(|(name, ..)| *name).collect();
  assert_eq!(names, ["parent", "child", "parent", "child"]);
  let parent_thread = reports[0].2;
  assert!(
    reports.iter().all(|(_, _, thread)| *thread == parent_thread),
    "every report must come from the parent's worker"
  );
  let delivered: Vec<u32> =
    reports.iter().filter(|(name, ..)| *name == "child").map(|(_, number, _)| *number).collect();
  assert_eq!(delivered, [1, 4], "a capacity-one mailbox drops 2 and 3 while the parent holds the only worker");
}
