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

//! Checks the workers that handle real messages in the classic dispatcher selection example.

use std::{num::NonZeroUsize, sync::Arc, time::Duration};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_examples::classic_dispatcher_selection::observe_dispatcher_selection;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

#[test]
fn children_handle_messages_on_the_dispatchers_their_props_name() {
  let workers = observe_dispatcher_selection(
    Arc::new(ChannelBoundary::new()),
    Arc::new(CondvarSignalFactory),
    Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN)),
    TestTimeFactor::from_env().dilated(Duration::from_secs(3)),
  )
  .expect("the system, parent and all children report the workers that ran them");

  let default = workers["system-default"];
  let parent = workers["parent"];
  assert_ne!(default, parent, "the named parent pool must have its own worker");
  let on_expected_worker =
    [workers["implicit-default"] == default, workers["explicit-default"] == default, workers["from-config"] == parent];
  assert_eq!(on_expected_worker, [true; 3], "implicit default, explicit default, from config");
}
