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

//! Calls accepted before the shutdown marker must finish exactly once.

use super::{
  PluginDrainAction::{Continue, ReplyDone},
  PluginDrainState,
};

#[test]
fn idle_drain_replies_once() {
  let mut state = PluginDrainState::new();
  assert_eq!(state.finish(), Continue);
  assert_eq!(state.request_drain(), ReplyDone);
  assert_eq!(state.request_drain(), Continue);
  assert!(!state.accept());
}

#[test]
fn last_completion_releases_the_waiter() {
  let mut state = PluginDrainState::new();
  assert!(state.accept());
  assert!(state.accept());
  assert_eq!(state.request_drain(), Continue);
  assert!(!state.accept());
  assert_eq!(state.finish(), Continue);
  assert_eq!(state.request_drain(), Continue);
  assert_eq!(state.finish(), ReplyDone);
  assert_eq!(state.finish(), Continue);
}
