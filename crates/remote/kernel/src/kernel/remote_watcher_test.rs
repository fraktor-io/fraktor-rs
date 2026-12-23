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

use alloc::format;

use fraktor_actor_kernel_domain::actor::Address;

use super::{RemoteActorRefId, RemoteWatcher};
use crate::kernel::failure_detector::{FailureDetector, FailureDetectorRegistry};

struct Silent;

impl FailureDetector for Silent {
  fn is_available(&self) -> bool {
    false
  }

  fn is_monitoring(&self) -> bool {
    true
  }

  fn heartbeat(&mut self) {}
}

fn on_node(number: u16) -> RemoteActorRefId {
  RemoteActorRefId::new(Address::with_host_port("pekko", "Remote", "127.0.0.1", number), format!("/user/{number}"), 1)
}

// `RemoteWatcher.scala:284-288,290-303`: only `unreachable` still names a node without a watch.
#[test]
fn a_node_without_a_watch_is_kept_only_while_unreachable() {
  let mut watcher = RemoteWatcher::new(FailureDetectorRegistry::new(|| Silent));
  let observer = on_node(1);
  let (unwatched, ended, lost) = (on_node(2), on_node(3), on_node(4));
  for watchee in [&unwatched, &ended, &lost] {
    watcher.watch_remote(watchee.clone(), observer.clone());
  }
  watcher.receive_heartbeat_rsp(lost.address(), 7);
  watcher.reap_unreachable();
  for watchee in [&unwatched, &lost] {
    watcher.unwatch_remote(watchee, &observer);
  }
  watcher.terminated(&ended, true, false);
  assert!(watcher.node_states.keys().eq([lost.address()]));
}
