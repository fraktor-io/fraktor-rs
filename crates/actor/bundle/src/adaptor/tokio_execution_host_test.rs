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

use std::thread;

use fraktor_actor_port::execution_host;
use tokio::runtime::Builder;

/// The names of the methods that `source` writes after `prefix`, in order.
fn methods<'a>(source: &'a str, prefix: &str) -> Vec<&'a str> {
  let mut names: Vec<&str> = source.lines().filter_map(|line| line.strip_prefix(prefix)?.split('(').next()).collect();
  names.sort_unstable();
  names
}

/// A method that the host does not hand on would silently answer with the default
/// of the trait.
#[test]
fn the_host_hands_every_method_of_the_port_on() {
  let port = include_str!("../../../port/src/execution_host.rs");
  let (_, port) = port.split_once("pub trait ExecutionHost").expect("the trait");
  let (port, _) = port.split_once("\n}\n").expect("the end of the trait");
  assert_eq!(methods(include_str!("tokio_execution_host.rs"), "  fn "), methods(port, "  fn "));
}

/// The linked host is asked, so the binary links the one that knows Tokio.
#[test]
fn a_thread_that_polls_tasks_may_not_wait_and_any_other_thread_is_unknown() {
  let asked = || execution_host().caller_may_block();
  assert_eq!(asked(), None, "the thread of a test polls no task");
  for runtime in [Builder::new_current_thread().build(), Builder::new_multi_thread().worker_threads(2).build()] {
    let runtime = runtime.expect("a runtime starts");
    assert_eq!(runtime.block_on(async { asked() }), Some(false), "block_on");
    let spawned = runtime.block_on(async { tokio::spawn(async move { asked() }).await });
    assert_eq!(spawned.expect("the task ends"), Some(false), "a spawned task");
    let outside = runtime.block_on(async { thread::spawn(asked).join() });
    assert_eq!(outside.expect("the thread ends"), None, "a thread that the task started");
  }
}
