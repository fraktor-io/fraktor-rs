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

//! How the provider starts and ends with its system (`RemoteActorRefProvider.scala:67-108, 235-383`).

use std::sync::Arc;

use super::ProviderHost;

const PEER: &str = "fraktor://peer@127.0.0.1:25521/user/echo";

#[test]
fn a_system_whose_transport_cannot_bind_does_not_start() {
  for driven in [true, false] {
    let error = ProviderHost::start(driven, ProviderHost::settings(false), false).err().expect("the port is in use");
    assert_eq!(error.to_string(), "cannot start the remote transport: the port is in use");
  }
}

#[test]
fn a_system_ends_behind_its_transport_whether_the_shutdown_works_or_not() {
  for (driven, works) in [(true, true), (true, false), (false, true), (false, false)] {
    let mut host = ProviderHost::start(driven, ProviderHost::settings(false), true).expect("the transport binds");
    host.terminate();
    assert!(!host.system.is_terminated(), "the terminator holds the system back");
    assert!(!host.transport().is_flushed(), "the transport is still flushing");
    drop(host.take_lines());
    host.end_transport(works);
    assert!(host.transport().is_flushed());
    let last =
      if works { "info: Remoting shut down." } else { "error: Remoting shut down with error (the port is stuck)" };
    let mut lines = host.take_lines();
    lines.retain(|line| !line.starts_with("dead letter: "));
    assert_eq!(lines, [last]);
  }
}

#[test]
fn a_dropped_system_releases_the_provider_and_its_transport() {
  for ended in [true, false] {
    let mut host = ProviderHost::start(true, ProviderHost::settings(true), true).expect("the transport binds");
    let provider = Arc::downgrade(&host.provider());
    let transport = Arc::downgrade(&host.transport());
    let remote = host.system.resolve_actor_ref_str(PEER);
    drop(host.system.resolve_actor_ref_str("fraktor://own@127.0.0.1:25520/user/echo"));
    if ended {
      host.terminate();
      host.end_transport(true);
    }
    drop(host);
    assert!(provider.upgrade().is_none(), "nothing keeps the provider, ended: {ended}");
    assert!(transport.upgrade().is_none(), "nothing keeps the transport, ended: {ended}");
    remote.tell("late".to_owned(), remote.no_sender());
  }
}

#[test]
fn the_start_warns_as_the_settings_say() {
  let host = ProviderHost::start(true, ProviderHost::settings(false), true).expect("the transport binds");
  let lines = host.take_lines();
  let starts = [
    "warning: Using the 'remote' ActorRefProvider directly",
    "warning: Pekko Cluster not in use - Using Pekko Cluster is recommended",
    "warning: Artery remote is configured without TLS (transport = ",
  ];
  assert_eq!(lines.len(), starts.len(), "{lines:?}");
  assert!(lines.iter().zip(starts).all(|(line, start)| line.starts_with(start)), "{lines:?}");

  let mut settings = ProviderHost::settings(true);
  settings.warn_about_direct_use = false;
  let host = ProviderHost::start(true, settings, true).expect("the transport binds");
  let lines = host.take_lines();
  assert!(lines[0].starts_with("info: Pekko Cluster not in use - enabling unsafe features anyway"), "{lines:?}");
}
