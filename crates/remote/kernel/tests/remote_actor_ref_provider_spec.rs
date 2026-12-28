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

//! `RemoteActorRefProviderSpec.scala` (Pekko 2.0.0, 6 cases), and what a system with the remote provider does
//! beyond it (`RemoteActorRefProvider.scala`).
//!
//! The systems run their real provider, terminator and selections. The transport records what it is asked for,
//! because no Artery transport is a `RemoteTransport` yet (#453). Pekko compares instances to see that a
//! reference is kept. A remote reference has no visible identity here, so the cases count how often the
//! transport is asked.

extern crate fraktor_remote_testkit;

mod support {
  mod test_host;
  mod test_time;

  pub(super) use test_host::{TestBoundary, TestSignals};
  pub(super) use test_time::TestTime;
}

mod remote_actor_ref_provider {
  mod consistent_hashing_router_spec;
  mod consistent_routee;
  mod life_cycle;
  mod provider_host;
  mod remote_references;
  mod test_transport;

  pub(super) use provider_host::ProviderHost;
  use provider_host::{HOST, PORT};
  use test_transport::{TestTransport, UID};
}

use remote_actor_ref_provider::ProviderHost;

/// `localSystem` with its `/user/echo` (`:28-29`).
fn local_system() -> ProviderHost {
  ProviderHost::start(true, ProviderHost::settings(false), true).expect("the transport binds")
}

const LOCAL_ECHO: &str = "fraktor://own@127.0.0.1:25520/user/echo";
/// The echo of `systemB` (`:31-33`).
const REMOTE_ECHO: &str = "fraktor://peer@127.0.0.1:25521/user/echo";

/// "resolve local actor selection" (`:34-37`).
#[test]
fn resolve_local_actor_selection() {
  let host = local_system();
  let selection = host.system.actor_selection_from_string(LOCAL_ECHO);
  assert!(selection.anchor().is_local());
}

/// "resolve remote actor selection" (`:39-43`).
#[test]
fn resolve_remote_actor_selection() {
  let host = local_system();
  let anchor = host.system.actor_selection_from_string(REMOTE_ECHO).anchor().clone();
  assert!(!anchor.is_local());
  assert!(!anchor.is_empty_local());
  assert_eq!(anchor.path().to_string(), "fraktor://peer@127.0.0.1:25521/");
}

/// "cache resolveActorRef for local ref" (`:45-54`).
#[test]
fn cache_resolve_actor_ref_for_local_ref() {
  let host = local_system();
  let first = host.provider().resolve_actor_ref_str(LOCAL_ECHO);
  assert!(!first.is_empty_local());
  assert!(first.is_local());
  assert_eq!(first, host.echo);
  let asked = host.transport().asked();
  assert_eq!(host.provider().resolve_actor_ref_str(LOCAL_ECHO), first);
  assert_eq!(host.transport().asked(), asked, "the kept reference answers");
}

/// "not cache resolveActorRef for unresolved ref" (`:56-64`).
#[test]
fn not_cache_resolve_actor_ref_for_unresolved_ref() {
  let host = local_system();
  let missing = "fraktor://own@127.0.0.1:25520/user/doesNotExist";
  assert!(host.provider().resolve_actor_ref_str(missing).is_empty_local());
  let asked = host.transport().asked();
  assert!(host.provider().resolve_actor_ref_str(missing).is_empty_local());
  assert_eq!(host.transport().asked(), asked + 1, "nothing was kept");
}

/// "cache resolveActorRef for remote ref" (`:66-74`).
#[test]
fn cache_resolve_actor_ref_for_remote_ref() {
  let host = local_system();
  let first = host.provider().resolve_actor_ref_str(REMOTE_ECHO);
  assert!(!first.is_local());
  let asked = host.transport().asked();
  assert_eq!(host.provider().resolve_actor_ref_str(REMOTE_ECHO), first);
  assert_eq!(host.transport().asked(), asked, "the kept reference answers");
}

/// "detect wrong protocol" (`:76-82`).
#[test]
fn detect_wrong_protocol() {
  let host = local_system();
  drop(host.take_lines());
  let selection = host.system.actor_selection_from_string("fraktor.tcp://peer@127.0.0.1:25521/user/echo");
  assert!(selection.anchor().is_empty_local());
  assert_eq!(
    host.take_lines(),
    ["error: No root guardian at [fraktor.tcp://peer@127.0.0.1:25521] (Wrong protocol of \
      [fraktor.tcp://peer@127.0.0.1:25521/], expected [fraktor])"]
  );
}
