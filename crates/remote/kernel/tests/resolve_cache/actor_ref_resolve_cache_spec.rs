// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How the serializers of remoting resolve a serialized path (`ActorRefResolveCache.scala:37-116`,
//! `RemoteActorRefProvider.scala:573-616`). Pekko has no spec for it beside
//! `ActorRefResolveCacheQuarantineSpec`, which waits for #453.
//!
//! A path without a uid leads to whichever actor has the name. A kept path goes on leading to the first
//! one, which shows that it was kept.

use std::{
  sync::{Arc, Weak},
  thread,
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    extension::{Extension, ExtensionError, ExtensionId},
    Props,
  },
  dispatch::SystemMessage,
  message::Message,
  serialization::Serialization,
};
use fraktor_remote_kernel::kernel::{
  control::ProtoWriter,
  serialization::{MiscMessageSerializer, SystemMessageSerializer},
};

use crate::{EmptyActor, Fixture};

const PATH: &str = "pekko://serializers@127.0.0.1:25520/user/a";

fn start(fixture: &mut Fixture) -> ActorRef {
  fixture.system.actor_of_named(Props::new(|| EmptyActor), "a").expect("a free name")
}

fn replace(fixture: &mut Fixture, actor: &ActorRef) -> ActorRef {
  fixture.system.stop(actor);
  fixture.system.run_until_idle();
  start(fixture)
}

/// Reads `ContainerFormats.ActorRef`, whose only field is the path.
fn read(serialization: &Serialization, path: &str) -> ActorRef {
  let mut bytes = ProtoWriter::new();
  bytes.bytes::<1>(path.as_bytes());
  let message = serialization.deserialize(&bytes.finish(), MiscMessageSerializer::DEFAULT_ID, "G");
  message.expect("a reference").downcast_ref::<ActorRef>().expect("a reference").clone()
}

#[test]
fn a_path_leads_to_the_actor_it_led_to_before() {
  let mut fixture = Fixture::new();
  let first = start(&mut fixture);
  assert_eq!(read(&fixture.serialization, PATH), first);
  let second = replace(&mut fixture, &first);
  assert_eq!(read(&fixture.serialization, PATH), first);
  assert_eq!(read(&fixture.serialization, &format!("{PATH}#{}", second.uid())), second);
}

#[test]
fn a_path_without_an_actor_is_resolved_again() {
  let mut fixture = Fixture::new();
  assert!(read(&fixture.serialization, PATH).is_empty_local());
  let actor = start(&mut fixture);
  assert_eq!(read(&fixture.serialization, PATH), actor);
}

#[test]
fn a_text_that_is_no_path_leads_to_dead_letters() {
  let fixture = Fixture::new();
  for text in ["", "no path"] {
    assert_eq!(read(&fixture.serialization, text), fixture.system.dead_letters(), "{text}");
  }
}

/// A remote reference refuses a path without a host, so the path names nobody (`RemoteActorRefProvider.scala:592-610,730-731`).
#[test]
fn a_path_of_another_system_without_a_host_names_nobody() {
  let fixture = Fixture::new();
  let path = "pekko://other/user/a";
  let reference = read(&fixture.serialization, path);
  assert!(reference.is_empty_local());
  assert_eq!(reference.path().to_string(), path);
}

/// Every reference to a remote path is equal, so whether one was kept shows only in what it drives out.
/// Each path below belongs in the slot before the one of `PATH`, where `taken` is already. A path that is
/// kept therefore moves on to the slot of `PATH` and evicts that, which was not used for 600 lookups.
#[test]
fn a_remote_reference_is_kept_unless_it_is_temporary() {
  let taken = "pekko://peer@10.0.0.2:3106/user/other";
  for (path, is_kept) in [
    ("pekko://peer@10.0.0.2:3892/user/worker#77", true),
    ("pekko://peer@10.0.0.2:5490/", true),
    ("pekko://peer@10.0.0.2:2753/user/temp", true),
    ("pekko://peer@10.0.0.2:4492/temporary", true),
    ("pekko://peer@10.0.0.2:5051/temp", false),
    ("pekko://peer@10.0.0.2:3729/temp/$a", false),
  ] {
    let mut fixture = Fixture::new();
    let first = start(&mut fixture);
    assert_eq!(read(&fixture.serialization, PATH), first, "{path}");
    assert!(!read(&fixture.serialization, taken).is_local(), "{path}");
    let second = replace(&mut fixture, &first);
    for _ in 0..600 {
      assert!(read(&fixture.serialization, &format!("{PATH}-nobody")).is_empty_local(), "{path}");
    }
    assert!(!read(&fixture.serialization, path).is_local(), "{path}");
    let expected = if is_kept { second } else { first };
    assert_eq!(read(&fixture.serialization, PATH), expected, "{path}");
  }
}

/// Pekko keeps one cache per system, not one per serializer.
#[test]
fn the_serializers_of_a_system_share_what_they_resolved() {
  let mut fixture = Fixture::new();
  let first = start(&mut fixture);
  let watch = Message::new(SystemMessage::Watch { watchee: first.clone(), watcher: first.clone() });
  let written = fixture.serialize(SystemMessageSerializer::NAME, &watch);
  assert_eq!(read(&fixture.serialization, &format!("{PATH}#{}", first.uid())), first);
  replace(&mut fixture, &first);
  let received = fixture.deserialize(&written);
  let Some(SystemMessage::Watch { watchee, .. }) = received.downcast_ref::<SystemMessage>() else {
    panic!("not a Watch")
  };
  assert_eq!(*watchee, first, "the first actor has stopped, and only the cache still leads to it");
}

/// A system that starts anew under the same name must not find the actors of the one before.
#[test]
fn each_system_has_caches_of_its_own() {
  let mut old = Fixture::new();
  let of_old = start(&mut old);
  assert_eq!(read(&old.serialization, PATH), of_old);
  let mut new = Fixture::new();
  let of_new = start(&mut new);
  assert_eq!(read(&new.serialization, PATH), of_new);
  assert_eq!(read(&old.serialization, PATH), of_old);
}

#[test]
fn callers_on_several_threads_resolve_at_the_same_time() {
  let mut fixture = Fixture::new();
  let actor = start(&mut fixture);
  let serialization = &fixture.serialization;
  thread::scope(|scope| {
    for thread in 0..4 {
      let actor = &actor;
      scope.spawn(move || {
        for number in 0..500 {
          assert_eq!(read(serialization, PATH), *actor);
          assert!(read(serialization, &format!("{PATH}-{thread}-{number}")).is_empty_local());
        }
      });
    }
  });
}

struct Canary(#[expect(dead_code, reason = "it is dropped with its system")] Arc<()>);

impl Extension for Canary {}

struct CanaryId(Arc<()>);

impl ExtensionId for CanaryId {
  type Ext = Canary;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<Canary, ExtensionError> {
    Ok(Canary(self.0.clone()))
  }
}

/// The caches belong to the system and hold references to its actors, which must not keep it alive.
#[test]
fn kept_references_do_not_keep_their_system_alive() {
  let alive: Weak<()> = {
    let mut fixture = Fixture::new();
    let canary = Arc::new(());
    fixture.system.register_extension(&CanaryId(canary.clone())).expect("the canary");
    let actor = start(&mut fixture);
    let guardian = "pekko://serializers@127.0.0.1:25520/user";
    assert_eq!(read(&fixture.serialization, PATH), actor);
    assert!(!read(&fixture.serialization, guardian).is_empty_local());
    fixture.system.terminate();
    fixture.system.run_until_idle();
    Arc::downgrade(&canary)
  };
  assert!(alive.upgrade().is_none(), "the extensions of the system are gone");
}
