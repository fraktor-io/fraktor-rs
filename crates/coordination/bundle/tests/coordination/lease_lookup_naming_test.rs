// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A lookup of a lease while the lease is being made, by the maker itself and by another caller, with
//! each source of the name of the callers.
//!
//! In Pekko v2.0.0 `computeIfAbsent` (`LeaseProvider.scala:65-66`) refuses the lookup of the maker and
//! lets another thread wait.

use std::{
  sync::{
    mpsc::{self, Sender},
    Arc, Mutex,
  },
  thread,
};

use fraktor_coordination::lease::{
  provider::{LeaseProvider, LeaseProviderError},
  Lease,
};

use crate::{
  host::{name_this_thread_by, watch_this_thread, NamedBy, SleepWatch, TestSystem},
  lease_provider_spec::{lease_of, provider, section, setup},
};

/// How a lookup went on a thread of its own.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Went {
  Asleep,
  Refused,
  Found,
}

/// Tells the test that a thread waits for a lease.
struct TellsOfSleep(Sender<Went>);

impl SleepWatch for TellsOfSleep {
  fn sleeps(&self, asleep: bool) {
    if asleep {
      // A test that has its answer listens no more.
      self.0.send(Went::Asleep).unwrap_or_default();
    }
  }
}

fn went(answer: &Result<Arc<dyn Lease>, LeaseProviderError>) -> Went {
  match answer {
    | Ok(_) => Went::Found,
    | Err(LeaseProviderError::RecursiveLookup) => Went::Refused,
    | Err(error) => panic!("unexpected failure: {error}"),
  }
}

/// Looks a lease up on a thread that `named_by` names. Its implementation looks the lease up again, or lets another
/// thread do so, and the answer says how that second lookup went. A lookup that waits for itself keeps its thread.
fn second_lookup(named_by: NamedBy, on_the_same_thread: bool) -> Went {
  let (tell, told) = mpsc::channel();
  let (making, is_making) = mpsc::channel();
  let (go_on, goes_on) = mpsc::channel::<()>();
  let goes_on = Mutex::new(goes_on);
  let inside = tell.clone();
  let setup = setup(&Arc::default()).with_lease_config("lease-loop", section("Loop", 100)).with_implementation(
    "Loop",
    move |settings, system| {
      if on_the_same_thread {
        let provider = LeaseProvider::get(system).expect("the provider");
        inside.send(went(&provider.get_lease("a", "lease-loop", "owner1"))).expect("the test listens");
      } else {
        making.send(()).expect("the test listens");
        goes_on.lock().expect("go on").recv().unwrap_or_default();
      }
      Ok(lease_of(settings))
    },
  );
  let system = TestSystem::new(setup);
  let provider = provider(&system);
  let look_up = |tell: Sender<Went>, report: bool| {
    let provider = Arc::clone(&provider);
    thread::spawn(move || {
      name_this_thread_by(named_by);
      watch_this_thread(Arc::new(TellsOfSleep(tell.clone())));
      let answer = provider.get_lease("a", "lease-loop", "owner1");
      if report {
        tell.send(went(&answer)).unwrap_or_default();
      }
    })
  };
  let _maker = look_up(tell.clone(), false);
  if on_the_same_thread {
    return told.recv().expect("the lookup goes one way");
  }
  is_making.recv().expect("the maker is inside");
  let _other = look_up(tell, true);
  let answer = told.recv().expect("the lookup goes one way");
  drop(go_on);
  answer
}

// `ShardBoundary::reentry_context_id` names the caller where the execution host names nobody.
#[test]
fn a_recursive_lookup_fails_when_only_the_boundary_names_its_caller() {
  assert_eq!(second_lookup(NamedBy::Boundary, true), Went::Refused);
}

#[test]
fn a_lookup_on_another_thread_waits_when_only_the_boundary_names_the_callers() {
  assert_eq!(second_lookup(NamedBy::Boundary, false), Went::Asleep);
}

#[test]
fn both_lookups_wait_when_nothing_names_their_callers() {
  assert_eq!(second_lookup(NamedBy::Nobody, false), Went::Asleep);
  // docs/pekko-differences/3938-no-std-lease-reentry.yaml: this one waits for itself.
  assert_eq!(second_lookup(NamedBy::Nobody, true), Went::Asleep);
}
