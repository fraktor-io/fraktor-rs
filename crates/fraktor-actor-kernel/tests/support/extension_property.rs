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

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::extension::{Extension, ExtensionError, ExtensionId};

use super::extension_registry_host::Boundary;
use super::extension_startup_probe::StartupProbe;
use super::split_mix64::SplitMix64;

#[derive(Debug)]
struct Instance;

impl Extension for Instance {}

struct CountingId<const ID: u8> {
  attempts: AtomicUsize,
  fail_first: bool,
}

impl<const ID: u8> ExtensionId for CountingId<ID> {
  type Ext = Instance;

  fn create_extension(&self, _system: &mut ActorSystem) -> Result<Instance, ExtensionError> {
    let attempt = self.attempts.fetch_add(1, Ordering::SeqCst);
    if self.fail_first && attempt == 0 {
      Err(factory_failure(ID))
    } else {
      Ok(Instance)
    }
  }
}

fn factory_failure(id: u8) -> ExtensionError {
  ExtensionError::new("PropertyFactoryFailed", id.to_string())
}

struct Slot<const ID: u8> {
  id: CountingId<ID>,
  expected: Cached,
}

enum Cached {
  Unregistered,
  Failed,
  Ready(Arc<Instance>),
}

impl<const ID: u8> Slot<ID> {
  fn new(fail_first: bool) -> Self {
    Self { id: CountingId { attempts: AtomicUsize::new(0), fail_first }, expected: Cached::Unregistered }
  }

  fn register(&mut self, system: &mut ActorSystem, seed: u64, step: usize) {
    let actual = system.register_extension(&self.id);
    self.check_factory_count(true, seed, step);
    match self.expected {
      | Cached::Unregistered if self.id.fail_first => {
        assert_eq!(actual.expect_err("first creation fails"), factory_failure(ID), "seed {seed:#x}, step {step}");
        self.expected = Cached::Failed;
      },
      | Cached::Unregistered => self.expected = Cached::Ready(actual.expect("first creation succeeds")),
      | Cached::Failed | Cached::Ready(_) => self.check_lookup(actual, seed, step),
    }
  }

  fn check(&self, system: &ActorSystem, seed: u64, step: usize) {
    assert_eq!(
      system.has_extension(&self.id),
      matches!(self.expected, Cached::Ready(_)),
      "registry membership: seed {seed:#x}, step {step}, ID {ID}",
    );
    self.check_lookup(system.extension(&self.id), seed, step);
    self.check_factory_count(!matches!(self.expected, Cached::Unregistered), seed, step);
  }

  fn check_factory_count(&self, registered: bool, seed: u64, step: usize) {
    assert_eq!(
      self.id.attempts.load(Ordering::SeqCst),
      usize::from(registered),
      "registry factory count: seed {seed:#x}, step {step}, ID {ID}",
    );
  }

  fn check_lookup(&self, actual: Result<Arc<Instance>, ExtensionError>, seed: u64, step: usize) {
    match (&self.expected, actual) {
      | (Cached::Ready(first), Ok(actual)) => {
        assert!(Arc::ptr_eq(first, &actual), "registry identity: seed {seed:#x}, step {step}, ID {ID}");
      },
      | (Cached::Failed, Err(error)) => {
        assert_eq!(error, factory_failure(ID), "registry cached error: seed {seed:#x}, step {step}, ID {ID}");
      },
      | (Cached::Unregistered, Err(error)) => {
        assert_eq!(error.cause_name(), "ExtensionNotRegistered", "seed {seed:#x}, step {step}, ID {ID}");
      },
      | (_, other) => panic!("registry result: seed {seed:#x}, step {step}, ID {ID}, returned {other:?}"),
    }
  }
}

fn registration_order(rng: &mut SplitMix64) -> Vec<u64> {
  let mut registrations = vec![0, 1, 1, 2, 2, 3, 3];
  registrations.extend((0..rng.below(26)).map(|_| rng.below(4)));
  for index in (1..registrations.len()).rev() {
    registrations.swap(index, rng.below((index + 1) as u64) as usize);
  }
  registrations
}

#[test]
fn mixed_requests_create_at_most_once_and_agree() {
  for trial in 0..200 {
    let seed = 0x1549_0000 + trial;
    let mut rng = SplitMix64::new(seed);
    let mut system = ActorSystem::new("extension-registry-property", Arc::new(Boundary::default()));
    let mut first = Slot::<1>::new(false);
    let mut second = Slot::<2>::new(true);
    let mut third = Slot::<3>::new(rng.below(2) != 0);
    first.check(&system, seed, 0);
    second.check(&system, seed, 0);
    third.check(&system, seed, 0);
    for (index, id) in registration_order(&mut rng).into_iter().enumerate() {
      let step = index + 1;
      match id {
        | 0 => (),
        | 1 => first.register(&mut system, seed, step),
        | 2 => second.register(&mut system, seed, step),
        | 3 => third.register(&mut system, seed, step),
        | _ => panic!("unknown generated extension ID {id}"),
      }
      first.check(&system, seed, step);
      second.check(&system, seed, step);
      third.check(&system, seed, step);
    }
  }
}

fn startup_columns(rng: &mut SplitMix64, trial: u64) -> (Vec<u8>, Vec<u8>) {
  let mut column = || (0..rng.below(13)).map(|_| [1, 3, 4][rng.below(3) as usize]).collect::<Vec<_>>();
  let (mut library, mut listed) = (column(), column());
  if trial % 4 == 1 {
    library.push(1);
    listed.push(1);
  }
  let failing_column = match trial % 3 {
    | 0 => return (library, listed),
    | 1 => &mut library,
    | _ => &mut listed,
  };
  let index = rng.below(failing_column.len() as u64 + 1) as usize;
  failing_column.insert(index, 2);
  (library, listed)
}

fn expected_startup(library: &[u8], listed: &[u8]) -> Vec<u8> {
  let mut visiting = BTreeSet::new();
  let mut attempted = Vec::new();
  for &id in library.iter().chain(listed) {
    if visiting.insert(id) {
      attempted.push(id);
    }
    if id == 2 {
      break;
    }
  }
  attempted
}

#[test]
fn startup_columns_deduplicate_and_stop_at_first_failure() {
  for trial in 0..200 {
    let seed = 0x1549_0100 + trial;
    let mut rng = SplitMix64::new(seed);
    let (library, listed) = startup_columns(&mut rng, trial);
    let expected = expected_startup(&library, &listed);
    let failed = expected.contains(&2);
    let probe = StartupProbe::default();
    let result = ActorSystem::with_extensions(
      "extension-startup-property",
      Arc::new(Boundary::default()),
      probe.plan(&library, &listed),
    );
    assert_eq!(probe.attempts(), expected, "startup attempts: seed {seed:#x}, library {library:?}, listed {listed:?}");
    assert_eq!(result.is_err(), failed, "startup result: seed {seed:#x}, library {library:?}, listed {listed:?}");
    assert_eq!(
      probe.terminated(),
      failed,
      "startup termination: seed {seed:#x}, library {library:?}, listed {listed:?}",
    );
    match result {
      | Ok(system) => probe.assert_membership(&system, &expected),
      | Err(error) => assert_eq!(error, StartupProbe::failure(), "seed {seed:#x}"),
    }
  }
}
