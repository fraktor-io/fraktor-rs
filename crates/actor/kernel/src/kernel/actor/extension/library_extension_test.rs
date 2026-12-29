// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2023 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Unit tests for the check a starting system runs on the link-time
//! registrations before it runs any of them.
//!
//! An embedded binary linked without `-Tfraktor-ext.x` holds the right
//! number of registrations with uninitialised contents. These tests build
//! that state on the host, with a registration whose mark is not one of
//! the two, and check that the system refuses it before any step runs.

use alloc::sync::Arc;
use core::sync::atomic::{AtomicUsize, Ordering};

use super::{LibraryExtension, RegisterFn, Registration, EXPECTED_FROM_FRAKTOR, LIBRARY_EXTENSIONS, SENTINEL};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::extension::ExtensionError;
use crate::kernel::tests::ChannelBoundary;

/// The steps the counting step of `entries_that_pass_the_check_all_run`
/// has run. Only that test runs it.
static STEPS_RUN: AtomicUsize = AtomicUsize::new(0);

fn must_not_run(_system: &mut ActorSystem) -> Result<(), ExtensionError> {
  panic!("a registration step ran after the check failed");
}

fn new_system() -> ActorSystem {
  ActorSystem::new("library-extension-unit", Arc::new(ChannelBoundary::new()))
}

#[test]
fn the_registrations_of_this_binary_pass_the_check() {
  assert_eq!(LibraryExtension::verify(&LIBRARY_EXTENSIONS, &SENTINEL, EXPECTED_FROM_FRAKTOR), Ok(()));
}

#[test]
fn an_entry_without_a_mark_is_refused_before_any_step_runs() {
  // The second entry stands for memory start-up never initialised: the
  // count is right, the mark is not.
  let entries = [
    LibraryExtension::registered_by_fraktor(Registration::Callback(must_not_run)),
    LibraryExtension { mark: 0x2000_0000, ..LibraryExtension::registered_by_library(must_not_run) },
    LibraryExtension::registered_by_library(must_not_run),
  ];
  let mut system = new_system();

  let error = LibraryExtension::load(&entries, &entries[0], 1, &mut system).expect_err("the check fails");

  assert_eq!(error.cause_name(), "LibraryExtensionsUnreadable");
  system.terminate();
}

#[test]
fn a_sentinel_outside_the_collected_entries_is_refused() {
  let entries = [LibraryExtension::registered_by_library(must_not_run)];
  let elsewhere = LibraryExtension::registered_by_fraktor(Registration::Callback(must_not_run));

  let error = LibraryExtension::verify(&entries, &elsewhere, 0).expect_err("the check fails");

  assert_eq!(error.cause_name(), "LibraryExtensionsUnreadable");
}

#[test]
fn a_missing_registration_of_fraktor_is_refused() {
  // fraktor expects two registrations of its own and finds one, as when
  // the crate of one of its extensions was not linked.
  let entries = [
    LibraryExtension::registered_by_fraktor(Registration::Callback(must_not_run)),
    LibraryExtension::registered_by_library(must_not_run),
  ];

  let error = LibraryExtension::verify(&entries, &entries[0], 2).expect_err("the check fails");

  assert_eq!(error.cause_name(), "LibraryExtensionsMismatch");
  assert_eq!(error.message(), "1 link-time registrations come from fraktor, 2 were expected");
}

#[test]
fn entries_that_pass_the_check_all_run() {
  // A registration step has the fallible signature, and this one never
  // fails: a non-capturing closure gives it that signature.
  let counts_a_step: RegisterFn = |_system| {
    STEPS_RUN.fetch_add(1, Ordering::SeqCst);
    Ok(())
  };
  let entries = [
    LibraryExtension::registered_by_fraktor(Registration::Callback(counts_a_step)),
    LibraryExtension::registered_by_library(counts_a_step),
  ];
  let mut system = new_system();

  assert_eq!(LibraryExtension::load(&entries, &entries[0], 1, &mut system), Ok(()));

  assert_eq!(STEPS_RUN.load(Ordering::SeqCst), 2);
  system.terminate();
}
