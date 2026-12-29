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

//! Unit tests of [`ModuleDispatcherPolicy`](super::ModuleDispatcherPolicy).

use ApplicationClaim::{Named, Registered, Unnamed};
use DispatcherKindTag::{Balancing, CallingThread, Default, ForkJoin, Pinned};

use super::ModuleDispatcherPolicy as Policy;
use crate::dispatch::{ApplicationClaim, DispatcherKindTag};

#[test]
fn only_an_executor_of_the_application_replaces_the_one_of_the_module() {
  assert!(Policy::keeps_module_executor(Unnamed));
  assert!(Policy::keeps_module_executor(Named(Pinned)));
  assert!(!Policy::keeps_module_executor(Registered(ForkJoin)));
}

#[test]
fn an_application_executor_or_interceptor_blocks_the_module_interceptor() {
  for claim in [Unnamed, Named(CallingThread), Named(ForkJoin)] {
    assert!(Policy::takes_module_interceptor(claim, false));
    assert!(!Policy::takes_module_interceptor(claim, true));
  }
  for claim in [Registered(CallingThread), Registered(Pinned), Registered(ForkJoin)] {
    assert!(!Policy::takes_module_interceptor(claim, false));
    assert!(!Policy::takes_module_interceptor(claim, true));
  }
}

#[test]
fn a_kind_that_the_application_names_goes_ahead_of_the_configuration_of_the_module() {
  assert_eq!(Policy::merged_kind(false, Unnamed, Pinned, None), Pinned);
  assert_eq!(Policy::merged_kind(false, Named(CallingThread), Pinned, None), CallingThread);
  assert_eq!(Policy::merged_kind(false, Registered(ForkJoin), Pinned, Some(true)), ForkJoin);
}

#[test]
fn an_executor_of_the_module_that_stays_decides_the_kind() {
  assert_eq!(Policy::merged_kind(false, Named(ForkJoin), Pinned, Some(true)), Pinned);
  assert_eq!(Policy::merged_kind(false, Named(Pinned), ForkJoin, Some(false)), ForkJoin);
  assert_eq!(Policy::merged_kind(true, Named(Pinned), ForkJoin, Some(false)), Default);
  assert_eq!(Policy::merged_kind(false, Named(Balancing), ForkJoin, Some(false)), Balancing);
}

#[test]
fn the_kind_stays_open_until_somebody_names_it() {
  assert!(Policy::is_kind_open(Unnamed, true));
  assert!(!Policy::is_kind_open(Unnamed, false));
  assert!(!Policy::is_kind_open(Named(ForkJoin), true));
}

#[test]
fn a_setting_comes_from_the_first_that_gives_it() {
  assert_eq!(Policy::first_given(Some(0), Some(7)), Some(0));
  assert_eq!(Policy::first_given(None, Some(7)), Some(7));
  assert_eq!(Policy::first_given::<u8>(None, None), None);
}
