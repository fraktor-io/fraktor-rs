// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, Version 2.0:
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

use DispatcherKindTag::{Balancing, CallingThread, Default, ForkJoin, Manual, Pinned};

use super::{DispatcherKindTag, InterceptorTarget};

#[test]
fn only_a_calling_thread_dispatcher_can_report_without_an_executor() {
  assert_eq!(InterceptorTarget::<()>::select(Some(CallingThread), None), InterceptorTarget::CallingThread);
  for kind in [None, Some(Default), Some(ForkJoin), Some(Balancing), Some(Manual), Some(Pinned)] {
    assert_eq!(InterceptorTarget::<()>::select(kind, None), InterceptorTarget::Refused);
  }
}

#[test]
fn the_registration_decides_even_for_a_calling_thread_dispatcher() {
  for kind in [None, Some(CallingThread), Some(ForkJoin)] {
    assert_eq!(InterceptorTarget::select(kind, Some((false, 42))), InterceptorTarget::Shared(42));
    assert_eq!(InterceptorTarget::select(kind, Some((true, 42))), InterceptorTarget::Refused);
  }
}
