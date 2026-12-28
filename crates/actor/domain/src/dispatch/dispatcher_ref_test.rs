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

use super::{DispatcherLookupVerdict, DispatcherRef, DispatcherSelection};

#[test]
fn an_omitted_dispatcher_has_the_builtin_default_throughput() {
  assert!(DispatcherLookupVerdict::is_builtin(DispatcherRef::NotGiven));
  assert_eq!(DispatcherLookupVerdict::verify(DispatcherRef::NotGiven, false), DispatcherLookupVerdict::Configured(5));
}

#[test]
fn inheriting_an_unresolved_parent_reference_falls_back_to_the_default() {
  assert_eq!(
    DispatcherLookupVerdict::resolve_inherited_ref(
      DispatcherSelection::FromParent,
      DispatcherRef::NotGiven,
      DispatcherRef::SameAsParent,
      DispatcherRef::SameAsParent,
    ),
    DispatcherRef::Default,
  );
}

#[test]
fn props_with_no_dispatcher_resolve_to_the_default() {
  assert_eq!(
    DispatcherLookupVerdict::resolve_inherited_ref(
      DispatcherSelection::FromProps,
      DispatcherRef::NotGiven,
      DispatcherRef::NotGiven,
      DispatcherRef::Internal,
    ),
    DispatcherRef::Default,
  );
}
