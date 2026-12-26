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

use super::{
  DispatcherLookupVerdict, DispatcherRef, DispatcherSelection, BLOCKING_IO_THROUGHPUT, DEFAULT_AND_INTERNAL_THROUGHPUT,
};

#[test]
fn builtin_dispatchers_are_configured_without_custom_registration() {
  assert_eq!(
    DispatcherLookupVerdict::verify(DispatcherRef::Default, false),
    DispatcherLookupVerdict::Configured(DEFAULT_AND_INTERNAL_THROUGHPUT)
  );
  assert_eq!(
    DispatcherLookupVerdict::verify(DispatcherRef::Internal, false),
    DispatcherLookupVerdict::Configured(DEFAULT_AND_INTERNAL_THROUGHPUT)
  );
  assert_eq!(
    DispatcherLookupVerdict::verify(DispatcherRef::BlockingIo, false),
    DispatcherLookupVerdict::Configured(BLOCKING_IO_THROUGHPUT)
  );
  assert!(DispatcherLookupVerdict::is_builtin(DispatcherRef::Internal));
  assert!(DispatcherLookupVerdict::is_builtin(DispatcherRef::BlockingIo));
}

#[test]
fn unexpanded_same_as_parent_and_unregistered_custom_are_rejected() {
  assert_eq!(
    DispatcherLookupVerdict::verify(DispatcherRef::SameAsParent, true),
    DispatcherLookupVerdict::NotConfigured
  );
  assert_eq!(DispatcherLookupVerdict::verify(DispatcherRef::Custom, false), DispatcherLookupVerdict::NotConfigured);
  assert_eq!(
    DispatcherLookupVerdict::verify(DispatcherRef::Custom, true),
    DispatcherLookupVerdict::Configured(DEFAULT_AND_INTERNAL_THROUGHPUT)
  );
}

#[test]
fn actor_selection_follows_pekko_deploy_and_parent_precedence() {
  assert_eq!(
    DispatcherSelection::resolve_for_actor(false, DispatcherRef::NotGiven, DispatcherRef::SameAsParent),
    DispatcherSelection::FromParent
  );
  assert_eq!(
    DispatcherSelection::resolve_for_actor(true, DispatcherRef::SameAsParent, DispatcherRef::Custom),
    DispatcherSelection::FromParent
  );
  assert_eq!(
    DispatcherSelection::resolve_for_actor(true, DispatcherRef::Internal, DispatcherRef::SameAsParent),
    DispatcherSelection::FromDeploy
  );
  assert_eq!(
    DispatcherSelection::resolve_for_actor(true, DispatcherRef::NotGiven, DispatcherRef::SameAsParent),
    DispatcherSelection::FromProps
  );
  assert_eq!(
    DispatcherSelection::resolve_for_user_guardian(DispatcherRef::SameAsParent),
    DispatcherSelection::UseDefault
  );
  assert_eq!(DispatcherSelection::resolve_for_user_guardian(DispatcherRef::Internal), DispatcherSelection::FromProps);
}

#[test]
fn inherited_ref_maps_parent_and_defaults_cleanly() {
  assert_eq!(
    DispatcherLookupVerdict::resolve_inherited_ref(
      DispatcherSelection::FromParent,
      DispatcherRef::NotGiven,
      DispatcherRef::SameAsParent,
      DispatcherRef::BlockingIo,
    ),
    DispatcherRef::BlockingIo
  );
  assert_eq!(
    DispatcherLookupVerdict::resolve_inherited_ref(
      DispatcherSelection::FromParent,
      DispatcherRef::NotGiven,
      DispatcherRef::SameAsParent,
      DispatcherRef::NotGiven,
    ),
    DispatcherRef::Default
  );
}

#[test]
fn inherited_ref_covers_every_selection_source() {
  use DispatcherRef::{BlockingIo, Custom, Default, Internal, NotGiven, SameAsParent};

  let all_refs = [NotGiven, SameAsParent, Default, Internal, BlockingIo, Custom];
  assert_eq!(
    DispatcherLookupVerdict::resolve_inherited_ref(DispatcherSelection::FromDeploy, Internal, Custom, BlockingIo),
    Internal
  );
  assert_eq!(
    DispatcherLookupVerdict::resolve_inherited_ref(DispatcherSelection::UseDefault, Custom, Internal, BlockingIo),
    Default
  );
  for parent in all_refs {
    let expected = match parent {
      | NotGiven | SameAsParent => Default,
      | other => other,
    };
    assert_eq!(
      DispatcherLookupVerdict::resolve_inherited_ref(DispatcherSelection::FromParent, Custom, Internal, parent),
      expected,
      "parent {parent:?}"
    );
  }
  for props in all_refs {
    let expected = match props {
      | NotGiven => Default,
      | other => other,
    };
    assert_eq!(
      DispatcherLookupVerdict::resolve_inherited_ref(DispatcherSelection::FromProps, Custom, props, Internal),
      expected,
      "props {props:?}"
    );
  }
}

#[test]
fn builtin_blocking_io_alias_is_followed_only_when_nothing_overrides_it() {
  for bits in 0_u8..16 {
    let [is_stream, has_alias, is_registered, is_target_known] = [1, 2, 4, 8].map(|bit| bits & bit != 0);
    assert_eq!(
      DispatcherLookupVerdict::follows_builtin_blocking_io_alias(is_stream, has_alias, is_registered, is_target_known),
      bits == 0b1001,
      "stream id {is_stream}, alias {has_alias}, registered {is_registered}, target known {is_target_known}"
    );
  }
}
