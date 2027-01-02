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

//! The transitions, the age and the priority of `Member.scala`, which has no spec of its own.

use fraktor_cluster_domain::{
  app_version::AppVersion,
  member::{
    DataCenter, DifferentDataCenters, Member,
    MemberStatus::{self, *},
    NodeUid, Roles, UpNumber,
  },
};

use crate::support::{joining, node, with_status, Node};

const ALL: [MemberStatus; 9] =
  [Joining, WeaklyUp, Up, Leaving, Exiting, Down, Removed, PreparingForShutdown, ReadyForShutdown];

fn member(port: u16) -> Member<Node> {
  joining(node("host", port, 0), "default")
}

/// Lines 301-311, all 81 pairs.
#[test]
fn a_status_changes_only_as_the_table_allows() {
  let allowed: [(MemberStatus, &[MemberStatus]); 9] = [
    (Joining, &[WeaklyUp, Up, Leaving, Down, Removed]),
    (WeaklyUp, &[Up, Leaving, Down, Removed]),
    (Up, &[Leaving, Down, Removed, PreparingForShutdown]),
    (Leaving, &[Exiting, Down, Removed]),
    (Down, &[Removed]),
    (Exiting, &[Removed, Down]),
    (PreparingForShutdown, &[ReadyForShutdown, Removed, Leaving, Down]),
    (ReadyForShutdown, &[Removed, Leaving, Down]),
    (Removed, &[]),
  ];
  for (from, targets) in allowed {
    let member = with_status(&member(1), from);
    for to in ALL {
      assert_eq!(from.can_become(to), targets.contains(&to), "{from:?} -> {to:?}");
      match member.copy_status(to) {
        | Ok(changed) => {
          assert!(from == to || targets.contains(&to), "{from:?} -> {to:?}");
          assert_eq!(changed.status(), to);
        },
        | Err(refused) => {
          assert!(from != to && !targets.contains(&to), "{from:?} -> {to:?}");
          assert_eq!((refused.from(), refused.to()), (from, to));
        },
      }
    }
  }
}

/// Lines 103-105.
#[test]
fn a_member_comes_up_with_its_number() {
  let up = member(1).copy_up(UpNumber::new(3)).unwrap();
  assert_eq!((up.status(), up.up_number()), (Up, Some(UpNumber::new(3))));
  let again = up.copy_up(UpNumber::new(4)).unwrap();
  assert_eq!(
    (again.status(), again.up_number()),
    (Up, Some(UpNumber::new(4))),
    "a member that is up takes the new number"
  );
  let refused = with_status(&member(1), Down).copy_up(UpNumber::new(3)).unwrap_err();
  assert_eq!((refused.from(), refused.to()), (Down, Up));
  assert_eq!(refused.to_string(), "Invalid member status transition [ Down -> Up]");
}

/// Lines 103-105: `copyUp` takes every `Int`, also the one of a member that is not up (line 121). A leader
/// reaches it with `1 + youngest.upNumber` (`ClusterDaemon.scala:1500-1501`).
#[test]
fn a_member_comes_up_with_every_number() {
  for value in [i32::MIN, -1, 0, 1, i32::MAX - 1, i32::MAX] {
    let up = member(1).copy_up(UpNumber::new(value)).unwrap();
    assert_eq!((up.status(), up.up_number().map(UpNumber::get)), (Up, Some(value)));
  }
  assert_eq!(UpNumber::new(i32::MAX), UpNumber::MAX);
}

/// Lines 83-92.
#[test]
fn the_older_member_has_the_lower_number_and_then_the_lower_address() {
  let (first, second) = (member(1), member(2));
  let up = |member: &Member<Node>, value| member.copy_up(UpNumber::new(value)).unwrap();
  let last = i32::MAX - 1;
  let cases = [
    (up(&second, 1), up(&first, 2), true),
    (up(&second, 2), up(&first, 1), false),
    (up(&first, 2), up(&second, 2), true),
    (up(&second, 2), up(&first, 2), false),
    (up(&second, -1), up(&first, 0), true),
    (up(&first, 0), up(&second, -1), false),
    (up(&second, i32::MIN), up(&first, last), true),
    (up(&second, last), first.clone(), true),
    (first.clone(), up(&second, last), false),
    (first.clone(), second.clone(), true),
    (second, first, false),
  ];
  for (a, b, older) in cases {
    assert_eq!(a.is_older_than(&b), Ok(older), "{a:?} and {b:?}");
  }
}

/// Lines 88-91 and 121: a member that came up with `Int.MaxValue` ties with one that is not up, and the
/// address decides.
#[test]
fn the_highest_number_ties_with_a_member_that_is_not_up() {
  let (first, second) = (member(1), member(2));
  let up = |member: &Member<Node>, value| member.copy_up(UpNumber::new(value)).unwrap();
  let cases = [
    (up(&second, i32::MAX), first.clone(), false),
    (first.clone(), up(&second, i32::MAX), true),
    (up(&first, i32::MAX), second.clone(), true),
    (second.clone(), up(&first, i32::MAX), false),
    (up(&first, i32::MAX), up(&second, i32::MAX), true),
    (up(&second, i32::MAX), up(&first, i32::MAX), false),
    (up(&second, i32::MAX - 1), up(&first, i32::MAX), true),
    (up(&first, i32::MAX), up(&second, i32::MAX - 1), false),
    (up(&first, i32::MAX), first.clone(), false),
  ];
  for (a, b, older) in cases {
    assert_eq!(a.is_older_than(&b), Ok(older), "{a:?} and {b:?}");
  }
}

#[test]
fn two_incarnations_of_a_node_have_the_same_age() {
  let (old, new) = (joining(node("host", 1, -3), "default"), joining(node("host", 1, 5), "default"));
  assert_eq!(old.is_older_than(&new), Ok(false));
  assert_eq!(new.is_older_than(&old), Ok(false));
}

/// Lines 84-87.
#[test]
fn members_of_different_data_centers_have_no_common_age() {
  let (here, there) = (member(1), joining(node("host", 2, 0), "dc2"));
  assert_eq!(here.is_older_than(&there), Err(DifferentDataCenters));
  assert_eq!(Member::highest_priority(here.clone(), there.clone()), Err(DifferentDataCenters));
  let up = there.copy_status(Up).unwrap();
  assert_eq!(Member::highest_priority(here, up).map(|kept| kept.status()), Ok(Up), "the status decides alone");
}

/// Lines 205-228, all 81 pairs. The list has the status that a merge drops first.
#[test]
fn a_merge_keeps_the_status_that_is_further_along() {
  let order = [Joining, WeaklyUp, Up, PreparingForShutdown, Leaving, Exiting, Down, ReadyForShutdown, Removed];
  for (first_place, first) in order.into_iter().enumerate() {
    for (second_place, second) in order.into_iter().enumerate() {
      let kept =
        Member::highest_priority(with_status(&member(1), first), with_status(&member(1), second)).unwrap().status();
      assert_eq!(kept, order[first_place.max(second_place)], "{first:?} and {second:?}");
    }
  }
}

/// Lines 206-208.
#[test]
fn a_merge_keeps_the_older_view_of_one_status() {
  let (older, younger) = (member(1).copy_up(UpNumber::new(1)).unwrap(), member(1).copy_up(UpNumber::new(2)).unwrap());
  for (a, b) in [(&older, &younger), (&younger, &older)] {
    assert_eq!(Member::highest_priority(a.clone(), b.clone()).unwrap().up_number(), Some(UpNumber::new(1)));
  }
}

/// `ClusterSettings.scala:163-169`.
#[test]
fn the_roles_name_the_data_center() {
  let roles = Roles::new(["backend", "a"], DataCenter::new("east")).unwrap();
  assert_eq!(roles.iter().collect::<Vec<_>>(), ["a", "backend", "dc-east"]);
  let member = Member::new(node("host", 1, 0), roles, AppVersion::parse("1.2").unwrap());
  assert!(member.has_role("backend") && member.has_role("dc-east") && !member.has_role("frontend"));
  assert_eq!(member.data_center().as_str(), "east");
  assert_eq!(member.app_version().as_str(), "1.2");
  assert_eq!(Roles::default().iter().collect::<Vec<_>>(), ["dc-default"]);
  assert_eq!(Roles::default().data_center(), &DataCenter::default());
  let refused = Roles::new(["a", "dc-west"], DataCenter::default()).unwrap_err();
  assert_eq!(refused.role(), "dc-west");
}

/// Only what starts with `dc-` is reserved (`ClusterSettings.scala:163-169`).
#[test]
fn a_role_that_starts_like_the_data_center_role_is_refused() {
  for role in ["dc-", "dc--", "dc-\u{65E5}"] {
    assert_eq!(Roles::new([role], DataCenter::default()).unwrap_err().role(), role);
  }
  for role in ["", "d", "dc", "dc_", "DC-", "Dc-a", " dc-", "adc-", "d-c", "\u{FF44}c-", "dc\u{2010}"] {
    assert!(Roles::new([role], DataCenter::default()).unwrap().contains(role), "{role:?}");
  }
}

#[test]
fn a_uid_keeps_its_bits_and_is_signed() {
  for bits in [0, 1, i64::MAX as u64, 1 << 63, u64::MAX] {
    assert_eq!(NodeUid::new(bits).bits(), bits);
  }
  assert!(NodeUid::new(u64::MAX) < NodeUid::new(0));
  assert!(NodeUid::new(1 << 63) < NodeUid::new(i64::MAX as u64));
}
