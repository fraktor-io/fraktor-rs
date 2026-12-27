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

//! Deployments and selections that the contract leaves out (`RemoteDaemon.scala:118-277`).

use fraktor_actor_kernel::kernel::actor::{
  actor_ref::ActorRef,
  actor_selection::{SelectChildPattern, SelectionPathElement},
  Identify,
};

use super::{DaemonHost, Request, Supervisor, Trust};

fn elements_with(child: usize, more: &[&str]) -> Vec<SelectionPathElement> {
  let elements = DaemonHost::elements(child).into_iter().chain(more.iter().map(|name| (*name).to_owned()));
  DaemonHost::names(elements.collect())
}

fn is(found: Option<Option<ActorRef>>, actor: &ActorRef) -> bool {
  found.flatten().is_some_and(|found| found == *actor)
}

/// `RemoteDaemon.scala:244-266`: the path keeps its elements and its uid, and gets the address of this node.
#[test]
fn a_child_gets_the_path_of_the_message_on_this_node() {
  let mut host = DaemonHost::new(Trust::Open);
  host.deploy(1, Request::ListedClass);
  let (path, _) = host.provider.created()[0].clone();
  let expected = format!("fraktor://daemon/remote/{}#41", DaemonHost::elements(1).join("/"));
  assert_eq!(path.to_serialization_format(), expected);
  assert!(host.log()[0].starts_with("debug: Received command [DaemonMsgCreate("), "{:?}", host.log());
  host.finish();
}

/// `ActorRef.scala:779-788`: the old child is stopped, and its end does not remove the new one.
#[test]
fn a_child_with_the_name_of_another_one_replaces_it() {
  let mut host = DaemonHost::new(Trust::Open);
  host.deploy(1, Request::ListedClass);
  let old = host.child(1);
  host.deploy(1, Request::ListedClass);
  let new = host.child(1);
  assert!(host.log().last().is_some_and(|line| line.starts_with("debug: replacing child at [")), "{:?}", host.log());
  assert!(is(host.identify(elements_with(1, &[])), &new));

  host.run_held(1);
  assert!(host.node.system.is_actor_terminated(&old), "the old child is told to stop");
  assert!(!host.node.system.is_actor_terminated(&new));
  assert!(is(host.identify(elements_with(1, &[])), &new), "the name still belongs to the new child");
  assert_eq!(host.provider.watched(), [DaemonHost::supervisor(Supervisor::West)], "one child is left");

  host.end_child(1);
  assert!(host.provider.watched().is_empty());
  host.finish();
}

/// `RemoteDaemon.scala:120-143, 195-212`.
#[test]
fn a_selection_finds_children_and_actors_below_them() {
  let mut host = DaemonHost::new(Trust::Open);
  host.deploy(1, Request::ListedClass);
  let child = host.child(1);

  let detour = [
    vec![SelectionPathElement::Parent, SelectionPathElement::ChildName("away".to_owned())],
    vec![SelectionPathElement::Parent],
    elements_with(1, &[]),
  ];
  assert!(is(host.identify(detour.concat()), &child), "a step up from the daemon stays there");
  assert_eq!(host.identify(elements_with(1, &["nobody"])), Some(None), "the child has no such child");

  let uid = child.uid();
  let mut with_uid = DaemonHost::elements(1);
  let name = with_uid.pop().expect("a name");
  let select = |uid: &str| DaemonHost::names([with_uid.clone(), vec![format!("{name}#{uid}")]].concat());
  assert!(is(host.identify(select(&uid.to_string())), &child));
  assert_eq!(host.identify(select(&(uid ^ 1).to_string())), Some(None), "another incarnation is not there");

  assert_eq!(host.identify(select("seven")), None, "a uid is a number");
  let log = host.log();
  let last = log.last().expect("an error");
  assert!(last.starts_with("error: exception while processing remote command ["), "{last}");
  host.finish();
}

/// `RemoteDaemon.scala:203-206`: the child gets what is left of the selection from the pattern on.
#[test]
fn a_selection_with_a_pattern_goes_on_from_the_child() {
  let mut host = DaemonHost::new(Trust::Open);
  host.deploy(1, Request::ListedClass);
  let pattern =
    |text: &str| vec![elements_with(1, &[]), vec![SelectionPathElement::ChildPattern(SelectChildPattern::new(text))]];
  assert_eq!(host.identify(pattern("other*").concat()), Some(None), "the child looks for its children");
  assert_eq!(host.identify(pattern("hel?").concat()), None, "the held child gets the question");
  host.run_held(1);
  let below = host.last_answer().expect("the held child answers");
  assert!(below.path().to_string().ends_with("/held"), "{below}");
  host.finish();
}

/// `RemoteDaemon.scala:214-222, 236`.
#[test]
fn the_daemon_tells_who_it_is_and_reports_what_it_does_not_know() {
  let mut host = DaemonHost::new(Trust::Open);
  host.tell(Identify::new(1_000_usize));
  assert_eq!(host.last_answer().as_ref(), Some(host.daemon.actor_ref()));

  host.tell("what is this");
  let log = host.log();
  assert!(log[0].starts_with("warning: Unknown message [what is this] received by ["), "{log:?}");

  let this = host.daemon.actor_ref().clone();
  this.send_death_watch_notification(&host.node.system.system_guardian(), true, false);
  assert!(host.log()[1].starts_with("warning: trying to remove non-child "), "{:?}", host.log());
  host.finish();
}
