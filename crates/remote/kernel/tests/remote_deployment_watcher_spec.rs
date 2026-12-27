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

//! The extra supervisor notification of RemoteDeploymentWatcher.scala:39-52.

extern crate fraktor_remote_testkit;

mod support {
  mod serializing_system;
  pub(super) use serializing_system::start_system;
}

use std::sync::mpsc;

use fraktor_actor_kernel::kernel::actor::{Props, Terminated};
use fraktor_remote_kernel::kernel::remote_deployment_watcher::{RemoteDeploymentWatcher, WatchRemoteDeployment};
use support::start_system;

#[test]
fn only_the_latest_supervisor_receives_the_extra_notice() {
  let mut system = start_system();
  let (send, recv) = mpsc::channel();
  let supervisor = system.function_ref("parent", move |_, message| {
    send.send(message.downcast_ref::<Terminated>().expect("extra notice").clone()).unwrap();
  });
  let (old, stale) = mpsc::channel();
  let previous = system.function_ref("old", move |_, message| old.send(message).unwrap());
  let monitor =
    system.system_actor_of(Props::new(RemoteDeploymentWatcher::default), "remote-deployment-watcher").unwrap();
  let child = system.actor_of(Props::empty());
  let unrelated = system.actor_of(Props::empty());
  for parent in [previous, supervisor] {
    monitor.tell(WatchRemoteDeployment { actor: child.clone(), supervisor: parent }, monitor.no_sender());
  }
  system.run_until_idle();
  system.watch(&monitor, &unrelated);
  system.stop(&unrelated);
  system.run_until_idle();
  assert!(recv.try_recv().is_err());
  system.stop(&child);
  system.run_until_idle();
  let notice = recv.try_recv().expect("child was watched");
  assert_eq!(notice.target(), &child);
  assert!(notice.existence_confirmed());
  assert!(!notice.address_terminated());
  assert!(recv.try_recv().is_err());
  assert!(stale.try_recv().is_err());
  assert!(!system.is_actor_terminated(&monitor));
  drop(system.terminate());
  system.run_until_idle();
}

#[test]
fn forwards_the_reported_flags_and_forgets_the_supervisor() {
  for confirmed in [false, true] {
    for address in [false, true] {
      let mut system = start_system();
      let (send, recv) = mpsc::channel();
      let supervisor = system.function_ref("parent", move |_, message| {
        send.send(message.downcast_ref::<Terminated>().unwrap().clone()).unwrap();
      });
      let monitor =
        system.system_actor_of(Props::new(RemoteDeploymentWatcher::default), "remote-deployment-watcher").unwrap();
      let child = system.actor_of(Props::empty());
      monitor.tell(WatchRemoteDeployment { actor: child.clone(), supervisor: supervisor.clone() }, monitor.no_sender());
      system.run_until_idle();
      system.watch(&supervisor, &child);
      system.run_until_idle();
      monitor.send_death_watch_notification(&child, confirmed, address);
      system.run_until_idle();
      let event = recv.try_recv().expect("extra notification");
      assert_eq!(event.target(), &child);
      assert_eq!((event.existence_confirmed(), event.address_terminated()), (confirmed, address));
      system.watch(&monitor, &child);
      system.run_until_idle();
      monitor.send_death_watch_notification(&child, true, false);
      system.run_until_idle();
      assert!(recv.try_recv().is_err(), "registration survived termination");
      drop(system.terminate());
      system.run_until_idle();
    }
  }
}

/// A child can terminate before the parent registers it (RemoteDeploymentSpec.scala:143-153).
#[test]
fn immediate_death_is_reported_even_when_registration_arrives_late() {
  let mut system = start_system();
  let child = system.actor_of(Props::empty());
  system.stop(&child);
  system.run_until_idle();
  assert!(system.is_actor_terminated(&child));
  let (send, recv) = mpsc::channel();
  let supervisor = system.function_ref("late-parent", move |_, message| {
    send.send(message.downcast_ref::<Terminated>().unwrap().target().clone()).unwrap();
  });
  let monitor =
    system.system_actor_of(Props::new(RemoteDeploymentWatcher::default), "remote-deployment-watcher").unwrap();
  monitor.tell(WatchRemoteDeployment { actor: child.clone(), supervisor }, monitor.no_sender());
  system.run_until_idle();
  assert_eq!(recv.try_iter().collect::<Vec<_>>(), [child]);
  drop(system.terminate());
  system.run_until_idle();
}
