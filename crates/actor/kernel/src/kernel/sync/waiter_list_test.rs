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

use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::thread;
use std::vec::Vec;

use fraktor_actor_port::WakeSignal;

use super::WaiterList;
use crate::kernel::sync::Arc;

const CONTEXTS: usize = 4;
const ROUNDS: usize = 100;

#[derive(Clone, Default)]
struct Raises(Arc<AtomicUsize>);

impl WakeSignal for Raises {
  fn notify(&self) {
    self.0.fetch_add(1, Ordering::Relaxed);
  }

  fn wait(&self, _max: Duration) -> bool {
    unreachable!("the list raises signals and waits on none")
  }
}

fn add(list: &WaiterList) -> Raises {
  let raises = Raises::default();
  list.add(Arc::new(raises.clone()));
  raises
}

fn state_of(raises: &Raises) -> (usize, usize) {
  (raises.0.load(Ordering::Relaxed), Arc::strong_count(&raises.0) - 1)
}

#[test]
fn a_wake_raises_every_signal_once_and_lets_go_of_it() {
  let list = WaiterList::new();
  let signals = [(); 3].map(|()| add(&list));

  list.wake_all();
  list.wake_all();

  assert_eq!(signals.each_ref().map(state_of), [(1, 0); 3]);
}

#[test]
fn a_list_that_goes_lets_go_of_its_signals_without_a_raise() {
  let list = WaiterList::new();
  let signals = [(); 3].map(|()| add(&list));
  assert_eq!(signals.each_ref().map(state_of), [(0, 1); 3]);

  drop(list);

  assert_eq!(signals.each_ref().map(state_of), [(0, 0); 3]);
}

// Each context frees waiters while the others add theirs, so the allocator
// hands out addresses that `add` may still compare with.
#[test]
fn contexts_that_add_and_wake_at_once_raise_every_signal_once() {
  let list = WaiterList::new();
  let signals: Vec<Raises> = thread::scope(|scope| {
    let contexts = [(); CONTEXTS].map(|()| {
      scope.spawn(|| {
        let add_and_wake = |_| {
          let raises = add(&list);
          list.wake_all();
          raises
        };
        (0..ROUNDS).map(add_and_wake).collect::<Vec<_>>()
      })
    });
    contexts.into_iter().flat_map(|context| context.join().expect("no panic")).collect()
  });

  assert_eq!(signals.len(), CONTEXTS * ROUNDS);
  assert!(signals.iter().map(state_of).all(|state| state == (1, 0)));
}
