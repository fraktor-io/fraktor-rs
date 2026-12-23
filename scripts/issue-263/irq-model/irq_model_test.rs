// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

extern crate alloc;

use core::sync::atomic::Ordering;
use std::rc::Rc;

#[allow(dead_code)] // The native controls additionally call the wrapping assertion.
mod checks;
mod critical;
#[path = "../../../crates/actor/kernel/src/kernel/sync/critical_u64.rs"]
mod critical_u64;
#[path = "../../../crates/actor/kernel/src/kernel/id_allocator.rs"]
mod id_allocator;
#[path = "../irq.rs"]
mod irq;

use critical::{assert_critical_section, Use};
use critical_u64::CriticalU64;
use id_allocator::IdAllocator;

#[test]
fn actor_ids_use_the_checked_allocator() {
  assert_critical_section(Use::ActorId, IdAllocator::new, IdAllocator::next, IdAllocator::current_value);
}

#[test]
fn spawn_names_use_the_checked_allocator() {
  assert_critical_section(Use::SpawnName, IdAllocator::new, IdAllocator::next, IdAllocator::current_value);
}

#[test]
fn list_ids_use_the_checked_allocator_with_the_existing_panic_text() {
  assert_critical_section(Use::ListId, IdAllocator::new, IdAllocator::next_list, IdAllocator::current_value);
}

fn irq_order(outer_mask: bool, take: fn(&IdAllocator) -> u64) {
  irq::within_deadline(move || {
    let allocator = Rc::new(IdAllocator::new(irq::START));
    let interrupt_allocator = Rc::clone(&allocator);
    irq::assert_irq_order(outer_mask, || take(&allocator), move || take(&interrupt_allocator));
  });
}

#[test]
fn actor_id_irq_runs_after_release() {
  irq_order(false, IdAllocator::next);
}

#[test]
fn actor_id_irq_stays_pending_under_an_outer_mask() {
  irq_order(true, IdAllocator::next);
}

#[test]
fn spawn_name_irq_runs_after_release() {
  irq_order(false, IdAllocator::next);
}

#[test]
fn spawn_name_irq_stays_pending_under_an_outer_mask() {
  irq_order(true, IdAllocator::next);
}

#[test]
fn list_id_irq_runs_after_release() {
  irq_order(false, IdAllocator::next_list);
}

#[test]
fn list_id_irq_stays_pending_under_an_outer_mask() {
  irq_order(true, IdAllocator::next_list);
}

#[test]
fn exhaustion_panics_after_the_section_restores_the_prior_mask() {
  let uses = [
    ("actor IDs", IdAllocator::next as fn(&IdAllocator) -> u64),
    ("spawn names", IdAllocator::next),
    ("list IDs", IdAllocator::next_list),
  ];
  for (purpose, take) in uses {
    let allocator = IdAllocator::new(u64::MAX);
    irq::assert_panic_restores_mask(|| take(&allocator), || allocator.current_value(), purpose);
  }
}

fn count(value: &CriticalU64) -> u64 {
  value.fetch_add(1, Ordering::Relaxed)
}

fn wide_count_irq_order(outer_mask: bool) {
  irq::within_deadline(move || {
    let value = Rc::new(CriticalU64::new(irq::START));
    let interrupt_value = Rc::clone(&value);
    irq::assert_irq_order(outer_mask, || count(&value), move || count(&interrupt_value));
  });
}

#[test]
fn wide_count_irq_runs_after_release() {
  wide_count_irq_order(false);
}

#[test]
fn wide_count_irq_stays_pending_under_an_outer_mask() {
  wide_count_irq_order(true);
}

#[test]
fn wide_count_loses_no_step_of_contexts_that_count_at_once() {
  let shared = CriticalU64::new(checks::CARRY_START);
  checks::concurrent(|| count(&shared));
}

#[test]
fn wide_count_wraps_around_as_an_atomic_does() {
  let value = CriticalU64::new(u64::MAX);
  assert_eq!(value.fetch_add(2, Ordering::Relaxed), u64::MAX);
  assert_eq!(value.load(Ordering::Relaxed), 1);
}

#[test]
fn wide_update_loses_no_step_of_contexts_that_update_at_once() {
  let shared = CriticalU64::new(checks::CARRY_START);
  checks::concurrent(|| {
    shared.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |value| value.checked_add(1)).expect("below the limit")
  });
}

#[test]
fn wide_update_that_an_irq_overtakes_starts_over() {
  let value = CriticalU64::new(1);
  let mut seen = Vec::new();
  let before = value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |found| {
    seen.push(found);
    if seen.len() == 1 {
      count(&value);
    }
    Some(found * 10)
  });
  assert_eq!((before, seen, value.load(Ordering::Relaxed)), (Ok(2), vec![1, 2], 20));
}

#[test]
fn wide_update_may_leave_the_value() {
  let value = CriticalU64::new(7);
  assert_eq!(value.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |_| None), Err(7));
  assert_eq!(value.load(Ordering::Relaxed), 7);
}
