// SPDX-License-Identifier: Apache-2.0

#![cfg(test)]

extern crate alloc;

use std::rc::Rc;

#[allow(dead_code)] // The native controls additionally call the wrapping assertion.
mod checks;
mod critical;
#[path = "../../../crates/fraktor-actor-kernel/src/kernel/id_allocator.rs"]
mod id_allocator;
#[path = "../irq.rs"]
mod irq;

use critical::{assert_critical_section, Use};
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
