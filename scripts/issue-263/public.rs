// SPDX-License-Identifier: Apache-2.0

use fraktor_actor::kernel::{
  actor::{Actor, ActorContext, Props},
  double_linked_list::DoubleLinkedList,
  message::Message,
};
use fraktor_testkit::fraktorspec::FraktorSpec;

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) {}
}

#[test]
fn refs_from_two_systems_are_distinct_even_at_the_same_path() {
  let mut first = FraktorSpec::new("Issue263");
  let mut second = FraktorSpec::new("Issue263");
  let a = first.system_mut().actor_of_named(Props::new(|| Idle), "same").expect("free name");
  let b = second.system_mut().actor_of_named(Props::new(|| Idle), "same").expect("free name");
  assert_eq!(a.path(), b.path());
  assert_ne!(a, b);
}

#[test]
fn node_ids_stay_with_their_lists() {
  let mut first = DoubleLinkedList::new();
  let mut second = DoubleLinkedList::new();
  let a = first.append(11);
  let b = second.append(22);
  assert_eq!(first.get(a), Some(&11));
  assert_eq!(second.get(b), Some(&22));
  assert_eq!(first.get(b), None);
  assert_eq!(second.get(a), None);
}
