// SPDX-License-Identifier: Apache-2.0

use std::{cell::Cell, hint::black_box};

use super::*;

#[test]
fn the_first_reply_is_announced_once_and_before_the_memory_is_read() {
  let announced = Cell::new(0);
  let figures = first_reply(|| announced.set(announced.get() + 1)).expect("a reply");
  assert_eq!((announced.get(), &figures["first_replies"]), (1, &json!(1)));
}

#[test]
fn the_resident_memory_has_the_unit_of_the_maximum() {
  let (resident, maximum) = (resident_kib().expect("the resident memory"), ProcessUsage::read().max_rss_kib);
  // A wrong unit would be off by a factor of 1024.
  assert!(resident > 1024 && resident < 2 * maximum, "{resident} of {maximum} KiB");
}

#[test]
fn the_resident_memory_grows_with_what_is_in_use() {
  let before = resident_kib().expect("the resident memory");
  let held = black_box(vec![1_u8; 64 << 20]);
  let after = resident_kib().expect("the resident memory");
  assert!(after > before + (32 << 10), "{before} KiB before and {after} KiB after");
  drop(held);
}
