// SPDX-License-Identifier: Apache-2.0

//! A `LockCell` that takes a key.

use alloc::boxed::Box;
use core::{cell::UnsafeCell, marker::PhantomData};

use fraktor_actor_port::sync::RawLock;

use crate::{key::Key, level::Level, lock_after::LockAfter};

/// A value behind a port lock at level `L`, reached only inside
/// [`with`](Self::with), as the kernel's `LockCell`, which also takes a key.
///
/// ```
/// use lock_discipline_trial::{lock_order, with_root_key, KeyedCell, SpinRawLock};
/// # extern crate kernel_test_host;
/// lock_order!(Outer, Inner);
/// let outer = KeyedCell::<Outer, u32>::new(Box::new(SpinRawLock::default()), 1);
/// let inner = KeyedCell::<Inner, u32>::new(Box::new(SpinRawLock::default()), 2);
/// let sum = with_root_key(|key| outer.with(key, |a, key| inner.with(key, |b, _| *a + *b)));
/// assert_eq!(sum, 3);
/// ```
///
/// The key comes back when the section ends, so the same cell, or two cells
/// of one level, can be taken one after the other:
///
/// ```
/// use lock_discipline_trial::{lock_order, with_root_key, KeyedCell, SpinRawLock};
/// # extern crate kernel_test_host;
/// lock_order!(Mailbox);
/// let first = KeyedCell::<Mailbox, u32>::new(Box::new(SpinRawLock::default()), 1);
/// let second = KeyedCell::<Mailbox, u32>::new(Box::new(SpinRawLock::default()), 2);
/// let sum = with_root_key(|key| {
///   first.with(key, |a, _| *a) + first.with(key, |a, _| *a) + second.with(key, |b, _| *b)
/// });
/// assert_eq!(sum, 4);
/// ```
///
/// The same cell twice with the key the section was given: `Outer` is not
/// after `Outer`, so the bound fails.
///
/// ```compile_fail
/// use lock_discipline_trial::{lock_order, with_root_key, KeyedCell, SpinRawLock};
/// # extern crate kernel_test_host;
/// lock_order!(Outer, Inner);
/// let outer = KeyedCell::<Outer, u32>::new(Box::new(SpinRawLock::default()), 1);
/// with_root_key(|key| outer.with(key, |_, key| outer.with(key, |a, _| *a)));
/// ```
///
/// The same cell twice with the key from outside: the section's call borrows
/// it mutably, so the closure cannot use it.
///
/// ```compile_fail
/// use lock_discipline_trial::{lock_order, with_root_key, KeyedCell, SpinRawLock};
/// # extern crate kernel_test_host;
/// lock_order!(Outer, Inner);
/// let outer = KeyedCell::<Outer, u32>::new(Box::new(SpinRawLock::default()), 1);
/// with_root_key(|key| outer.with(key, |_, _| outer.with(key, |a, _| *a)));
/// ```
///
/// Against the order: `Outer` is not after `Inner`.
///
/// ```compile_fail
/// use lock_discipline_trial::{lock_order, with_root_key, KeyedCell, SpinRawLock};
/// # extern crate kernel_test_host;
/// lock_order!(Outer, Inner);
/// let outer = KeyedCell::<Outer, u32>::new(Box::new(SpinRawLock::default()), 1);
/// let inner = KeyedCell::<Inner, u32>::new(Box::new(SpinRawLock::default()), 2);
/// with_root_key(|key| inner.with(key, |b, key| outer.with(key, |a, _| *a + *b)));
/// ```
///
/// Two cells of one level, such as two mailboxes, cannot be held at once
/// either: the level cannot tell them apart. This is a limit of the scheme,
/// not a deadlock it found.
///
/// ```compile_fail
/// use lock_discipline_trial::{lock_order, with_root_key, KeyedCell, SpinRawLock};
/// # extern crate kernel_test_host;
/// lock_order!(Mailbox);
/// let first = KeyedCell::<Mailbox, u32>::new(Box::new(SpinRawLock::default()), 1);
/// let second = KeyedCell::<Mailbox, u32>::new(Box::new(SpinRawLock::default()), 2);
/// with_root_key(|key| first.with(key, |a, key| second.with(key, |b, _| *a + *b)));
/// ```
pub struct KeyedCell<L: Level, T> {
  lock: Box<dyn RawLock>,
  value: UnsafeCell<T>,
  _level: PhantomData<L>,
}

// SAFETY: the value moves with the cell, so the cell is `Send` when `T` is.
unsafe impl<L: Level, T: Send> Send for KeyedCell<L, T> {}
// SAFETY: every access to the value goes through `with`, which holds the
// lock; the `RawLock` contract lets one section run at a time.
unsafe impl<L: Level, T: Send> Sync for KeyedCell<L, T> {}

impl<L: Level, T> KeyedCell<L, T> {
  /// Puts `value` behind `lock`.
  pub fn new(lock: Box<dyn RawLock>, value: T) -> Self {
    Self { lock, value: UnsafeCell::new(value), _level: PhantomData }
  }

  /// Runs `f` on the value while holding the lock, and hands it a key at
  /// this cell's level for the locks it takes further in.
  pub fn with<A: Level, R>(&self, _key: &mut Key<A>, f: impl FnOnce(&mut T, &mut Key<L>) -> R) -> R
  where
    L: LockAfter<A>,
  {
    let mut f = Some(f);
    let mut result = None;
    let value = self.value.get();
    self.lock.lock(&mut || {
      let f = f.take().expect("RawLock::lock runs the section only once");
      // SAFETY: the lock is held, so no other section of this cell runs and
      // no other reference to the value exists until the section ends.
      result = Some(f(unsafe { &mut *value }, &mut Key::new()));
    });
    result.expect("RawLock::lock runs the section")
  }
}
