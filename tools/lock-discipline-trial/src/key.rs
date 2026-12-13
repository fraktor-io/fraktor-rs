// SPDX-License-Identifier: Apache-2.0

//! The key a lock is taken with.

use core::marker::PhantomData;

use crate::level::Level;

/// Proof that the caller holds no lock at a level after `L`.
///
/// It has no public constructor: a key comes from
/// [`with_root_key`](crate::with_root_key) at the top of an execution
/// context, or from [`KeyedCell::with`](crate::KeyedCell::with), which hands
/// the section a key at the cell's level while it mutably borrows the key it
/// was given. Code that receives no `&mut Key` (a `Waker`, a `Drop`, a
/// `'static` callback) cannot take a keyed lock without claiming a root,
/// and the root claim is checked at run time only when the host names its
/// contexts. On a host without context names a nested root is not refused,
/// so the same keyed lock can be entered again and may wait forever.
///
/// It is neither `Send` nor `Sync`, so it stays in the context that holds the
/// locks it stands for.
///
/// A switch in the shape of #1282, whose operations take a key and run the
/// caller's action under the switch's lock. The action gets the switch's key,
/// so it may take a lock after the switch:
///
/// ```
/// use lock_discipline_trial::{
///   lock_order, with_root_key, Key, KeyedCell, Level, LockAfter, SpinRawLock,
/// };
/// # extern crate kernel_test_host;
/// lock_order!(SwitchLock, Later);
/// struct Switch(KeyedCell<SwitchLock, bool>);
/// impl Switch {
///   fn switch_off<A: Level>(&self, key: &mut Key<A>) -> bool
///   where
///     SwitchLock: LockAfter<A>, {
///     self.0.with(key, |on, _| core::mem::replace(on, false))
///   }
///
///   fn switch_on_with<A: Level>(
///     &self,
///     key: &mut Key<A>,
///     action: impl FnOnce(&mut Key<SwitchLock>),
///   ) where
///     SwitchLock: LockAfter<A>, {
///     self.0.with(key, |on, key| {
///       *on = true;
///       action(key)
///     })
///   }
/// }
/// let switch = Switch(KeyedCell::new(Box::new(SpinRawLock::default()), false));
/// let later = KeyedCell::<Later, u32>::new(Box::new(SpinRawLock::default()), 0);
/// with_root_key(|key| switch.switch_on_with(key, |key| later.with(key, |n, _| *n += 1)));
/// with_root_key(|key| switch.switch_off(key));
/// ```
///
/// An action that operates the same switch, which hung in #1282, does not
/// compile: `SwitchLock` is not after `SwitchLock`.
///
/// ```compile_fail
/// use lock_discipline_trial::{lock_order, with_root_key, Key, KeyedCell, Level, LockAfter, SpinRawLock};
/// # extern crate kernel_test_host;
/// lock_order!(SwitchLock, Later);
/// struct Switch(KeyedCell<SwitchLock, bool>);
/// impl Switch {
///   fn switch_off<A: Level>(&self, key: &mut Key<A>) -> bool where SwitchLock: LockAfter<A> {
///     self.0.with(key, |on, _| core::mem::replace(on, false))
///   }
///   fn switch_on_with<A: Level>(&self, key: &mut Key<A>, action: impl FnOnce(&mut Key<SwitchLock>))
///   where SwitchLock: LockAfter<A> {
///     self.0.with(key, |on, key| { *on = true; action(key) })
///   }
/// }
/// let switch = Switch(KeyedCell::new(Box::new(SpinRawLock::default()), false));
/// with_root_key(|key| switch.switch_on_with(key, |key| { switch.switch_off(key); }));
/// ```
///
/// Nor can code that was handed no key make one, as a `Waker` would need to:
///
/// ```compile_fail
/// use lock_discipline_trial::{Key, Unlocked};
/// let _key = Key::<Unlocked>::new();
/// ```
pub struct Key<L: Level> {
  _level: PhantomData<(L, *const ())>,
}

impl<L: Level> Key<L> {
  pub(crate) const fn new() -> Self {
    Self { _level: PhantomData }
  }
}
