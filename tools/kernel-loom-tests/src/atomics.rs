// SPDX-License-Identifier: Apache-2.0

//! What the kernel's source finds under the name `portable_atomic` in this
//! crate, so that a model can put the kernel's own atomics under loom (#95).
//!
//! loom switches threads, and lets a load return an older value, only at its
//! own atomics. Outside a model that watches, each type here is
//! `portable_atomic`'s. While a [`Watching`] lives, an atomic made in one of
//! its files is loom's, and so is every fence. The rest stay plain, as the
//! record of a lock's holder does, which means something only to the holder:
//! loom would try every order of those accesses too, and learn nothing.
//!
//! A model can leave one kind of order out of the kernel's source
//! ([`LeftOut`]), to show that loom then finds the failure.

use core::cell::Cell;
use core::panic::Location;
use std::sync::OnceLock;
use std::thread;
use std::thread_local;

pub use plain_portable_atomic::{AtomicBool, AtomicI32, AtomicI64, AtomicU64, AtomicU8, Ordering};

/// The order that a model leaves out of what it watches.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LeftOut {
  /// None: the kernel's source as it is.
  Nothing,
  /// `Acquire`, at every load and every change.
  Acquire,
  /// `Release`, at every store and every change.
  Release,
  /// Every fence.
  Fences,
}

impl LeftOut {
  fn weaken(self, order: Ordering) -> Ordering {
    match (self, order) {
      | (Self::Acquire, Ordering::Acquire) | (Self::Release, Ordering::Release) => Ordering::Relaxed,
      | (Self::Acquire, Ordering::AcqRel) => Ordering::Release,
      | (Self::Release, Ordering::AcqRel) => Ordering::Acquire,
      | _ => order,
    }
  }
}

#[derive(Clone, Copy)]
struct Watch {
  files: &'static [&'static str],
  left_out: LeftOut,
}

thread_local! {
  // loom runs every thread of a model on the thread that called it, so all
  // of them read this one.
  static WATCH: Cell<Option<Watch>> = const { Cell::new(None) };
}

// A thread that unwinds out of a model drops what it holds, and loom may
// have ended its run by then.
fn watch() -> Option<Watch> {
  if thread::panicking() { None } else { WATCH.get() }
}

/// Puts the atomics of some files under loom until it is dropped, for the
/// models that the thread that made it runs. None of those files may hold an
/// atomic in a `static`: loom's atomics end with the run they were made in.
#[must_use]
pub struct Watching(());

impl Watching {
  /// Watches the atomics made in `files`, named by the ends of their paths,
  /// and every fence, without what `left_out` names.
  pub fn new(files: &'static [&'static str], left_out: LeftOut) -> Self {
    WATCH.set(Some(Watch { files, left_out }));
    Self(())
  }
}

impl Drop for Watching {
  fn drop(&mut self) {
    WATCH.set(None);
  }
}

/// `portable_atomic::fence`, or loom's while a model watches.
pub fn fence(order: Ordering) {
  match watch() {
    | None => plain_portable_atomic::fence(order),
    | Some(watch) if watch.left_out == LeftOut::Fences => {},
    | Some(_) => loom::sync::atomic::fence(order),
  }
}

macro_rules! atomic_that_loom_can_see {
  ($name:ident $(<$target:ident>)?, $value:ty, $($change:ident),+) => {
    #[doc = concat!("`portable_atomic::", stringify!($name), "`, or loom's while a model watches the file it is made in.")]
    pub struct $name $(<$target>)? {
      /// The value while nobody watches, and the first value of `seen`.
      plain: plain_portable_atomic::$name $(<$target>)?,
      made_in: &'static str,
      seen: OnceLock<loom::sync::atomic::$name $(<$target>)?>,
    }

    impl $(<$target>)? $name $(<$target>)? {
      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::new`.")]
      #[track_caller]
      pub const fn new(value: $value) -> Self {
        let made_in = Location::caller().file();
        Self { plain: plain_portable_atomic::$name::new(value), made_in, seen: OnceLock::new() }
      }

      // loom reports a causality violation when the thread that comes here
      // first is not ordered before the others: a model touches what it
      // watches before it starts its threads.
      fn seen(&self) -> Option<(&loom::sync::atomic::$name $(<$target>)?, LeftOut)> {
        let watch = watch()?;
        if !watch.files.iter().any(|file| self.made_in.ends_with(file)) {
          return None;
        }
        let seen = self.seen.get_or_init(|| loom::sync::atomic::$name::new(self.plain.load(Ordering::Relaxed)));
        Some((seen, watch.left_out))
      }

      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::load`.")]
      pub fn load(&self, order: Ordering) -> $value {
        match self.seen() {
          | None => self.plain.load(order),
          | Some((seen, left_out)) => seen.load(left_out.weaken(order)),
        }
      }

      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::store`.")]
      pub fn store(&self, value: $value, order: Ordering) {
        match self.seen() {
          | None => self.plain.store(value, order),
          | Some((seen, left_out)) => seen.store(value, left_out.weaken(order)),
        }
      }

      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::fetch_update`.")]
      pub fn fetch_update(
        &self,
        success: Ordering,
        failure: Ordering,
        update: impl FnMut($value) -> Option<$value>,
      ) -> Result<$value, $value> {
        match self.seen() {
          | None => self.plain.fetch_update(success, failure, update),
          | Some((seen, left_out)) => seen.fetch_update(left_out.weaken(success), left_out.weaken(failure), update),
        }
      }

      atomic_that_loom_can_see!(@exchange $name, $value: compare_exchange, compare_exchange_weak);
      atomic_that_loom_can_see!(@change $name, $value: $($change),+);
    }
  };
  (@exchange $name:ident, $value:ty: $($exchange:ident),+) => {
    $(
      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::", stringify!($exchange), "`.")]
      pub fn $exchange(
        &self,
        current: $value,
        new: $value,
        success: Ordering,
        failure: Ordering,
      ) -> Result<$value, $value> {
        match self.seen() {
          | None => self.plain.$exchange(current, new, success, failure),
          | Some((seen, left_out)) => {
            seen.$exchange(current, new, left_out.weaken(success), left_out.weaken(failure))
          },
        }
      }
    )+
  };
  (@change $name:ident, $value:ty: $($change:ident),+) => {
    $(
      #[doc = concat!("Mirrors `portable_atomic::", stringify!($name), "::", stringify!($change), "`.")]
      pub fn $change(&self, value: $value, order: Ordering) -> $value {
        match self.seen() {
          | None => self.plain.$change(value, order),
          | Some((seen, left_out)) => seen.$change(value, left_out.weaken(order)),
        }
      }
    )+
  };
}

atomic_that_loom_can_see!(AtomicU32, u32, swap, fetch_add, fetch_sub, fetch_or, fetch_and);
atomic_that_loom_can_see!(AtomicUsize, usize, swap, fetch_add, fetch_sub, fetch_or, fetch_and);
atomic_that_loom_can_see!(AtomicPtr<T>, *mut T, swap);
