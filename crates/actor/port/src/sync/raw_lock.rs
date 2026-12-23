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

//! The port for one lock that the kernel takes.

use crate::sync::AcquireRefusal;

#[cfg(test)]
#[path = "raw_lock_test.rs"]
mod tests;

/// A lock that runs one closed section at a time.
///
/// The kernel guards a value with a lock it does not choose: the adaptor's
/// [`LockFactory`](crate::sync::LockFactory) makes one for each value. A thread pool
/// passes a lock that puts a waiting thread to sleep, an embedded target passes
/// a lock built on a critical section, and a system that one thread drives can
/// spin. The lock is called through `dyn`,
/// so its type never reaches the kernel's public types.
///
/// # Taking and releasing in two calls
///
/// Every lock runs closed sections, with [`lock`](Self::lock) and
/// [`try_lock`](Self::try_lock). A section goes through a `dyn` call, so what
/// it captures and returns goes through memory each time. A lock that can be
/// taken in one call and released in another may offer that too, with
/// [`try_acquire`](Self::try_acquire) and [`release`](Self::release): the
/// kernel then runs its own code between the two calls (#2379).
///
/// The two are optional, and a lock writes both or neither. A lock that can
/// only run closed sections, such as one on `critical_section::with`, keeps
/// the defaults: `try_acquire` takes nothing, so `release` is never called,
/// and every section runs in `lock` or `try_lock`.
///
/// `try_acquire` says why it took nothing, and the kernel goes on from there:
///
/// - After [`Held`](AcquireRefusal::Held) it does not ask again. It waits in
///   `lock`, or gives up where it must not wait.
/// - After [`SectionsOnly`](AcquireRefusal::SectionsOnly), the answer of the
///   default, it asks `try_lock`, and waits in `lock` only when `try_lock`
///   found the lock held.
///
/// Either way `lock`, which may put its caller to sleep, is called only for a
/// lock that was found held.
///
/// The kernel keeps these promises to a lock that writes the two:
///
/// - it calls `release` once for each `try_acquire` that took the lock, in
///   the execution context that took it, also when the code in between
///   unwinds;
/// - a context that has taken several locks releases them in the reverse
///   order;
/// - between the two calls it runs what it would run in a section, and
///   nothing else.
///
/// # A lock that masks interrupts
///
/// A lock may keep an interrupt out by masking interrupts while a section
/// runs. `lock` and `try_lock` put the old state back when the section
/// returns. Between `try_acquire` and `release` no call of the lock is on the
/// stack, so a lock that writes the two keeps this itself:
///
/// - **Only the taker releases.** `try_acquire` masks interrupts, takes the
///   lock, and only then stores the state it found, in the lock. `release`
///   reads that state, frees the lock, and restores the state last. No one
///   else touches the stored state while the lock is held.
/// - **A refusal leaves nothing behind.** When the lock is not free,
///   `try_acquire` restores the state it found before it returns, and does
///   not touch the state that the holder stored.
/// - **Nothing repairs a forgotten release.** The lock stays held and
///   interrupts stay masked until `release` runs. The kernel releases from a
///   guard for this reason.
/// - **A section that unwinds releases as one that returns does.** The guard
///   calls `release` while the panic unwinds, so `release` must not rely on
///   the section having finished. On a target that aborts on a panic nothing
///   is released, as in a closed section.
///
/// # Safety
///
/// The kernel hands out `&mut` access to the guarded value inside `section`,
/// so an implementation must:
///
/// - run `section` exactly once per call to [`lock`](Self::lock), and at
///   most once per call to [`try_lock`](Self::try_lock): once when it returns
///   `true`, never when it returns `false`;
/// - never run two sections of the same lock at the same time, on any thread
///   or in any interrupt, and also not on the same thread: a call to `lock`
///   from inside a section of the same lock must not run its section (it may
///   panic, or block forever, but it must not enter), and a call to
///   `try_lock` from there returns `false`;
/// - make every write of one section visible to the sections that run after
///   it: releasing the lock is a release and taking it is an acquire, as for
///   any mutex, so that the end of a section happens before the start of the
///   next one, also on another thread;
/// - release the lock when `section` unwinds.
///
/// An implementation that writes [`try_acquire`](Self::try_acquire) and
/// [`release`](Self::release) must also:
///
/// - return `Ok` from `try_acquire` only when that call took the lock, and
///   change nothing when it returns `Err`;
/// - keep the lock held from then until `release`, as if a section ran: no
///   section of `lock` or `try_lock` runs and no other `try_acquire` returns
///   `Ok`, on any thread, in any interrupt, or in the context that holds the
///   lock. Nothing but `release` ends it;
/// - make every write of one holder visible to the next one, whichever way
///   each of them took the lock: `try_acquire` takes it with an acquire, and
///   `release` lets it go with a release.
///
/// The same-thread rule is where a lock differs from
/// `critical_section::with` and from embassy-sync's `CriticalSectionRawMutex`
/// and `ThreadModeRawMutex`: those let the same thread enter again, which is
/// sound for embassy-sync's `Mutex` only because it hands out `&T` and leaves
/// the borrow check to a `RefCell`. An implementation on them must add its own
/// check, such as a flag per lock that a nested `lock` finds set and panics
/// on, before it runs `section`.
///
/// Besides what safety needs, the kernel expects two more things. A lock
/// ignores any poisoning an unwind leaves behind, so that the next section
/// still runs. And `release` does not panic, because it also runs while a
/// panic unwinds, where a second panic ends the process.
pub unsafe trait RawLock: Send + Sync {
  /// Runs `section` while holding the lock.
  fn lock(&self, section: &mut dyn FnMut());

  /// Runs `section` while holding the lock and returns `true` when the lock
  /// is free now; returns `false` at once, without running `section`, when
  /// any section of this lock runs, on another thread or further out on the
  /// caller's own stack.
  ///
  /// A lock that cannot tell may return `false` where `lock` would have
  /// waited, but never runs `section` while another section of the lock
  /// runs.
  fn try_lock(&self, section: &mut dyn FnMut()) -> bool;

  /// Takes the lock when it is free now and returns `Ok`: the lock is then
  /// held until [`release`](Self::release). Otherwise returns at once why it
  /// did not take the lock.
  ///
  /// The default takes nothing and returns
  /// [`SectionsOnly`](AcquireRefusal::SectionsOnly), for a lock that can only
  /// run closed sections. A lock that writes this method writes `release`
  /// too; see
  /// [Taking and releasing in two calls](Self#taking-and-releasing-in-two-calls).
  ///
  /// # Errors
  ///
  /// Returns [`Held`](AcquireRefusal::Held) when the lock is held, and
  /// [`SectionsOnly`](AcquireRefusal::SectionsOnly) when it only runs closed
  /// sections.
  #[must_use = "a lock that was taken stays held until `release`"]
  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    Err(AcquireRefusal::SectionsOnly)
  }

  /// Lets go of the lock that [`try_acquire`](Self::try_acquire) took.
  ///
  /// The default panics, because a lock that keeps it takes nothing in
  /// `try_acquire` and so has nothing to release.
  ///
  /// # Safety
  ///
  /// A call of `try_acquire` on this lock returned `Ok` in the execution
  /// context of the caller, and the lock has not been released since.
  unsafe fn release(&self) {
    panic!("a `RawLock` that takes the lock in `try_acquire` must also write `release`")
  }
}
