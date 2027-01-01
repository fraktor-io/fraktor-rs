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

use super::{
  ClosedSystemMessageKind, ClosedSystemMessageRoute, EnvelopePayloadClass, MailboxStatusWord, RejectedEnvelopeRoute,
};

#[test]
fn mailbox_status_word_initial_and_flags() {
  let open = MailboxStatusWord::new();
  assert_eq!(open.raw(), 0);
  assert!(!open.is_closed());
  assert!(!open.is_scheduled());
  assert!(!open.is_suspended());
  assert_eq!(open.suspend_count(), 0);
  assert!(open.should_process_message());
  assert!(open.set_as_scheduled_won());
  assert!(open.become_closed_won());

  let scheduled = open.with_scheduled();
  assert!(scheduled.is_scheduled());
  assert!(!scheduled.set_as_scheduled_won());
  assert!(scheduled.should_process_message());
  assert_eq!(scheduled.without_scheduled(), open);

  let closed = open.with_closed();
  assert!(closed.is_closed());
  assert!(!closed.become_closed_won());
  assert!(!closed.set_as_scheduled_won());
  assert!(!closed.should_process_message());
  assert!(!closed.can_be_scheduled(true, true));
}

#[test]
fn mailbox_status_word_suspend_resume_and_saturation() {
  let open = MailboxStatusWord::new();
  let (s1, newly) = open.suspend_step().expect("open suspend succeeds");
  assert!(newly);
  assert!(s1.is_suspended());
  assert_eq!(s1.suspend_count(), 1);
  assert!(!s1.should_process_message());
  assert!(!s1.can_be_scheduled(true, false));
  assert!(s1.can_be_scheduled(false, true));

  let (s2, newly2) = s1.suspend_step().expect("second suspend succeeds");
  assert!(!newly2);
  assert_eq!(s2.suspend_count(), 2);

  let (r1, unsuspended1) = s2.resume_step().expect("resume succeeds");
  assert!(!unsuspended1);
  assert_eq!(r1.suspend_count(), 1);

  let (r0, unsuspended0) = r1.resume_step().expect("resume to zero succeeds");
  assert!(unsuspended0);
  assert_eq!(r0.suspend_count(), 0);

  let (r0_again, unsuspended_again) = r0.resume_step().expect("resume at zero saturates");
  assert!(unsuspended_again);
  assert_eq!(r0_again, r0);

  let closed = s1.with_closed();
  assert_eq!(closed.suspend_step(), None);
  assert_eq!(closed.resume_step(), None);

  let saturated = MailboxStatusWord::from_raw(!MailboxStatusWord::CLOSED);
  assert_eq!(saturated.suspend_step(), None);
}

#[test]
fn closed_system_message_routing_matches_spec() {
  assert_eq!(
    ClosedSystemMessageRoute::decide(ClosedSystemMessageKind::Watch, false),
    ClosedSystemMessageRoute::ReplyDeathWatchNotification { existence_confirmed: false, address_terminated: false }
  );
  assert_eq!(ClosedSystemMessageRoute::decide(ClosedSystemMessageKind::Watch, true), ClosedSystemMessageRoute::Ignore);
  assert_eq!(
    ClosedSystemMessageRoute::decide(ClosedSystemMessageKind::Unwatch, false),
    ClosedSystemMessageRoute::Ignore
  );
  assert_eq!(
    ClosedSystemMessageRoute::decide(ClosedSystemMessageKind::Terminate, false),
    ClosedSystemMessageRoute::PublishSuppressedDeadLetter
  );
  assert_eq!(
    ClosedSystemMessageRoute::decide(ClosedSystemMessageKind::DeathWatchNotification, false),
    ClosedSystemMessageRoute::PublishSuppressedDeadLetter
  );
  for plain in [
    ClosedSystemMessageKind::Create,
    ClosedSystemMessageKind::Suspend,
    ClosedSystemMessageKind::Resume,
    ClosedSystemMessageKind::Recreate,
    ClosedSystemMessageKind::Failed,
    ClosedSystemMessageKind::Supervise,
  ] {
    assert_eq!(ClosedSystemMessageRoute::decide(plain, false), ClosedSystemMessageRoute::PublishPlainDeadLetter);
    assert!(!ClosedSystemMessageRoute::is_suppressed_system_dead_letter(plain));
  }
  assert!(ClosedSystemMessageRoute::is_suppressed_system_dead_letter(ClosedSystemMessageKind::Terminate));
  assert!(ClosedSystemMessageRoute::is_suppressed_system_dead_letter(ClosedSystemMessageKind::DeathWatchNotification));
}

#[test]
fn rejected_envelope_routing_matches_spec() {
  assert_eq!(RejectedEnvelopeRoute::decide(EnvelopePayloadClass::DeadLetter), RejectedEnvelopeRoute::Drop);
  assert_eq!(
    RejectedEnvelopeRoute::decide(EnvelopePayloadClass::SuppressedDeadLetter),
    RejectedEnvelopeRoute::WrapInPlainDeadLetter
  );
  assert_eq!(RejectedEnvelopeRoute::decide(EnvelopePayloadClass::Identify), RejectedEnvelopeRoute::ReplyEmptyIdentity);
  assert_eq!(
    RejectedEnvelopeRoute::decide(EnvelopePayloadClass::Suppressed),
    RejectedEnvelopeRoute::PublishSuppressedDeadLetter
  );
  assert_eq!(RejectedEnvelopeRoute::decide(EnvelopePayloadClass::Plain), RejectedEnvelopeRoute::PublishPlainDeadLetter);

  let open = MailboxStatusWord::new();
  let closed = open.with_closed();
  assert_eq!(RejectedEnvelopeRoute::decide_enqueue(open, false, EnvelopePayloadClass::Plain), None);
  assert_eq!(
    RejectedEnvelopeRoute::decide_enqueue(open, true, EnvelopePayloadClass::Plain),
    Some(RejectedEnvelopeRoute::PublishPlainDeadLetter)
  );
  assert_eq!(
    RejectedEnvelopeRoute::decide_enqueue(open, true, EnvelopePayloadClass::Suppressed),
    Some(RejectedEnvelopeRoute::PublishSuppressedDeadLetter)
  );
  assert_eq!(
    RejectedEnvelopeRoute::decide_enqueue(closed, false, EnvelopePayloadClass::Plain),
    Some(RejectedEnvelopeRoute::PublishPlainDeadLetter)
  );
  assert_eq!(
    RejectedEnvelopeRoute::decide_enqueue(closed, false, EnvelopePayloadClass::Suppressed),
    Some(RejectedEnvelopeRoute::PublishSuppressedDeadLetter)
  );
}

// A closed mailbox drops a `DeadLetter` (`dispatch/Mailboxes.scala:69-72`), full or not. A full one that is
// open does not look at what it refuses (`dispatch/Mailbox.scala:436-450`).
#[test]
fn only_a_closed_mailbox_drops_a_dead_letter() {
  let open = MailboxStatusWord::new();
  let closed = open.with_closed();
  let decide = |status, full| RejectedEnvelopeRoute::decide_enqueue(status, full, EnvelopePayloadClass::DeadLetter);
  assert_eq!(decide(open, false), None);
  assert_eq!(decide(open, true), Some(RejectedEnvelopeRoute::PublishPlainDeadLetter));
  assert_eq!(decide(closed, false), Some(RejectedEnvelopeRoute::Drop));
  assert_eq!(decide(closed, true), Some(RejectedEnvelopeRoute::Drop));

  for other in [
    EnvelopePayloadClass::SuppressedDeadLetter,
    EnvelopePayloadClass::Identify,
    EnvelopePayloadClass::Suppressed,
    EnvelopePayloadClass::Plain,
  ] {
    assert_eq!(RejectedEnvelopeRoute::decide_full(other), RejectedEnvelopeRoute::decide(other));
  }
}
