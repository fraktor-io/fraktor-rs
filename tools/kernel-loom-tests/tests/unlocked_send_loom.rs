// SPDX-License-Identifier: Apache-2.0

//! loom over every order of a send that takes no lock against the consumer
//! of the queue, its close, and the end of a run (#95), of a system message
//! that takes none against the same (#2439), and over the orders that the
//! kernel's source would allow without one of its memory orders. Run with
//! `RUSTFLAGS="--cfg loom" cargo test --release --manifest-path tools/kernel-loom-tests/Cargo.toml -- --nocapture`.

#![cfg(loom)]

use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use fraktor_actor_port::{ExecutionHost, PanicPayload, WakeSignal, define_execution_host};
use kernel_loom_tests::atomics::{LeftOut, Watching};
use kernel_loom_tests::explore::explore_within;
use kernel_loom_tests::{default_queue, system_list, team_wake_up, wake_up};

/// The host of the models. Nothing in them waits on a signal or reads the
/// clock, and the host names no context.
struct LoomHost;

impl ExecutionHost for LoomHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    None
  }

  fn random_u64(&self) -> u64 {
    0x5eed
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(Duration::ZERO)
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    None
  }
}

define_execution_host!(LoomHost);

/// Runs `model` under loom with the atomics of `files` in its sight and
/// without the orders that `left_out` names, prints how many interleavings it
/// tried and how long that took, and returns the message of the failure it
/// found, if any.
fn explore(name: &str, files: &'static [&'static str], left_out: LeftOut, model: fn()) -> Option<String> {
  let started = Instant::now();
  let iterations = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&iterations);
  let watching = Watching::new(files, left_out);
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
    loom::model(move || {
      counted.fetch_add(1, Ordering::Relaxed);
      model();
    });
  }));
  drop(watching);
  println!(
    "{name} without {left_out:?}: {} interleavings, {:?}",
    iterations.load(Ordering::Relaxed),
    started.elapsed()
  );
  outcome.err().map(|payload| {
    payload
      .downcast_ref::<String>()
      .cloned()
      .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_owned()))
      .unwrap_or_default()
  })
}

#[test]
fn every_envelope_of_two_senders_ends_once() {
  let failure = explore(
    "two_senders_meet_a_consumer_and_a_close",
    default_queue::WATCHED,
    LeftOut::Nothing,
    default_queue::two_senders_meet_a_consumer_and_a_close,
  );

  assert_eq!(failure, None);
}

#[test]
fn the_envelopes_of_one_sender_keep_their_order() {
  let failure = explore(
    "one_sender_meets_a_consumer_and_a_close",
    default_queue::WATCHED,
    LeftOut::Nothing,
    default_queue::one_sender_meets_a_consumer_and_a_close,
  );

  assert_eq!(failure, None);
}

#[test]
fn a_queue_that_is_counted_does_not_look_empty_to_a_sender() {
  let failure = explore(
    "a_sender_looks_while_another_thread_counts",
    default_queue::WATCHED,
    LeftOut::Nothing,
    default_queue::a_sender_looks_while_another_thread_counts,
  );

  assert_eq!(failure, None);
}

#[test]
fn loom_finds_the_envelope_read_before_it_is_written_without_acquire_or_release() {
  for left_out in [LeftOut::Release, LeftOut::Acquire] {
    let failure = explore(
      "two_senders_meet_a_consumer_and_a_close",
      default_queue::WATCHED,
      left_out,
      default_queue::two_senders_meet_a_consumer_and_a_close,
    );

    let message = failure.expect("loom finds a take that is not ordered after the push");
    assert!(message.contains("Causality violation"), "without {left_out:?}: {message}");
  }
}

/// A send inside the failure catcher, and the push that needs none.
const SENDS: [(&str, fn()); 2] = [
  ("a_message_comes_while_a_run_ends", wake_up::a_message_comes_while_a_run_ends),
  ("a_plain_push_comes_while_a_run_ends", wake_up::a_plain_push_comes_while_a_run_ends),
];

#[test]
fn no_message_is_stranded_when_it_comes_while_a_run_ends() {
  for (name, model) in SENDS {
    assert_eq!(explore(name, wake_up::WATCHED, LeftOut::Nothing, model), None);
  }
}

#[test]
fn loom_finds_the_message_stranded_without_the_fence() {
  for (name, model) in SENDS {
    let message = explore(name, wake_up::WATCHED, LeftOut::Fences, model)
      .expect("loom finds the order in which neither side sees the other");
    assert!(message.contains("nobody runs the mailbox, and its queue still holds [2]"), "{name}: {message}");
  }
}

/// This model has hundreds of thousands of orders. loom tries those that take
/// the processor from a thread that could go on at most this often.
const SWITCHES: Option<usize> = Some(4);

#[test]
fn whoever_loses_the_bit_to_a_run_finds_it_in_the_count() {
  let failure = explore_within(
    SWITCHES,
    "a_context_leaves_the_message_to_a_run",
    wake_up::WATCHED,
    LeftOut::Nothing,
    wake_up::a_context_leaves_the_message_to_a_run,
  );

  assert_eq!(failure, None);
}

#[test]
fn loom_finds_the_run_that_counts_only_after_it_has_the_bit() {
  let failure = explore_within(
    SWITCHES,
    "a_context_leaves_the_message_to_a_run_that_counts_late",
    wake_up::WATCHED,
    LeftOut::Nothing,
    wake_up::a_context_leaves_the_message_to_a_run_that_counts_late,
  );

  let message = failure.expect("loom finds the look between the bit and the count");
  assert!(message.contains("nothing is live, and the message still waits for its run"), "{message}");
}

#[test]
fn a_message_that_meets_the_close_of_its_mailbox_ends_once() {
  let failure = explore(
    "a_message_comes_while_the_mailbox_closes",
    wake_up::WATCHED,
    LeftOut::Nothing,
    wake_up::a_message_comes_while_the_mailbox_closes,
  );

  assert_eq!(failure, None);
}

const TEAM_MODELS: [(&str, fn()); 2] = [
  (
    "a_message_for_a_busy_member_meets_the_end_of_a_run",
    team_wake_up::a_message_for_a_busy_member_meets_the_end_of_a_run,
  ),
  ("a_kept_message_meets_the_end_of_a_run", team_wake_up::a_kept_message_meets_the_end_of_a_run),
];

#[test]
fn no_idle_member_of_a_team_stands_beside_a_message() {
  for (name, model) in TEAM_MODELS {
    assert_eq!(explore(name, team_wake_up::WATCHED, LeftOut::Nothing, model), None);
  }
}

#[test]
fn loom_finds_the_idle_member_beside_a_message_without_the_fence() {
  for (name, model) in TEAM_MODELS {
    let message = explore(name, team_wake_up::WATCHED, LeftOut::Fences, model)
      .expect("loom finds the order in which neither side sees the other");
    assert!(message.contains("an idle member stands beside 1 message(s) on the shared queue"), "{name}: {message}");
  }
}

/// The start of an actor that has kept a message takes more steps than the models above.
const START_SWITCHES: Option<usize> = Some(3);

#[test]
fn no_message_of_a_team_is_stranded_while_a_member_starts() {
  let failure = explore_within(
    START_SWITCHES,
    "a_message_for_the_team_meets_the_start_of_a_member",
    system_list::MAILBOX,
    LeftOut::Nothing,
    team_wake_up::a_message_for_the_team_meets_the_start_of_a_member,
  );

  assert_eq!(failure, None);
}

/// The control of the model above: without the fences somebody can miss a message.
#[test]
fn loom_finds_the_message_of_a_team_stranded_by_a_start_without_the_fences() {
  let failure = explore_within(
    START_SWITCHES,
    "a_message_for_the_team_meets_the_start_of_a_member",
    system_list::MAILBOX,
    LeftOut::Fences,
    team_wake_up::a_message_for_the_team_meets_the_start_of_a_member,
  );

  let message = failure.expect("loom finds the order in which neither side sees the other");
  assert!(message.contains("an idle member stands beside 1 message(s) on the shared queue"), "{message}");
}

#[test]
fn a_member_that_starts_takes_no_kept_message_ahead_of_a_system_message() {
  let failure = explore_within(
    SWITCHES,
    "a_system_message_meets_the_start_of_a_member",
    system_list::MAILBOX,
    LeftOut::Nothing,
    team_wake_up::a_system_message_meets_the_start_of_a_member,
  );

  assert_eq!(failure, None);
}

#[test]
fn every_system_message_of_two_senders_ends_once() {
  let failure = explore(
    "two_senders_meet_a_run_and_a_close",
    system_list::LIST,
    LeftOut::Nothing,
    system_list::two_senders_meet_a_run_and_a_close,
  );

  assert_eq!(failure, None);
}

#[test]
fn a_rest_that_goes_back_is_whole_for_the_next_run() {
  let failure = explore(
    "the_next_run_takes_a_rest_on_another_thread",
    system_list::LIST,
    LeftOut::Nothing,
    system_list::the_next_run_takes_a_rest_on_another_thread,
  );

  assert_eq!(failure, None);
}

#[test]
fn loom_finds_the_system_message_read_before_it_is_written_without_acquire_or_release() {
  let models: [(&str, fn()); 2] = [
    ("two_senders_meet_a_run_and_a_close", system_list::two_senders_meet_a_run_and_a_close),
    ("the_next_run_takes_a_rest_on_another_thread", system_list::the_next_run_takes_a_rest_on_another_thread),
  ];
  for (name, model) in models {
    for left_out in [LeftOut::Release, LeftOut::Acquire] {
      let failure = explore(name, system_list::LIST, left_out, model);

      let message = failure.expect("loom finds a take that is not ordered after what it takes was written");
      assert!(message.contains("Causality violation"), "{name} without {left_out:?}: {message}");
    }
  }
}

#[test]
fn the_rest_that_goes_back_stays_ahead_of_what_comes_meanwhile() {
  let failure = explore(
    "a_rest_goes_back_while_a_sender_and_a_close_come",
    system_list::LIST,
    LeftOut::Nothing,
    system_list::a_rest_goes_back_while_a_sender_and_a_close_come,
  );

  assert_eq!(failure, None);
}

#[test]
fn no_system_message_is_stranded_when_it_comes_while_a_run_ends() {
  let failure = explore(
    "a_system_message_comes_while_a_run_ends",
    system_list::MAILBOX,
    LeftOut::Nothing,
    system_list::a_system_message_comes_while_a_run_ends,
  );

  assert_eq!(failure, None);
}

#[test]
fn no_system_message_is_stranded_when_it_comes_while_the_actor_starts() {
  let failure = explore(
    "a_system_message_comes_while_the_actor_starts",
    system_list::MAILBOX,
    LeftOut::Nothing,
    system_list::a_system_message_comes_while_the_actor_starts,
  );

  assert_eq!(failure, None);
}

#[test]
fn no_system_message_is_stranded_when_the_first_run_ends_before_the_start() {
  let failure = explore_within(
    SWITCHES,
    "a_first_run_ends_while_the_actor_starts",
    system_list::MAILBOX,
    LeftOut::Nothing,
    system_list::a_first_run_ends_while_the_actor_starts,
  );

  assert_eq!(failure, None);
}

#[test]
fn no_message_that_waits_for_the_start_overtakes_a_system_message_of_that_time() {
  let failure = explore_within(
    START_SWITCHES,
    "a_kept_message_waits_behind_the_system_message_of_the_start",
    system_list::MAILBOX,
    LeftOut::Nothing,
    system_list::a_kept_message_waits_behind_the_system_message_of_the_start,
  );

  assert_eq!(failure, None);
}

/// Without the fences the end of the first run and the end of the start can both miss what the
/// other one has written, and the message stays in the mailbox.
#[test]
fn loom_finds_the_message_that_waits_for_the_start_stranded_without_the_fences() {
  let failure = explore_within(
    START_SWITCHES,
    "a_kept_message_waits_behind_the_system_message_of_the_start",
    system_list::MAILBOX,
    LeftOut::Fences,
    system_list::a_kept_message_waits_behind_the_system_message_of_the_start,
  );

  let message = failure.expect("loom finds the order in which neither side sees the other");
  assert!(message.contains("nobody runs the mailbox, and its"), "{message}");
}

#[test]
fn loom_finds_the_system_message_stranded_without_the_fences() {
  let models: [(&str, fn(), &str); 2] = [
    ("a_system_message_comes_while_a_run_ends", system_list::a_system_message_comes_while_a_run_ends, "Suspend"),
    (
      "a_system_message_comes_while_the_actor_starts",
      system_list::a_system_message_comes_while_the_actor_starts,
      "Suspend",
    ),
  ];
  for (name, model, stranded) in models {
    let failure = explore(name, system_list::MAILBOX, LeftOut::Fences, model);

    let message = failure.expect("loom finds the order in which neither side sees the other");
    let expected = format!("nobody runs the mailbox, and its list still holds [{stranded}]");
    assert!(message.contains(&expected), "{name}: {message}");
  }
}

#[test]
fn a_system_message_that_is_turned_away_finds_its_mailbox_closed() {
  let failure = explore(
    "a_system_message_meets_the_close_of_its_mailbox",
    system_list::MAILBOX,
    LeftOut::Nothing,
    system_list::a_system_message_meets_the_close_of_its_mailbox,
  );

  assert_eq!(failure, None);
}

#[test]
fn loom_finds_the_mailbox_that_turns_away_and_looks_open_without_acquire_or_release() {
  for left_out in [LeftOut::Release, LeftOut::Acquire] {
    let failure = explore(
      "a_system_message_meets_the_close_of_its_mailbox",
      system_list::MAILBOX,
      left_out,
      system_list::a_system_message_meets_the_close_of_its_mailbox,
    );

    let message = failure.expect("loom finds the refusal that is not ordered after the close");
    assert!(message.contains("a mailbox that looks open turns a message away"), "without {left_out:?}: {message}");
  }
}
