// SPDX-License-Identifier: Apache-2.0

//! What the codec stages do with a serializer that fails or panics (`Codecs.scala:175-210, 693-710`, #4240).
//!
//! The values of a serializer may panic again when they are formatted or dropped. A panic that meets the unwind of
//! another one ends the process, so each such case runs in a child process of this binary.

extern crate fraktor_remote_testkit;

mod support {
  pub(super) mod codec_failures {
    mod codec_host;
    mod scripted_serializer;
    pub(crate) use codec_host::{CodecHost, Logged, Sent};
    pub(crate) use scripted_serializer::{FailingCall, Script, Way};
  }
  mod scripted_failure;
  mod serializing_system;
  #[expect(dead_code, reason = "other tests share this module and use the rest of it")]
  mod stage_pipe;
  pub(super) use scripted_failure::{FailureKind, ScriptedFailure};
}

use std::{env, panic::panic_any, process::Command, sync::atomic::AtomicUsize};

use support::{
  codec_failures::{CodecHost, FailingCall, Logged, Script, Sent, Way},
  FailureKind, ScriptedFailure,
};

const IN_CHILD: &str = "FRAKTOR_ARTERY_CODEC_FAILURE_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  let status = output.status;
  assert!(status.success(), "{name} ended with {status}:\n{stdout}\n{stderr}");
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

const SENDING: [FailingCall; 3] = [FailingCall::Identifier, FailingCall::Manifest, FailingCall::Serialize];
const WAYS: [Way; 2] = [Way::Returns, Way::Panics];

fn failing(call: FailingCall, way: Way, is_hostile: bool) -> Script {
  Script {
    call,
    way,
    text_panics: is_hostile,
    gives_text_once: false,
    drop_panics: is_hostile,
    kind: FailureKind::NotSerializable,
  }
}

/// A failed call costs its own message, and the messages around it pass.
fn assert_costs_one_message(script: Script) {
  let mut host = CodecHost::new();
  assert_eq!(host.send("before"), Sent::Arrived("before".to_owned()), "{script:?}");
  host.serializer.fail_next(script);
  assert_eq!(host.send("lost"), Sent::Lost, "{script:?}");
  let logged = host.take_logged();
  assert_eq!(logged.len(), 1, "{script:?}: {logged:?}");
  let inbound = script.call == FailingCall::Deserialize;
  let start = if inbound { "Failed to deserialize message from [" } else { "Failed to serialize message [" };
  assert!(logged[0].text.starts_with(start), "{script:?}: {logged:?}");
  assert_eq!(logged[0].kind, Some(script.kind), "{script:?} loses the type of its cause");
  host.assert_returned();
  for later in ["after", "and after that"] {
    assert_eq!(host.send(later), Sent::Arrived(later.to_owned()), "{script:?}");
  }
  assert_eq!(host.take_logged(), [], "{script:?}");
}

/// `Codecs.scala:693-710`. The error panics in `Debug`, in `Display` and in `Drop`.
#[test]
fn a_hostile_error_of_the_deserializer_costs_one_message() {
  in_a_child_process("a_hostile_error_of_the_deserializer_costs_one_message", || {
    WAYS.into_iter().for_each(|way| assert_costs_one_message(failing(FailingCall::Deserialize, way, true)));
  });
}

/// `Codecs.scala:175-210`, for each of the three calls that the encoder makes.
#[test]
fn a_hostile_error_of_the_serializer_lookup_costs_one_message() {
  in_a_child_process("a_hostile_error_of_the_serializer_lookup_costs_one_message", || {
    WAYS.into_iter().for_each(|way| assert_costs_one_message(failing(FailingCall::Identifier, way, true)));
  });
}

#[test]
fn a_hostile_error_of_the_manifest_costs_one_message() {
  in_a_child_process("a_hostile_error_of_the_manifest_costs_one_message", || {
    WAYS.into_iter().for_each(|way| assert_costs_one_message(failing(FailingCall::Manifest, way, true)));
  });
}

#[test]
fn a_hostile_error_of_the_payload_costs_one_message() {
  in_a_child_process("a_hostile_error_of_the_payload_costs_one_message", || {
    WAYS.into_iter().for_each(|way| assert_costs_one_message(failing(FailingCall::Serialize, way, true)));
  });
}

/// A system message fails the stage, and the hostile error goes without ending the process.
#[test]
fn a_hostile_error_of_a_system_message_fails_the_stage_only() {
  in_a_child_process("a_hostile_error_of_a_system_message_fails_the_stage_only", || {
    SENDING.into_iter().flat_map(|call| WAYS.map(|way| failing(call, way, true))).for_each(assert_fails_the_stage);
  });
}

/// The log and the failed stage hold an error that gives its text, and the last of them drops it.
#[test]
fn an_error_that_panics_only_in_its_drop_keeps_its_type() {
  in_a_child_process("an_error_that_panics_only_in_its_drop_keeps_its_type", || {
    for way in WAYS {
      let script = |call| Script { drop_panics: true, ..failing(call, way, false) };
      SENDING.into_iter().chain([FailingCall::Deserialize]).for_each(|call| assert_costs_one_message(script(call)));
      SENDING.into_iter().for_each(|call| assert_fails_the_stage(script(call)));
    }
  });
}

/// `Codecs.scala:179-184, 207-209, 699-704` hand the exception itself to the log. Its text is read once, so an error that
/// gives it only once keeps its text and its type in the log and in the failed stage.
#[test]
fn an_error_is_asked_for_its_text_once() {
  in_a_child_process("an_error_is_asked_for_its_text_once", || {
    for way in WAYS {
      let script = |call| Script { gives_text_once: true, drop_panics: true, ..failing(call, way, false) };
      for call in SENDING.into_iter().chain([FailingCall::Deserialize]) {
        let mut host = CodecHost::new();
        host.serializer.fail_next(script(call));
        assert_eq!(host.send("lost"), Sent::Lost, "{call:?} {way:?}");
        assert_text_was_read_once(&host.take_logged(), script(call));
        assert_eq!(host.send("after"), Sent::Arrived("after".to_owned()), "{call:?} {way:?}");
      }
      for call in SENDING {
        let mut host = CodecHost::new();
        host.serializer.fail_next(script(call));
        assert_eq!(host.send_system("lost"), Sent::StageFailed(Some(FailureKind::NotSerializable)), "{call:?} {way:?}");
        assert_text_was_read_once(&host.take_logged(), script(call));
      }
    }
  });
}

fn assert_text_was_read_once(logged: &[Logged], script: Script) {
  let [Logged { cause, kind, texts, .. }] = logged else { panic!("{script:?}: {logged:?}") };
  let expected = ("the serializer failed", Some(script.kind), Some(1));
  assert_eq!((cause.as_str(), *kind, *texts), expected, "{script:?}");
}

/// The system goes while a serializer fails: nobody hears of the error, which still goes in peace.
#[test]
fn a_hostile_error_goes_without_an_event_stream() {
  in_a_child_process("a_hostile_error_goes_without_an_event_stream", || {
    for call in [FailingCall::Identifier, FailingCall::Serialize, FailingCall::Deserialize] {
      let mut host = CodecHost::new();
      host.end_system();
      host.serializer.fail_next(failing(call, Way::Returns, true));
      assert_eq!(host.send("lost"), Sent::Lost, "{call:?}");
      host.assert_returned();
    }
  });
}

/// `Codecs.scala:693-710`: what the serializer throws is logged, and the next frame is pulled.
#[test]
fn a_panic_of_the_deserializer_costs_one_message() {
  assert_costs_one_message(failing(FailingCall::Deserialize, Way::Panics, false));
}

/// `Codecs.scala:205-209`.
#[test]
fn a_panic_of_the_serializer_costs_one_message() {
  SENDING.into_iter().for_each(|call| assert_costs_one_message(failing(call, Way::Panics, false)));
}

#[test]
fn a_returned_error_keeps_its_type_in_the_log() {
  for call in SENDING.into_iter().chain([FailingCall::Deserialize]) {
    for kind in [FailureKind::NotSerializable, FailureKind::IllegalState] {
      assert_costs_one_message(Script { kind, ..failing(call, Way::Returns, false) });
    }
  }
}

fn assert_fails_the_stage(script: Script) {
  let mut host = CodecHost::new();
  assert_eq!(host.send_system("before"), Sent::Framed, "{script:?}");
  host.serializer.fail_next(script);
  // The stage fails with what the serializer threw, whether that gives its text or not.
  assert_eq!(host.send_system("lost"), Sent::StageFailed(Some(script.kind)), "{script:?}");
  let logged = host.take_logged();
  let [Logged { text, kind, .. }] = &logged[..] else { panic!("{script:?}: {logged:?}") };
  assert!(text.starts_with("Failed to serialize system message ["), "{text}");
  assert_eq!(*kind, Some(script.kind), "{script:?} loses the type of its cause");
  host.assert_returned();
}

/// `Codecs.scala:179-184` logs the failure and throws it again.
#[test]
fn a_system_message_that_has_no_frame_fails_the_stage() {
  for call in SENDING {
    for way in WAYS {
      for kind in [FailureKind::NotSerializable, FailureKind::IllegalState] {
        assert_fails_the_stage(Script { kind, ..failing(call, way, false) });
      }
    }
  }
}

/// In Pekko the full buffer throws while the serializer still writes, so what the serializer does behind that is
/// never seen (`Codecs.scala:185-204`).
#[test]
fn a_panic_behind_a_full_frame_is_an_oversized_message() {
  let mut host = CodecHost::new();
  host.serializer.fail_next(failing(FailingCall::SerializeTooMuch, Way::Panics, false));
  assert_eq!(host.send("lost"), Sent::Lost);
  let logged = host.take_logged();
  assert_eq!(logged.len(), 1, "{logged:?}");
  assert!(logged[0].text.starts_with("Failed to serialize oversized message ["), "{logged:?}");
  assert_eq!(logged[0].kind, None, "{logged:?}");
  assert_eq!(host.send("after"), Sent::Arrived("after".to_owned()));
}

/// Sends a message that fails as `script` says, and returns the one error in the log.
fn logged_of_a_lost_message(host: &mut CodecHost, script: Script) -> Logged {
  host.serializer.fail_next(script);
  assert_eq!(host.send("lost"), Sent::Lost, "{script:?}");
  let mut logged = host.take_logged();
  assert_eq!(logged.len(), 1, "{script:?}: {logged:?}");
  host.assert_returned();
  assert_eq!(host.send("after"), Sent::Arrived("after".to_owned()), "{script:?}");
  logged.remove(0)
}

/// `Codecs.scala:185-206` takes the `BufferOverflowException` of any of the three calls for an oversized message, and
/// `Codecs.scala:179-184` looks at the system message first.
#[test]
fn an_overflow_of_the_serializer_is_an_oversized_message() {
  in_a_child_process("an_overflow_of_the_serializer_is_an_oversized_message", || {
    for script in SENDING.into_iter().flat_map(|call| WAYS.map(|way| failing(call, way, true))) {
      let mut host = CodecHost::new();
      host.serializer.judge_with(|_| true);
      let logged = logged_of_a_lost_message(&mut host, script);
      assert!(logged.text.starts_with("Failed to serialize oversized message ["), "{script:?}: {logged:?}");
      assert_eq!(logged.kind, None, "{script:?}: {logged:?}");
      host.serializer.fail_next(script);
      assert_eq!(host.send_system("lost"), Sent::StageFailed(Some(script.kind)), "{script:?}");
    }
  });
}

/// The serializer also says which of its errors are overflows. When that panics, the error stays an ordinary one.
#[test]
fn a_panic_of_the_overflow_check_costs_one_message() {
  in_a_child_process("a_panic_of_the_overflow_check_costs_one_message", || {
    for script in SENDING.into_iter().flat_map(|call| WAYS.map(|way| failing(call, way, true))) {
      let mut host = CodecHost::new();
      host.serializer.judge_with(|failure| {
        let (kind, text) = (failure.kind, "the check failed");
        let texts = AtomicUsize::new(0);
        panic_any(ScriptedFailure { kind, text, text_panics: true, gives_text_once: false, texts, drop_panics: true })
      });
      let logged = logged_of_a_lost_message(&mut host, script);
      assert!(logged.text.starts_with("Failed to serialize message ["), "{script:?}: {logged:?}");
      assert_eq!(logged.kind, Some(script.kind), "{script:?}: {logged:?}");
    }
  });
}

/// Negative control: two failures with one text differ in their kind, so a check of the text alone would pass both.
#[test]
fn two_causes_with_one_text_are_told_apart() {
  for call in [FailingCall::Serialize, FailingCall::Deserialize] {
    let logged = [FailureKind::NotSerializable, FailureKind::IllegalState].map(|kind| {
      let mut host = CodecHost::new();
      host.serializer.fail_next(Script { kind, ..failing(call, Way::Returns, false) });
      assert_eq!(host.send("lost"), Sent::Lost);
      host.take_logged().pop().expect("an error")
    });
    assert_eq!(logged[0].cause, logged[1].cause, "the two texts of {call:?}");
    assert_eq!(
      logged.each_ref().map(|entry| entry.kind),
      [Some(FailureKind::NotSerializable), Some(FailureKind::IllegalState)]
    );
  }
}
