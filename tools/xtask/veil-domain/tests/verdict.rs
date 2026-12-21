// SPDX-License-Identifier: Apache-2.0
use veil_domain::{
  hourly, main_ref, name, name_continue, name_start, spec_path, trigger, verdict, Entry, Run, Trigger, Verdict,
};

fn entry(bits: u8) -> Entry {
  Entry {
    names:      bits & 32 == 0,
    proof:      bits & 1 == 1,
    invariants: bits & 2 == 2,
    in_dir:     bits & 4 == 4,
    tracked:    bits & 8 == 8,
    reserved:   bits & 16 == 16,
  }
}

#[test]
fn checks_only_complete_entries() {
  for bits in 0..64 {
    let e = entry(bits);
    let complete = e.names && e.proof == e.invariants && (!e.proof || (e.in_dir && e.tracked && !e.reserved));
    let v = verdict(e);
    assert_eq!(v.checked(), complete, "{e:?}");
    assert_eq!(v == Verdict::Prove, complete && e.proof, "{e:?}");
  }
}

#[test]
fn names_the_first_missing_fact() {
  let cases = [
    (0b000000, Verdict::ModelCheck),
    (0b101111, Verdict::InvalidName),
    (0b100000, Verdict::InvalidName),
    (0b000010, Verdict::InvariantsWithoutProof),
    (0b001101, Verdict::ProofWithoutInvariants),
    (0b001011, Verdict::OutsideDir),
    (0b010111, Verdict::MissingProof),
    (0b011111, Verdict::ReservedInvariant),
    (0b001111, Verdict::Prove),
  ];
  for (bits, expected) in cases {
    assert_eq!(verdict(entry(bits)), expected, "{bits:06b}");
  }
}

#[test]
fn codes_are_distinct() {
  let codes: Vec<_> = (0..64).map(|bits| verdict(entry(bits)).code()).collect();
  for expected in [
    "model-check",
    "prove",
    "invalid-name",
    "invariants-without-proof",
    "proof-without-invariants",
    "proof-outside-dir",
    "missing-proof",
    "reserved-invariant",
  ] {
    assert!(codes.contains(&expected), "{expected}");
  }
}

/// The grammar of a byte, over every byte: letters and `_` begin a name, and digits only follow.
#[test]
fn name_bytes_are_letters_digits_and_underscore() {
  for byte in 0..=u8::MAX {
    let letter = byte.is_ascii_alphabetic() || byte == b'_';
    assert_eq!(name_start(byte), letter, "{byte}");
    assert_eq!(name_continue(byte), letter || byte.is_ascii_digit(), "{byte}");
  }
}

#[test]
fn names_never_read_as_options() {
  for text in ["subscriptionInvariant", "invariant", "_x", "a1_B2", "x"] {
    assert!(name(text.as_bytes()), "{text}");
  }
  for text in ["", "--trust-smt", "-x", "1x", "a-b", "a b", "a,b", "a=b", "RM::down", "é"] {
    assert!(!name(text.as_bytes()), "{text}");
  }
}

#[test]
fn spec_paths_never_read_as_options() {
  for text in ["crates/a/specs/s.qnt", "s.qnt", "specs/a-b.qnt"] {
    assert!(spec_path(text.as_bytes()), "{text}");
  }
  for text in ["", "--trust-smt.qnt", " --trust-smt.qnt", "\ts.qnt", "-s.qnt", "specs/s.qn", "specs/s.qnt.json"] {
    assert!(!spec_path(text.as_bytes()), "{text}");
  }
}

#[test]
fn hourly_only_on_a_schedule_or_dispatch_of_main() {
  for main in [false, true] {
    for t in [Trigger::Schedule, Trigger::Dispatch, Trigger::Other] {
      assert_eq!(hourly(Run { main, trigger: t }), main && t != Trigger::Other, "{main} {t:?}");
    }
  }
}

#[test]
fn main_and_events_compare_exactly() {
  assert!(main_ref(b"refs/heads/main"));
  for git_ref in ["refs/heads/Main", "refs/heads/MAIN", "refs/tags/main", "refs/heads/main-next", "main", ""] {
    assert!(!main_ref(git_ref.as_bytes()), "{git_ref}");
  }
  assert_eq!(trigger(b"schedule"), Trigger::Schedule);
  assert_eq!(trigger(b"workflow_dispatch"), Trigger::Dispatch);
  for event in ["Schedule", "workflow_Dispatch", "push", "pull_request", "merge_group", ""] {
    assert_eq!(trigger(event.as_bytes()), Trigger::Other, "{event}");
  }
}
