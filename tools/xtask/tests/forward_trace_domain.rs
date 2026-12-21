// SPDX-License-Identifier: Apache-2.0
use forward_trace_domain::{
  anchor_byte, check_links, check_ref, check_status, ident_continue, ident_start, observe_status, parse_status,
  resource_byte, suite_start, upstream_ref, LinkVerdict, Presence, RefForm, RefVerdict, Status, StatusTags,
  StatusVerdict,
};

fn status_of(words: &[&str]) -> StatusVerdict {
  let tags = words.iter().fold(StatusTags::Missing, |acc, word| observe_status(acc, parse_status(word.as_bytes())));
  check_status(tags)
}

#[test]
fn scenario_status_is_exactly_one_forward_status() {
  assert_eq!(status_of(&["forward-draft"]), StatusVerdict::Accepted(Status::ForwardDraft));
  assert_eq!(status_of(&["reviewed"]), StatusVerdict::Accepted(Status::Reviewed));
  assert_eq!(status_of(&["reverse-draft"]), StatusVerdict::ReverseDraft);
  for word in ["", "Reviewed", "forward_draft", "forward-draft ", "draft", "accepted"] {
    assert_eq!(status_of(&[word]), StatusVerdict::Unknown, "{word:?}");
  }
  assert_eq!(status_of(&[]), StatusVerdict::Missing);
  assert_eq!(status_of(&["forward-draft", "reviewed"]), StatusVerdict::Several);
  assert_eq!(status_of(&["reviewed", "reviewed"]), StatusVerdict::Several);
}

#[test]
fn all_documented_reference_forms_are_accepted_when_pinned() {
  for text in [
    "HOCON.md#self-referential-substitutions@v1.4.9",
    "HOCON.md#the--field-separator@v1.4.9",
    "HOCON.md#include-semantics-missing-files-and-required-files@v1.4.9",
    "README.md#optional-system-or-env-variable-overrides@v1.4.9",
    "README.md#standard-behavior@v1.4.9",
    "ConfigSubstitutionTest.scala::substSelfReferenceAlongPath@v1.4.9",
    "ConfigTest.scala::test01Getting@v1.4.9",
    "TestUtils.scala::validJson@v1.4.9",
    "A.scala::_@v1.4.9",
    "config/src/test/resources/equiv05@v1.4.9",
    "config/src/test/resources/equiv05/original.conf@v1.4.9",
    "config/src/test/resources/test13-a.conf@v1.4.9",
  ] {
    assert_eq!(upstream_ref(text.as_bytes()), RefVerdict::WellFormed, "{text}");
  }
}

#[test]
fn malformed_references_name_the_broken_part() {
  for (text, verdict) in [
    ("ConfigTest.scala:63@v1.4.9", RefVerdict::UnknownForm),
    ("actor/src/main/scala/org/apache/pekko/actor/Actor.scala:10-20", RefVerdict::UnknownForm),
    ("hocon.md#substitutions@v1.4.9", RefVerdict::UnknownForm),
    ("readme.md#optional-system-or-env-variable-overrides@v1.4.9", RefVerdict::UnknownForm),
    ("", RefVerdict::UnknownForm),
    ("HOCON.md#substitutions", RefVerdict::Unpinned),
    ("HOCON.md#Bad", RefVerdict::Unpinned),
    ("HOCON.md#substitutions@v1.4.8", RefVerdict::Unpinned),
    ("HOCON.md#a@v1.4.90", RefVerdict::Unpinned),
    ("HOCON.md#substitutions@", RefVerdict::Unpinned),
    ("README.md#optional-system-or-env-variable-overrides@v1.4.8", RefVerdict::Unpinned),
    ("ConfigTest.scala::test01Getting@main", RefVerdict::Unpinned),
    ("config/src/test/resources/equiv05/original.conf@v1.4.8", RefVerdict::Unpinned),
    ("HOCON.md#@v1.4.9", RefVerdict::BadAnchor),
    ("HOCON.md#Substitutions@v1.4.9", RefVerdict::BadAnchor),
    ("HOCON.md#substitutions:12@v1.4.9", RefVerdict::BadAnchor),
    ("HOCON.md#substitutions@v1.4.9@v1.4.9", RefVerdict::BadAnchor),
    ("README.md#@v1.4.9", RefVerdict::BadAnchor),
    ("README.md#Optional@v1.4.9", RefVerdict::BadAnchor),
    ("config/src/test/scala/com/typesafe/config/impl/ConfigTest.scala::test01Getting@v1.4.9", RefVerdict::BadSuite),
    ("configTest.scala::test01Getting@v1.4.9", RefVerdict::BadSuite),
    (".scala::test01Getting@v1.4.9", RefVerdict::BadSuite),
    ("1Bad.scala::9bad@v1.4.9", RefVerdict::BadSuite),
    ("ConfigTest.scala::@v1.4.9", RefVerdict::BadCase),
    ("ConfigTest.scala::01Getting@v1.4.9", RefVerdict::BadCase),
    ("ConfigTest.scala::test01Getting:12@v1.4.9", RefVerdict::BadCase),
    ("ConfigTest.scala::test.scala::x@v1.4.9", RefVerdict::BadCase),
    ("config/src/test/resources/@v1.4.9", RefVerdict::BadResource),
    ("config/src/test/resources/..@v1.4.9", RefVerdict::BadResource),
    ("config/src/test/resources/../escape.conf@v1.4.9", RefVerdict::BadResource),
    ("config/src/test/resources/./a.conf@v1.4.9", RefVerdict::BadResource),
    ("config/src/test/resources/equiv05//original.conf@v1.4.9", RefVerdict::BadResource),
    ("config/src/test/resources/equiv05/@v1.4.9", RefVerdict::BadResource),
    ("config/src/test/resources/test13-a.conf:10@v1.4.9", RefVerdict::BadResource),
    ("config/src/test/resources/test13-a.conf#frag@v1.4.9", RefVerdict::BadResource),
  ] {
    assert_eq!(upstream_ref(text.as_bytes()), verdict, "{text}");
  }
}

#[test]
fn a_reference_names_the_tag_before_the_suite_and_the_suite_before_the_case() {
  use RefForm::{Hocon, Readme, Resource, Suite, Unknown};
  use RefVerdict::*;
  for (form, pinned, verdict) in [
    (Unknown, false, UnknownForm),
    (Unknown, true, UnknownForm),
    (Hocon { anchor: false }, false, Unpinned),
    (Hocon { anchor: false }, true, BadAnchor),
    (Hocon { anchor: true }, false, Unpinned),
    (Hocon { anchor: true }, true, WellFormed),
    (Readme { anchor: false }, false, Unpinned),
    (Readme { anchor: false }, true, BadAnchor),
    (Readme { anchor: true }, false, Unpinned),
    (Readme { anchor: true }, true, WellFormed),
    (Suite { suite: false, case_name: false }, false, Unpinned),
    (Suite { suite: false, case_name: false }, true, BadSuite),
    (Suite { suite: false, case_name: true }, false, Unpinned),
    (Suite { suite: false, case_name: true }, true, BadSuite),
    (Suite { suite: true, case_name: false }, false, Unpinned),
    (Suite { suite: true, case_name: false }, true, BadCase),
    (Suite { suite: true, case_name: true }, false, Unpinned),
    (Suite { suite: true, case_name: true }, true, WellFormed),
    (Resource { path: false }, false, Unpinned),
    (Resource { path: false }, true, BadResource),
    (Resource { path: true }, false, Unpinned),
    (Resource { path: true }, true, WellFormed),
  ] {
    assert_eq!(check_ref(form, pinned), verdict, "{form:?} pinned={pinned}");
  }
}

#[test]
fn a_scenario_is_linked_only_when_both_files_name_it_with_quint_coverage() {
  for (presence, quint, verdict) in [
    (Presence::Feature, false, LinkVerdict::Unlinked),
    (Presence::Feature, true, LinkVerdict::Unlinked),
    (Presence::Links, false, LinkVerdict::Orphan),
    (Presence::Links, true, LinkVerdict::Orphan),
    (Presence::Both, false, LinkVerdict::NoQuint),
    (Presence::Both, true, LinkVerdict::Linked),
  ] {
    assert_eq!(check_links(presence, quint), verdict, "{presence:?} quint={quint}");
  }
}

#[test]
fn byte_classes_match_their_documented_sets() {
  for byte in 0..=u8::MAX {
    let c = byte as char;
    assert_eq!(anchor_byte(byte), c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_', "{byte}");
    assert_eq!(suite_start(byte), c.is_ascii_uppercase(), "{byte}");
    assert_eq!(ident_start(byte), c.is_ascii_alphabetic() || c == '_', "{byte}");
    assert_eq!(ident_continue(byte), c.is_ascii_alphanumeric() || c == '_', "{byte}");
    assert_eq!(resource_byte(byte), c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'), "{byte}");
  }
}
