// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `fraktor-config-domain::include`.
//!
//! The expected answers are those of `WireConfig.parseString` (`WireConfig.scala:81`) of Apache Pekko v2.0.0
//! with `config` 1.4.9, observed from outside on JDK 21, 25, and 26.

use fraktor_config_domain::include::{UrlRule, UrlVerdict};

fn address(text: &[u8]) -> Option<&[u8]> {
  match UrlRule::judge(text) {
    | UrlVerdict::AcceptedIfIpv6 { start, end } => Some(&text[start..end]),
    | UrlVerdict::Accepted | UrlVerdict::Refused => None,
  }
}

fn assert_accepted(texts: &[&str]) {
  for text in texts {
    assert_eq!(UrlRule::judge(text.as_bytes()), UrlVerdict::Accepted, "{text:?}");
  }
}

fn assert_refused(texts: &[&str]) {
  for text in texts {
    assert_eq!(UrlRule::judge(text.as_bytes()), UrlVerdict::Refused, "{text:?}");
  }
}

#[test]
fn a_url_needs_a_known_protocol_and_a_well_formed_port() {
  assert_accepted(&[
    "http://h/x",
    " HTTPS://h ",
    "url:ftp://h:80",
    "file:x",
    "http://",
    "http://h:-1/",
    "http://u:p@h/",
  ]);
  assert_refused(&["", " ", ":", "h", "junk:x", "mailto:", "http://h:-2/", "http://h:2147483648", "url:url:http://h"]);
}

#[test]
fn a_fragment_does_not_count() {
  assert_accepted(&["http:#//h:bad", "http://h#@:x", "jar:file:/x!/y#z!/w", "mailto:x#"]);
  assert_refused(&["mailto:#x", "jar:file:/x#y!/z", "jar:file:/x#!/y", "jar:http://h:80#!/", "http://h:bad#x"]);
}

#[test]
fn an_archive_url_names_one_archive_before_its_last_entry_mark() {
  assert_accepted(&[
    "jar:file:/x!/",
    "JAR:file:/x!/y!/z ",
    "jar: url:http://h:80/ !/x#y",
    "jar:mailto:x!/",
    "jar:\u{1}file:!/",
  ]);
  assert_refused(&["jar:file:/x", "jar:!/", "jar:junk:x!/y", "jar:http://h:bad!/", "jar:mailto: !/", "jar:/file:x!/"]);
  assert_refused(&["jar:jar:file:/x!/y!/z", "jar:url:jar:file:/x!/y!/z", "jar: jar:#!/!/"]);
}

/// Behind a prefix or a blank the archive counts for nothing, only a fragment that comes at once does.
#[test]
fn an_archive_url_that_does_not_start_the_text_is_taken_only_with_nothing_but_a_fragment() {
  assert_accepted(&[" jar:#", "url:jar:#x", "\turl:JAR:#junk!/", " jar:#//h:bad"]);
  assert_refused(&[" jar:file:/x!/", "url:jar:file:/x!/", " jar:", " jar:x#!/", "jar:#!/"]);
}

#[test]
fn user_information_has_no_bracket_backslash_or_control_byte() {
  assert_accepted(&["http://u:p@h/", "http://a b\"<@h", "http://@", "http://h/@:x", "http://h?u[@:x"]);
  assert_refused(&[
    "http://u[@h",
    "http://u]@h",
    "http://u\\@h",
    "http://u\u{1f}@h",
    "http://u\u{7f}@h",
    "http://u@h:x",
  ]);
  assert_refused(&["http://u:[@[::1]/", "http://[::1%a@b]"]);
}

#[test]
fn an_authority_with_several_at_signs_is_not_split() {
  assert_accepted(&["http://a@b@h:bad", "http://@@[zz", "http://a]@b@h \u{2100}", "http://a@b@[::1]x/"]);
  assert_refused(&["http://a@b@h\\", "http://a\t@b@h", "http://a@b@\u{7f}", "http://a@\\b@h"]);
}

#[test]
fn a_bracketed_host_is_left_to_the_address_parser_without_its_zone() {
  for (text, expected) in [
    ("http://[::1]:80/", "::1"),
    ("http://u@[fe80::1%lo0]", "fe80::1"),
    ("http://[zz]", "zz"),
    ("jar:http://[::1]!/", "::1"),
    ("http://[]", ""),
  ] {
    assert_eq!(address(text.as_bytes()), Some(expected.as_bytes()), "{text:?}");
  }
  assert_refused(&["http://[::1", "http://[::1]x", "http://[::1]:x"]);
}
