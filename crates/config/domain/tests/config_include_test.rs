// SPDX-License-Identifier: Apache-2.0

//! Unit tests for `fraktor-config-domain::include`.

use fraktor_config_domain::include::{UrlRule, UrlVerdict};

fn address(text: &[u8]) -> Option<&[u8]> {
  match UrlRule::judge(text) {
    | UrlVerdict::AcceptedIfIpv6 { start, end } => Some(&text[start..end]),
    | UrlVerdict::Accepted | UrlVerdict::Refused => None,
  }
}

#[test]
fn a_url_needs_a_known_protocol_and_a_well_formed_port() {
  for text in ["http://h/x", " HTTPS://h ", "url:ftp://h:80", "file:x", "http://", "http://h:-1/", "http://u:p@h/"] {
    assert_eq!(UrlRule::judge(text.as_bytes()), UrlVerdict::Accepted, "{text:?}");
  }
  for text in ["", " ", ":", "h", "junk:x", "mailto:", "http://h:-2/", "http://h:2147483648", "url:url:http://h"] {
    assert_eq!(UrlRule::judge(text.as_bytes()), UrlVerdict::Refused, "{text:?}");
  }
}

#[test]
fn an_archive_url_is_judged_by_its_archive() {
  assert_eq!(UrlRule::judge(b"jar:file:/x!/y!/z"), UrlVerdict::Accepted);
  assert_eq!(UrlRule::judge(b"jar:jar:file:/x!/y!/z"), UrlVerdict::Accepted);
  for text in ["jar:file:/x", "jar:!/", "jar:jar:file:/x!/y", "jar:junk:x!/y"] {
    assert_eq!(UrlRule::judge(text.as_bytes()), UrlVerdict::Refused, "{text:?}");
  }
  let deep = ["jar:".repeat(100_000), "http://[::1]/".into(), "!/".repeat(100_000)].concat();
  assert_eq!(address(deep.as_bytes()), Some(b"::1".as_slice()));
}

#[test]
fn a_bracketed_host_is_left_to_the_address_parser_without_its_zone() {
  for (text, expected) in [("http://[::1]:80/", "::1"), ("http://u@[fe80::1%lo0]", "fe80::1"), ("http://[zz]", "zz")] {
    assert_eq!(address(text.as_bytes()), Some(expected.as_bytes()), "{text:?}");
  }
  assert_eq!(address(b"http://[]"), Some(b"".as_slice()));
  for text in ["http://[::1", "http://[::1]x", "http://[::1]:x"] {
    assert_eq!(UrlRule::judge(text.as_bytes()), UrlVerdict::Refused, "{text:?}");
  }
}
