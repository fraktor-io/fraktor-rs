// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2020-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The sanitizing of a test kit's system name.

#[cfg(test)]
#[path = "system_name_scrubbing_test.rs"]
mod tests;

const MULTI_JVM_NODE: &str = "MultiJvmNode";

/// Sanitizes `name` into a valid actor system name by replacing the invalid
/// characters. `name` may be a fully qualified class name, and then the short
/// class name is used.
///
/// Mirrors `TestKitUtils.scrubActorSystemName`, which applies, in order:
///
/// 1. `replaceFirst("""^.*\.""", "")`: drops the package name.
/// 2. `replaceAll("""\$\$?\w+""", "")`: drops Scala's anonymous functions and classes.
/// 3. `replaceAll("[^a-zA-Z_0-9-]", "_")`: replaces each invalid character.
/// 4. `replaceAll("""MultiJvmNode\d+""", "")`: drops the multi-JVM suffix.
pub(crate) fn scrub_actor_system_name(name: &str) -> String {
  drop_multi_jvm_nodes(&replace_invalid_chars(&drop_anonymous_parts(drop_package_name(name))))
}

/// `^.*\.`: `.` does not match a Java line terminator, so only the dots of
/// the first line count.
fn drop_package_name(name: &str) -> &str {
  let first_line_end = name.find(is_java_line_terminator).unwrap_or(name.len());
  match name[..first_line_end].rfind('.') {
    | Some(dot) => &name[dot + 1..],
    | None => name,
  }
}

fn is_java_line_terminator(c: char) -> bool {
  matches!(c, '\n' | '\r' | '\u{0085}' | '\u{2028}' | '\u{2029}')
}

/// `\$\$?\w+`, where `\w` is Java's ASCII `[a-zA-Z_0-9]`.
fn drop_anonymous_parts(name: &str) -> String {
  let bytes = name.as_bytes();
  let mut kept = String::with_capacity(name.len());
  let mut start = 0;
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'$' {
      if let Some(end) = anonymous_part_end(bytes, i) {
        kept.push_str(&name[start..i]);
        start = end;
        i = end;
        continue;
      }
    }
    i += 1;
  }
  kept.push_str(&name[start..]);
  kept
}

/// The end of the `\$\$?\w+` match starting at the `$` at `dollar`, trying
/// the greedy `\$\$` first as Java's regex does.
fn anonymous_part_end(bytes: &[u8], dollar: usize) -> Option<usize> {
  let after_dollars = if bytes.get(dollar + 1) == Some(&b'$') { dollar + 2 } else { dollar + 1 };
  word_run_end(bytes, after_dollars).or_else(|| word_run_end(bytes, dollar + 1))
}

/// The end of a non-empty run of `\w` starting at `start`.
fn word_run_end(bytes: &[u8], start: usize) -> Option<usize> {
  let len = bytes[start.min(bytes.len())..].iter().take_while(|b| is_java_word_byte(**b)).count();
  (len > 0).then_some(start + len)
}

fn is_java_word_byte(b: u8) -> bool {
  b.is_ascii_alphanumeric() || b == b'_'
}

/// `[^a-zA-Z_0-9-]` → `_`, one `_` per code point.
fn replace_invalid_chars(name: &str) -> String {
  name.chars().map(|c| if c.is_ascii_alphanumeric() || c == '_' || c == '-' { c } else { '_' }).collect()
}

/// `MultiJvmNode\d+`, where `\d` is Java's ASCII `[0-9]`.
fn drop_multi_jvm_nodes(name: &str) -> String {
  let mut kept = String::with_capacity(name.len());
  let mut rest = name;
  while let Some(at) = rest.find(MULTI_JVM_NODE) {
    let digits_start = at + MULTI_JVM_NODE.len();
    let digits = rest[digits_start..].bytes().take_while(u8::is_ascii_digit).count();
    if digits == 0 {
      kept.push_str(&rest[..digits_start]);
    } else {
      kept.push_str(&rest[..at]);
    }
    rest = &rest[digits_start + digits..];
  }
  kept.push_str(rest);
  kept
}
