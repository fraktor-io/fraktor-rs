// SPDX-License-Identifier: Apache-2.0

//! Fuzz target for the HOCON substitution resolver (`Config::resolve_with`, #1014).
//!
//! Deterministically builds a structured HOCON document with up to 8 keys, merge stacks,
//! required/optional substitutions, nested objects, arrays, and concatenations from raw fuzzer
//! bytes. Asserts that every input terminates without panicking in a resolved `Config` or one of
//! the documented resolution errors (`Cycle`, `UnresolvedSubstitution`, `ExpansionExceeded`, or
//! `WrongType`) under bounded expansion budgets.

#![no_main]

use fraktor_config_kernel::{resolve::ResolveOptions, Config, ConfigError};
use fraktor_config_kernel_domain::text::NestingBudget;
use libfuzzer_sys::fuzz_target;

const MAX_INPUT: usize = 4 * 1024;
const KEYS: [&str; 8] = ["k0", "k1", "k2", "k3", "k4", "k5", "k6", "k7"];

struct ByteCursor<'a> {
  data: &'a [u8],
  pos: usize,
}

impl<'a> ByteCursor<'a> {
  fn new(data: &'a [u8]) -> Self {
    Self { data, pos: 0 }
  }

  fn next(&mut self) -> Option<u8> {
    let b = *self.data.get(self.pos)?;
    self.pos += 1;
    Some(b)
  }
}

fn push_atom(cur: &mut ByteCursor<'_>, out: &mut String, depth: u8) {
  let Some(tag) = cur.next() else {
    out.push_str("0");
    return;
  };
  let key = KEYS[(tag as usize) % KEYS.len()];
  match tag % 10 {
    | 0 => out.push_str("\"s\""),
    | 1 => out.push_str("42"),
    | 2 => out.push_str("true"),
    | 3 => out.push_str("null"),
    | 4 => {
      out.push_str("${");
      out.push_str(key);
      out.push('}');
    },
    | 5 => {
      out.push_str("${?");
      out.push_str(key);
      out.push('}');
    },
    | 6 => {
      let sub = KEYS[(cur.next().unwrap_or(0) as usize) % KEYS.len()];
      out.push_str("${");
      out.push_str(key);
      out.push('.');
      out.push_str(sub);
      out.push('}');
    },
    | 7 => {
      out.push_str("[1");
      if depth < 2 {
        out.push_str(", ");
        push_atom(cur, out, depth + 1);
      }
      out.push(']');
    },
    | 8 => {
      out.push_str("{ ");
      out.push_str(key);
      out.push_str(" = ");
      if depth < 2 {
        push_atom(cur, out, depth + 1);
      } else {
        out.push('1');
      }
      out.push_str(" }");
    },
    | _ => {
      out.push_str("${?missing}");
    },
  }
}

fn build_structured_hocon(data: &[u8]) -> String {
  let mut cur = ByteCursor::new(data);
  let mut doc = String::new();
  let entries = usize::from(cur.next().unwrap_or(0) % 16) + 1;
  for _ in 0..entries {
    let Some(key_byte) = cur.next() else {
      break;
    };
    let key = KEYS[(key_byte as usize) % KEYS.len()];
    doc.push_str(key);
    doc.push_str(" = ");
    let parts = usize::from(cur.next().unwrap_or(0) % 3) + 1;
    for part_idx in 0..parts {
      if part_idx > 0 {
        if cur.next().unwrap_or(0) % 2 == 0 {
          doc.push(' ');
        }
      }
      push_atom(&mut cur, &mut doc, 0);
    }
    doc.push('\n');
  }
  doc
}

fn check_resolve_oracle(doc: &str) {
  let parse_budget = NestingBudget::new(32, 64 * 1024, 16_384);
  let cfg = match Config::parse_str_with_budget(doc, parse_budget) {
    | Ok(cfg) => cfg,
    | Err(ConfigError::Parse { .. } | ConfigError::WrongType { .. }) => return,
    | Err(other) => panic!("unexpected parse error: {other:?}"),
  };

  let strict = ResolveOptions::default().with_max_bytes(4096).with_max_steps(256).with_max_depth(32);
  match cfg.resolve_with(strict) {
    | Ok(resolved) => assert!(resolved.is_resolved(), "strict resolve returned unresolved config"),
    | Err(
      ConfigError::Cycle { .. }
      | ConfigError::UnresolvedSubstitution { .. }
      | ConfigError::ExpansionExceeded { .. }
      | ConfigError::WrongType { .. },
    ) => {},
    | Err(other) => panic!("unexpected strict resolve error: {other:?}"),
  }

  let partial = strict.with_allow_unresolved(true);
  match cfg.resolve_with(partial) {
    | Ok(_)
    | Err(ConfigError::Cycle { .. } | ConfigError::ExpansionExceeded { .. } | ConfigError::WrongType { .. }) => {},
    | Err(other) => panic!("unexpected partial resolve error: {other:?}"),
  }
}

fuzz_target!(|data: &[u8]| {
  if data.len() > MAX_INPUT {
    return;
  }
  let doc = build_structured_hocon(data);
  check_resolve_oracle(&doc);
});
