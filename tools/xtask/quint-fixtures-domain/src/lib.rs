// SPDX-License-Identifier: Apache-2.0
#![no_std]
//! Named Quint runs, independent of ITF, the filesystem and the evaluator.
extern crate alloc;

use alloc::{
  format,
  string::{String, ToString},
  vec::Vec,
};

/// The state paired with an action, including a variable-free state after .fail().
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum StateSource {
  Current,
  Previous,
  Missing,
}

pub fn state_source(complete: bool, previous: bool) -> StateSource {
  if complete {
    StateSource::Current
  } else if previous {
    StateSource::Previous
  } else {
    StateSource::Missing
  }
}

pub fn aligned(actions: usize, states: usize) -> bool {
  actions != 0 && actions == states
}

/// Zero-based owner of a position in the ordered selection.
pub fn shard(position: usize, count: usize) -> Option<usize> {
  if count == 0 {
    None
  } else {
    Some(position % count)
  }
}

pub fn accept_edit(nonempty: bool, matches: usize) -> bool {
  nonempty && matches == 1
}

pub fn include_key(filtered: bool, exact: bool, prefix: bool) -> bool {
  !filtered || exact || prefix
}

pub fn bound(same_spec: bool, same_role: bool, same_generator: bool) -> bool {
  same_spec && same_role && same_generator
}

/// Match non-overlapping sites in the result of the preceding edit.
pub fn replace(source: &str, before: &str, after: &str) -> Result<String, String> {
  if !accept_edit(!before.is_empty(), source.matches(before).count()) {
    return Err(format!("must match {before:?} exactly once"));
  }
  Ok(source.replacen(before, after, 1))
}

/// Hide comments and strings from the scanner without moving any source byte.
fn mask(source: &str) -> Result<String, String> {
  let mut bytes = source.as_bytes().to_vec();
  let mut i = 0;
  while i < bytes.len() {
    let start = i;
    let rest = &bytes[i..];
    if rest.starts_with(b"//") {
      i += rest.iter().position(|b| *b == b'\n').unwrap_or(rest.len());
    } else if rest.starts_with(b"/*") {
      i += rest[2..].windows(2).position(|w| w == b"*/").ok_or("unterminated comment")? + 4;
    } else if rest[0] == b'"' {
      i += 1;
      loop {
        match bytes.get(i) {
          | Some(b'"') => {
            i += 1;
            break;
          },
          | Some(b'\\') => i += 2,
          | Some(_) => i += 1,
          | None => return Err("unterminated string".into()),
        }
      }
    } else {
      i += 1;
      continue;
    }
    bytes[start..i].fill(b' ');
  }
  String::from_utf8(bytes).map_err(|e| e.to_string())
}

fn balanced(text: &str) -> Result<usize, String> {
  let (open, close, error) = match text.as_bytes().first() {
    | Some(b'(') => (b'(', b')', "unbalanced parentheses"),
    | Some(b'{') => (b'{', b'}', "unbalanced braces"),
    | _ => return Err("expected a delimited expression".into()),
  };
  let mut depth = 0;
  for (i, b) in text.bytes().enumerate() {
    if b == open {
      depth += 1;
    } else if b == close {
      depth -= 1;
      if depth == 0 {
        return Ok(i + 1);
      }
    }
  }
  Err(error.into())
}

pub fn without_expects(source: &str) -> Result<String, String> {
  let code = mask(source)?;
  let mut kept = String::new();
  let mut start = 0;
  while let Some(at) = code[start..].find(".expect(") {
    kept.push_str(&source[start..start + at]);
    let open = start + at + ".expect".len();
    start = open + balanced(&code[open..])?;
  }
  kept.push_str(&source[start..]);
  Ok(kept)
}

fn declaration<'a>(code: &'a str, keyword: &str, name: &str) -> Option<&'a str> {
  let mut lines = code.split_inclusive('\n');
  let mut offset = 0;
  while let Some(line) = lines.next() {
    offset += line.len();
    let Some((head, body)) = line.split_once('=') else { continue };
    if !head.split_whitespace().eq([keyword, name]) {
      continue;
    }
    let start = offset - body.len();
    let balance = |s: &str| s.matches('{').count() as isize - s.matches('}').count() as isize;
    let mut depth = balance(body);
    for next in lines {
      let token = next.split_whitespace().next().unwrap_or_default();
      if depth == 0 && matches!(token, "run" | "action" | "val" | "def" | "pure" | "var" | "type" | "temporal" | "}") {
        break;
      }
      depth += balance(next);
      offset += next.len();
    }
    return Some(&code[start..offset]);
  }
  None
}

fn expand(source: &str, code: &str, body: &str, stack: &mut Vec<String>, out: &mut Vec<String>) -> Result<(), String> {
  let mut part = body.trim_start();
  let mut end = part.bytes().take_while(|b| b.is_ascii_alphanumeric() || *b == b'_').count();
  if end == 0 {
    return Err("expected initial action".into());
  }
  let args = part[end..].trim_start();
  if args.starts_with(['(', '{']) {
    end = part.len() - args.len() + balanced(args)?;
  }
  let mut action = &part[..end];
  loop {
    let start = action.as_ptr() as usize - code.as_ptr() as usize;
    let step = source[start..start + action.len()].split_whitespace().collect::<Vec<_>>().join(" ");
    if let Some(chain) = declaration(code, "action", &step).filter(|s| s.contains(".then(")) {
      if stack.contains(&step) || stack.len() >= 128 {
        return Err(format!("recursive or deep chain {step}"));
      }
      stack.push(step);
      expand(source, code, chain, stack, out)?;
      stack.pop();
    } else {
      out.push(step);
    }
    part = part[end..].trim_start();
    while let Some(args) =
      part.strip_prefix(".expect").or_else(|| part.strip_prefix(".fail")).filter(|s| s.starts_with('('))
    {
      part = args[balanced(args)?..].trim_start();
    }
    if part.is_empty() {
      return Ok(());
    }
    let args = part.strip_prefix(".then").filter(|s| s.starts_with('(')).ok_or("unsupported run link")?;
    end = ".then".len() + balanced(args)?;
    action = part[".then(".len()..end - 1].trim();
    if action.is_empty() {
      return Err("empty action".into());
    }
  }
}

pub fn actions(source: &str, run: &str) -> Result<Vec<String>, String> {
  let code = mask(source)?;
  let body = declaration(&code, "run", run).ok_or_else(|| format!("run {run} not found"))?;
  let mut out = Vec::new();
  expand(source, &code, body, &mut Vec::new(), &mut out)?;
  Ok(out)
}

/// The count belongs to the validated request before distributing it across shards.
pub fn status(requested: usize, failed: bool) -> u8 {
  if requested == 0 {
    2
  } else if failed {
    1
  } else {
    0
  }
}

/// The original spec's invariant must hold before any mutant is checked.
pub fn violation_baseline_holds(baseline_failed: bool) -> bool {
  !baseline_failed
}

/// A named term or the invariant satisfies `violates` only when it fails at the declared action.
pub fn violation_action_ok(trace_fails: bool, action_matches: bool) -> bool {
  trace_fails && action_matches
}

/// When both traces fail, the term must fail on the same states as the invariant.
pub fn violation_traces_agree(both_fail: bool, same_trace: bool) -> bool {
  !both_fail || same_trace
}

/// All four checks of one `violates` validation pass.
pub fn violation_clean(baseline_holds: bool, invariant_ok: bool, term_ok: bool, traces_agree: bool) -> bool {
  baseline_holds && invariant_ok && term_ok && traces_agree
}

/// A simulation's fixed run must reach its observation, and each counterexample run must
/// violate the invariant, both with the exit code Quint gives that outcome.
pub fn simulation_outcome_ok(counterexample: bool, exit_code: i32, observed: bool, violated: bool) -> bool {
  if counterexample {
    exit_code == 1 && violated
  } else {
    exit_code == 0 && observed
  }
}

/// A simulation fixture row is a state after the initial one.
pub fn simulation_has_rows(states: usize) -> bool {
  states > 1
}

/// A registration's role names content the output carries: a positive role the fixed
/// run, a negative role the counterexamples.
pub fn role_carried(negative: bool, carries_fixed: bool, carries_counterexamples: bool) -> bool {
  if negative {
    carries_counterexamples
  } else {
    carries_fixed
  }
}
