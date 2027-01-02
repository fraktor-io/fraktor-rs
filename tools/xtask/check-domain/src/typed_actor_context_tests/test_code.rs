// SPDX-License-Identifier: Apache-2.0
//! The tests of a Rust file, each read from its own attributes and body alone.

use alloc::{collections::BTreeSet, string::String, vec::Vec};

use super::{
  text::{
    call_at, find, has_word, mask, matching, next_fn, skip_space, starts, string, word_at, word_end, word_starts,
  },
  TestBody,
};

const TEST: &str = "#[test]";

/// A `#[test]` function.
pub struct TestCode {
  pub body:  TestBody,
  /// The methods that its body calls on a context.
  pub calls: BTreeSet<String>,
}

fn names_actor_test_kit(body: &[char]) -> bool {
  word_starts(body, 0)
    .any(|at| word_at(body, at, "ActorTestKit").is_some_and(|end| starts(body, skip_space(body, end), "::")))
}

/// The place of the method after a context such as `ctx.`, `child_ctx.` or `ActorContext::`.
fn context_method(text: &[char], at: usize) -> Option<usize> {
  let end = word_end(text, at);
  let (word, after) = (string(&text[at..end]), skip_space(text, end));
  if word == "ActorContext" {
    return starts(text, after, "::").then(|| skip_space(text, after + 2));
  }
  let prefix = word.strip_suffix("ctx").or_else(|| word.strip_suffix("context"))?;
  let is_context = prefix.is_empty() || prefix.is_ascii() && prefix.ends_with('_');
  (is_context && starts(text, after, ".")).then(|| skip_space(text, after + 1))
}

fn context_calls(body: &[char]) -> BTreeSet<String> {
  let calls = word_starts(body, 0).filter_map(|at| {
    let name = context_method(body, at)?;
    let end = word_end(body, name);
    (end > name && call_at(body, end).is_some()).then(|| string(&body[name..end]))
  });
  calls.collect()
}

/// Whether the code has a word that starts with `cfg`, such as `cfg_attr`. What it decides is not
/// read.
pub fn mentions_cfg(source: &[char]) -> bool {
  let masked = mask(source);
  let mut words = word_starts(&masked, 0);
  words.any(|at| starts(&masked, at, "cfg"))
}

/// The functions with a plain `#[test]`.
pub fn tests(source: &[char]) -> Vec<TestCode> {
  let masked = mask(source);
  let (mut tests, mut from) = (Vec::new(), 0);
  while let Some(at) = (from..masked.len()).find(|&at| starts(&masked, at, TEST)) {
    let Some(head) = next_fn(&masked, at) else { break };
    let Some(open) = find(&masked, head.end, '{') else { break };
    let end = matching(&masked, open) + 1;
    let item = (from..at).rev().find(|&place| matches!(masked[place], '{' | '}' | ';')).map_or(from, |place| place + 1);
    let body = &masked[open..end];
    tests.push(TestCode {
      body:  TestBody {
        ignored:           has_word(&masked[item..head.start], "ignore"),
        actor_test_kit:    names_actor_test_kit(body),
        behavior_test_kit: has_word(body, "BehaviorTestKit"),
      },
      calls: context_calls(body),
    });
    from = end;
  }
  tests
}
