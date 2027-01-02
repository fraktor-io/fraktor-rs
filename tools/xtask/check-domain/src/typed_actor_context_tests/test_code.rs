// SPDX-License-Identifier: Apache-2.0
//! The context methods that the tests of a Rust file call on a real actor system.

use alloc::{
  collections::{BTreeMap, BTreeSet},
  string::String,
  vec::Vec,
};

use super::{
  cfg::blank_disabled_code,
  is_real_path_test,
  text::{
    attributes_start, blank, call_at, find, has_word, ident_at, is_word, items, mask, matching, matching_paren,
    next_fn, skip_space, some_space, starts, string, word_at, word_end, word_starts,
  },
  Reached,
};

struct TestFunction {
  start:      usize,
  end:        usize,
  body_start: usize,
  ignored:    bool,
}

/// The name of an attribute, and the place after it.
fn attribute_name(text: &[char]) -> Option<(String, usize)> {
  let start = skip_space(text, 0);
  let start = if starts(text, start, "r#") { start + 2 } else { start };
  ident_at(text, start)?;
  let end = (start..text.len()).find(|&at| !is_word(text[at]) && text[at] != ':').unwrap_or(text.len());
  Some((string(&text[start..end]), end))
}

/// Whether the arguments of a `cfg_attr` with the parenthesis at `open` hold an `ignore`.
fn applies_ignore(text: &[char], open: usize) -> bool {
  let Some(close) = matching_paren(text, open) else { return false };
  items(&text[open + 1..close]).into_iter().skip(1).any(|item| match attribute_name(item) {
    | Some((name, _)) if name == "ignore" => true,
    | Some((name, end)) if name == "cfg_attr" => {
      let inner = skip_space(item, end);
      starts(item, inner, "(") && applies_ignore(item, inner)
    },
    | _ => false,
  })
}

/// Whether the attributes have `#[ignore]`, or a `cfg_attr` that applies it in some builds.
fn has_ignore(attributes: &[char]) -> bool {
  let masked = mask(attributes);
  (0..masked.len()).filter(|&at| starts(&masked, at, "#[")).any(|at| {
    let name = skip_space(&masked, at + 2);
    let name = if starts(&masked, name, "r#") { name + 2 } else { name };
    let condition = || word_at(&masked, name, "cfg_attr").map(|end| skip_space(&masked, end));
    word_at(&masked, name, "ignore").is_some()
      || condition().is_some_and(|open| starts(&masked, open, "(") && applies_ignore(&masked, open))
  })
}

/// The place after `#[test]`, which may be written with the path of the macro.
fn test_attribute_end(text: &[char], at: usize) -> Option<usize> {
  let mut name = starts(text, at, "#[").then(|| skip_space(text, at + 2))?;
  for root in ["core::prelude::v", "std::prelude::v"] {
    if starts(text, name, root) {
      let version = name + root.len();
      text.get(version).filter(|c| c.is_ascii_digit())?;
      name = starts(text, version + 1, "::").then_some(version + 3)?;
      break;
    }
  }
  let close = starts(text, name, "test").then(|| skip_space(text, name + 4))?;
  starts(text, close, "]").then_some(close + 1)
}

fn test_functions(source: &[char], masked: &[char]) -> Vec<TestFunction> {
  let (mut functions, mut from) = (Vec::new(), 0);
  while let Some((at, attribute_end)) =
    (from..masked.len()).find_map(|at| test_attribute_end(masked, at).map(|end| (at, end)))
  {
    let Some(head) = next_fn(masked, attribute_end) else { break };
    let Some(body_start) = find(masked, head.end, '{') else { break };
    let start = attributes_start(masked, at);
    let end = matching(masked, body_start) + 1;
    functions.push(TestFunction { start, end, body_start, ignored: has_ignore(&source[start..head.start]) });
    from = end;
  }
  functions
}

/// The bodies of the functions that are no tests. Functions of one name share an entry.
fn helper_functions(masked: &[char], tests: &[TestFunction]) -> BTreeMap<String, Vec<Vec<char>>> {
  let mut code = masked.to_vec();
  for test in tests {
    blank(&mut code, test.start, test.end);
  }
  let mut helpers: BTreeMap<String, Vec<Vec<char>>> = BTreeMap::new();
  let mut from = 0;
  while let Some(head) = next_fn(&code, from) {
    let open = find(&code, head.end, '{');
    let semicolon = find(&code, head.end, ';');
    from = match (open, semicolon) {
      | (Some(open), semicolon) if semicolon.is_none_or(|semicolon| open < semicolon) => {
        let end = matching(&code, open) + 1;
        helpers.entry(head.name).or_default().push(code[open..end].to_vec());
        end
      },
      | (_, Some(semicolon)) => semicolon + 1,
      | (_, None) => head.end,
    };
  }
  helpers
}

/// The name that `let` binds at `at`.
fn binding_at(text: &[char], at: usize) -> Option<String> {
  let name = some_space(text, word_at(text, at, "let")?)?;
  let mutable = word_at(text, name, "mut").and_then(|end| some_space(text, end));
  let name = mutable.filter(|&name| ident_at(text, name).is_some()).unwrap_or(name);
  ident_at(text, name).map(|end| string(&text[name..end]))
}

/// The function that an argument after the `(` or `,` at `at` names, such as `setup` in
/// `run(suite::setup)`.
fn argument_at(text: &[char], at: usize) -> Option<String> {
  let mut name = matches!(text[at], '(' | ',').then(|| skip_space(text, at + 1))?;
  let mut end = ident_at(text, name)?;
  while starts(text, end, "::") {
    name = end + 2;
    end = ident_at(text, name)?;
  }
  matches!(text.get(skip_space(text, end)), Some(',' | ')')).then(|| string(&text[name..end]))
}

/// The names that a body calls or gives to a function, without the local variables among the
/// latter.
fn references(body: &[char]) -> BTreeSet<String> {
  let bound: BTreeSet<String> = word_starts(body, 0).filter_map(|at| binding_at(body, at)).collect();
  let arguments = (0..body.len()).filter_map(|at| argument_at(body, at)).filter(|name| !bound.contains(name));
  let calls = word_starts(body, 0).filter_map(|at| {
    let end = ident_at(body, at)?;
    call_at(body, end).map(|_| string(&body[at..end]))
  });
  calls.chain(arguments).collect()
}

/// The body of a test and those of all helpers that it reaches.
fn reachable<'a>(body: &'a [char], helpers: &'a BTreeMap<String, Vec<Vec<char>>>) -> Vec<&'a [char]> {
  let mut reached = Vec::from([body]);
  let mut visited = BTreeSet::new();
  let mut next = 0;
  while let Some(&body) = reached.get(next) {
    next += 1;
    for name in references(body) {
      if let Some(bodies) = helpers.get(&name) {
        if visited.insert(name) {
          reached.extend(bodies.iter().map(Vec::as_slice));
        }
      }
    }
  }
  reached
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

fn context_calls(body: &[char]) -> impl Iterator<Item = String> + '_ {
  word_starts(body, 0).filter_map(|at| {
    let name = context_method(body, at)?;
    let end = word_end(body, name);
    (end > name && call_at(body, end).is_some()).then(|| string(&body[name..end]))
  })
}

/// The methods that the tests of a file call on a context, in a test that `is_real_path_test`.
pub fn real_path_calls(source: &[char]) -> BTreeSet<String> {
  let masked = blank_disabled_code(mask(source));
  let tests = test_functions(source, &masked);
  let helpers = helper_functions(&masked, &tests);
  let mut calls = BTreeSet::new();
  for test in &tests {
    let bodies = reachable(&masked[test.body_start..test.end], &helpers);
    let reached = bodies.iter().map(|body| Reached {
      actor_test_kit:    names_actor_test_kit(body),
      behavior_test_kit: has_word(body, "BehaviorTestKit"),
    });
    if is_real_path_test(test.ignored, &reached.collect::<Vec<_>>()) {
      calls.extend(bodies.into_iter().flat_map(context_calls));
    }
  }
  calls
}
