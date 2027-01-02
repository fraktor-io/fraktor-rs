// SPDX-License-Identifier: Apache-2.0
//! The public methods of the typed `ActorContext`, read from the file that declares it.

use alloc::{collections::BTreeSet, string::String, vec::Vec};

use super::{
  text::{
    call_at, find, ident_at, is_word_start, mask, matching, next_fn, skip_space, some_space, starts, string,
    top_level_items, word_at, word_starts,
  },
  Declared,
};

const CONTEXT: &str = "ActorContext";

/// A method of `ActorContext` that its file declares.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Method {
  pub name:     String,
  pub declared: Declared,
}

fn names_dyn_context(text: &[char]) -> bool {
  word_starts(text, 0).any(|at| {
    let name = word_at(text, at, "dyn").and_then(|end| some_space(text, end));
    name.is_some_and(|name| word_at(text, name, CONTEXT).is_some())
  })
}

fn trait_body(text: &[char]) -> Option<&[char]> {
  let header_end = word_starts(text, 0).find_map(|at| {
    let keyword = some_space(text, word_at(text, at, "pub")?)?;
    let name = some_space(text, word_at(text, keyword, "trait")?)?;
    word_at(text, name, CONTEXT)
  })?;
  let open = find(text, header_end, '{')?;
  Some(&text[open + 1..matching(text, open)])
}

/// The bodies of `impl .. dyn ActorContext .. {`.
fn dyn_bodies(text: &[char]) -> Vec<&[char]> {
  let (mut bodies, mut from) = (Vec::new(), 0);
  while let Some(end) = word_starts(text, from).find_map(|at| word_at(text, at, "impl")) {
    from = end;
    let Some(stop) = (end..text.len()).find(|&at| matches!(text[at], '{' | '}' | ';')) else { break };
    if text[stop] == '{' && names_dyn_context(&text[end..stop]) {
      bodies.push(&text[stop + 1..matching(text, stop)]);
      from = stop + 1;
    }
  }
  bodies
}

/// The name of a `pub fn`, and the place after its opening `(` or `<`.
fn pub_fn_at(text: &[char], start: usize) -> Option<(String, usize)> {
  let mut at = some_space(text, word_at(text, start, "pub")?)?;
  for modifier in ["async", "unsafe"] {
    at = word_at(text, at, modifier).and_then(|end| some_space(text, end)).unwrap_or(at);
  }
  word_at(text, at, "fn")?;
  next_fn(text, at).filter(|head| head.start == at).map(|head| (head.name, head.end))
}

/// The methods that a body calls on `self`.
fn self_calls(body: &[char]) -> impl Iterator<Item = String> + '_ {
  word_starts(body, 0).filter_map(|at| {
    let dot = skip_space(body, word_at(body, at, "self")?);
    let name = starts(body, dot, ".").then(|| skip_space(body, dot + 1))?;
    let end = ident_at(body, name)?;
    call_at(body, end).map(|_| string(&body[name..end]))
  })
}

fn trait_methods(text: &[char]) -> Vec<String> {
  let body = trait_body(text).unwrap_or_default();
  let mut names = Vec::new();
  for (start, end) in top_level_items(body) {
    let (segment, mut from) = (&body[start..end], 0);
    while let Some(head) = next_fn(segment, from) {
      from = head.end;
      names.push(head.name);
    }
  }
  names
}

/// The public methods of `dyn ActorContext`, and every method that one of them calls on `self`.
fn dyn_methods(text: &[char]) -> (Vec<String>, BTreeSet<String>) {
  let (mut names, mut called) = (Vec::new(), BTreeSet::new());
  for body in dyn_bodies(text) {
    for (start, end) in top_level_items(body) {
      let segment = &body[start..end];
      for at in (0..segment.len()).filter(|&at| is_word_start(segment, at)) {
        let Some((name, after)) = pub_fn_at(segment, at) else { continue };
        names.push(name);
        if let Some(open) = find(body, start + after, '{') {
          called.extend(self_calls(&body[open + 1..matching(body, open)]));
        }
      }
    }
  }
  (names, called)
}

/// The methods that the source of `ActorContext` declares: those of the trait, then those of
/// `dyn ActorContext`.
pub fn methods(source: &[char]) -> Vec<Method> {
  let masked = mask(source);
  let (dyn_names, called) = dyn_methods(&masked);
  let of_trait = trait_methods(&masked).into_iter().map(|name| {
    let declared = if called.contains(&name) { Declared::DelegatedTrait } else { Declared::Trait };
    Method { name, declared }
  });
  let of_dyn = dyn_names.into_iter().map(|name| Method { name, declared: Declared::DynMethod });
  of_trait.chain(of_dyn).collect()
}
