// SPDX-License-Identifier: Apache-2.0

//! Fuzz target for the `include` statements of HOCON (`Config::parse_source`, #1020 and #1021).
//!
//! Builds a graph of up to four documents in memory from the fuzzer bytes, with includes at the root, in nested
//! objects and in lists, and with references between the documents. The resolver of the target keeps its own list of
//! open documents and of the bytes that it handed out. From these it knows when a load has to end with a cycle or an
//! exceeded budget, and it is never asked for anything after that or for a path outside its root. Every load that
//! succeeds is resolved as in `config_resolve`.

#![no_main]

use std::cell::RefCell;

use fraktor_config_domain::include::{IncludePathPolicy, PathVerdict};
use fraktor_config_kernel::{include::IncludeOptions, resolve::ResolveOptions, Config, ConfigError};
use fraktor_config_port::{ConfigSource, IncludeError, IncludeOutcome, IncludeRequest, IncludeResolver, SourceSyntax};
use libfuzzer_sys::fuzz_target;

const MAX_INPUT: usize = 4 * 1024;
const MAX_ENTRIES: u8 = 12;
const DOCUMENTS: [&str; 4] = ["root", "a", "d/b", "d/c"];
const KEYS: [&str; 5] = ["k0", "k1", "k2", "k3", "k0.k1"];
const TARGETS: [&str; 12] = ["a", "d/b", "d/c", "b", "c", "../a", "../d/c", "d/../a", "./b", "absent", "../../a", "/a"];

/// The error that a load has to end with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Limit {
  Cycle,
  Budget,
}

/// What the resolver has seen of a load.
struct Watch {
  open: Vec<&'static str>,
  bytes: u64,
  reached: Option<Limit>,
}

struct Documents {
  texts: [String; 4],
  options: IncludeOptions,
  watch: RefCell<Watch>,
}

impl Documents {
  /// The place of `target` below the root, or `None` when it lies outside.
  fn below_root(target: &str) -> Option<Vec<&str>> {
    let mut names = Vec::new();
    for name in target.split('/') {
      match name {
        | ".." => {
          names.pop()?;
        },
        | "" | "." => {},
        | _ => names.push(name),
      }
    }
    (!target.starts_with('/')).then_some(names)
  }

  fn hand_out(&self, number: usize, includer: &str) -> ConfigSource {
    let (name, text) = (DOCUMENTS[number], &self.texts[number]);
    let mut watch = self.watch.borrow_mut();
    let place = watch.open.iter().position(|open| *open == includer).expect("only an open document can include");
    watch.open.truncate(place + 1);
    watch.bytes += text.len() as u64;
    if watch.open.contains(&name) {
      watch.reached = Some(Limit::Cycle);
    } else if watch.open.len() > self.options.max_depth() as usize || watch.bytes > self.options.max_bytes() {
      watch.reached = Some(Limit::Budget);
    }
    watch.open.push(name);
    ConfigSource::new(name, SourceSyntax::Conf, text.as_str())
  }
}

impl IncludeResolver for Documents {
  fn resolve(&self, request: &IncludeRequest) -> Result<IncludeOutcome, IncludeError> {
    assert_eq!(self.watch.borrow().reached, None, "asked for {request:?} after the load had reached a limit");
    let Some(names) = Self::below_root(request.target()) else {
      assert_eq!(self.options.path_policy(), IncludePathPolicy::AllowOutsideRoot, "{request:?} lies outside the root");
      return Ok(IncludeOutcome::Missing);
    };
    let Some(number) = DOCUMENTS.iter().position(|document| *document == names.join("/")) else {
      return Ok(IncludeOutcome::Missing);
    };
    Ok(IncludeOutcome::Found(vec![self.hand_out(number, request.includer())]))
  }
}

fn pick(bytes: &mut impl Iterator<Item = u8>, names: &[&'static str]) -> &'static str {
  names[usize::from(bytes.next().unwrap_or(0)) % names.len()]
}

fn include_statement(bytes: &mut impl Iterator<Item = u8>) -> String {
  let target = pick(bytes, &TARGETS);
  match bytes.next().unwrap_or(0) % 6 {
    | 0 => format!("include required(\"{target}\")"),
    | 1 => format!("include file(\"{target}\")"),
    | 2 => format!("include required(file(\"{target}\"))"),
    | _ => format!("include \"{target}\""),
  }
}

fn entry(bytes: &mut impl Iterator<Item = u8>) -> String {
  let key = pick(bytes, &KEYS);
  match bytes.next().unwrap_or(0) % 12 {
    | 0 | 1 => include_statement(bytes),
    | 2 | 3 => format!("{key} {{ {} }}", include_statement(bytes)),
    | 4 => format!("{key} = [{{ {} }}]", include_statement(bytes)),
    | 5 => format!("{key} = ${{{}}}", pick(bytes, &KEYS)),
    | 6 => format!("{key} = ${{?{}}}", pick(bytes, &KEYS)),
    | 7 => format!("{key} = ${{?{}}} {{ {} = 1 }}", pick(bytes, &KEYS), pick(bytes, &KEYS)),
    | 8 => format!("{key} = ${{?{key}}} s"),
    | 9 => format!("{key} += ${{?{}}}", pick(bytes, &KEYS)),
    | 10 => {
      let raw = bytes.take(8).collect::<Vec<_>>();
      format!("{key} = {}", String::from_utf8_lossy(&raw))
    },
    | _ => format!("{key} = 1"),
  }
}

fn document(bytes: &mut impl Iterator<Item = u8>) -> String {
  let entries = bytes.next().unwrap_or(0) % MAX_ENTRIES;
  (0..entries).map(|_| entry(bytes) + "\n").collect()
}

fn check_resolve(config: &Config) {
  let strict = ResolveOptions::default().with_max_bytes(4096).with_max_steps(256).with_max_depth(32);
  match config.resolve_with(strict) {
    | Ok(resolved) => assert!(resolved.is_resolved(), "strict resolve returned an unresolved config"),
    | Err(
      ConfigError::Cycle { .. }
      | ConfigError::UnresolvedSubstitution { .. }
      | ConfigError::ExpansionExceeded { .. }
      | ConfigError::WrongType { .. },
    ) => {},
    | Err(other) => panic!("unexpected strict resolve error: {other:?}"),
  }
  match config.resolve_with(strict.with_allow_unresolved(true)) {
    | Ok(_)
    | Err(ConfigError::Cycle { .. } | ConfigError::ExpansionExceeded { .. } | ConfigError::WrongType { .. }) => {},
    | Err(other) => panic!("unexpected partial resolve error: {other:?}"),
  }
}

fuzz_target!(|data: &[u8]| {
  if data.len() > MAX_INPUT {
    return;
  }
  let mut bytes = data.iter().copied();
  let setup = bytes.next().unwrap_or(0);
  let policy = if setup & 1 == 0 { IncludePathPolicy::InsideRoot } else { IncludePathPolicy::AllowOutsideRoot };
  let options = IncludeOptions::default()
    .with_path_policy(policy)
    .with_max_depth(u32::from(setup >> 1 & 3) + 1)
    .with_max_bytes(if setup & 8 == 0 { 256 } else { 4096 });
  let texts = DOCUMENTS.map(|_| document(&mut bytes));
  let root = ConfigSource::new(DOCUMENTS[0], SourceSyntax::Conf, texts[0].as_str());
  let watch = RefCell::new(Watch { open: vec![DOCUMENTS[0]], bytes: 0, reached: None });
  let documents = Documents { texts, options, watch };

  let loaded = Config::parse_source(&root, &documents, options);
  let expected = documents.watch.borrow().reached;
  let reached = match &loaded {
    | Err(ConfigError::IncludeCycle { .. }) => Some(Limit::Cycle),
    | Err(ConfigError::IncludeBudgetExceeded { .. }) => Some(Limit::Budget),
    | _ => None,
  };
  assert_eq!(reached, expected, "{loaded:?}");
  match loaded {
    | Ok(config) => check_resolve(&config),
    | Err(ConfigError::IncludeDenied { verdict, .. }) => {
      assert!(verdict == PathVerdict::Invalid || policy == IncludePathPolicy::InsideRoot, "refused as {verdict:?}")
    },
    | Err(
      ConfigError::Parse { .. }
      | ConfigError::WrongType { .. }
      | ConfigError::Include { .. }
      | ConfigError::IncludeCycle { .. }
      | ConfigError::IncludeBudgetExceeded { .. },
    ) => {},
    | Err(other) => panic!("unexpected load error: {other:?}"),
  }
});
