// SPDX-License-Identifier: Apache-2.0

//! Quint MBT replay of `config_include_sandbox_contract.qnt` against `FsIncludeResolver` on real directories with a
//! real symbolic link (#1022).
//!
//! Each walk gets directories of its own. A document has the name of its directory as its text, and every directory has
//! a document `mark.conf`, which tells where the names that a document includes are looked up.

use fraktor_config_adaptor_std::FsIncludeResolver;
use fraktor_config_kernel::value::ConfigValue;
use fraktor_config_port::IncludeOutcome;

use crate::{
  include,
  mbt_support_test::{cached, list, member, run_mbt, Walks, SAMPLES},
  Tree,
};

const SPEC: &str = "specs/interface/config_include_sandbox_contract.qnt";

const fn walks(step: &'static str) -> Walks {
  Walks { main: "config_include_sandbox_contract", step }
}

/// The first include whose answer differs.
#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  target: String,
  expected: String,
  actual: String,
}

fn tag(value: &ConfigValue) -> &str {
  let ConfigValue::String(tag, _) = member(value, "tag") else { panic!("no tag in {value:?}") };
  tag
}

/// The path of a directory of the spec from the root.
fn path_of(directory: &str) -> &'static str {
  match directory {
    | "Root" => ".",
    | "Below" => "below",
    | "Outside" => "../outside",
    | other => panic!("unknown directory `{other}`"),
  }
}

/// The directories of one walk.
fn tree_of(name: &str, state: &ConfigValue) -> Tree {
  let mut files = Vec::new();
  for pair in list(member(state, "documents"), "#map") {
    let ConfigValue::List(pair, _) = pair else { panic!("expected a pair, got {pair:?}") };
    let (owner, directory) = (tag(&pair[0]), path_of(tag(&pair[0])));
    files.push((format!("root/{directory}/mark.conf"), owner));
    for format in ["json", "conf"] {
      match tag(member(&pair[1], format)) {
        | "Absent" => {},
        | "Readable" => files.push((format!("root/{directory}/doc.{format}"), owner)),
        // A directory in the place of a document.
        | "Broken" => files.push((format!("root/{directory}/doc.{format}/file"), "")),
        | other => panic!("unknown document `{other}`"),
      }
    }
  }
  let tree = Tree::new(name, &files.iter().map(|(file, text)| (file.as_str(), *text)).collect::<Vec<_>>());
  let link = member(state, "link");
  let directory = path_of(tag(member(link, "value")));
  match tag(link) {
    | "ToDirectory" => tree.link("root/link", directory),
    | "ToDocument" => tree.link("root/link.conf", &format!("{directory}/doc.conf")),
    | other => panic!("unknown link `{other}`"),
  }
  tree
}

fn target_of(state: &ConfigValue) -> String {
  let request = member(state, "request");
  let path = match tag(member(request, "place")) {
    | "InRoot" => "doc",
    | "InBelow" => "below/doc",
    | "Climbing" => "../outside/doc",
    | "Roundabout" => "below/../doc",
    | "ThroughLink" if tag(member(state, "link")) == "ToDirectory" => "link/doc",
    | "ThroughLink" => "link",
    | other => panic!("unknown place `{other}`"),
  };
  let extension = member(request, "extension");
  match tag(extension) {
    | "NoExtension" => path.to_owned(),
    | _ => format!("{path}.{}", tag(member(extension, "value")).to_lowercase()),
  }
}

fn expected_answer(state: &ConfigValue) -> String {
  let answer = member(state, "answer");
  if tag(answer) != "Found" {
    return tag(answer).to_owned();
  }
  let sources = list(answer, "value").iter();
  let sources = sources.map(|source| ["format", "owner", "beside"].map(|field| tag(member(source, field))).join(" "));
  format!("Found({})", sources.collect::<Vec<_>>().join(", "))
}

/// The text of the mark that the document `origin` would include.
fn mark_beside(resolver: &FsIncludeResolver, origin: &str) -> String {
  let directory = origin.rfind('/').map_or("", |slash| &origin[..=slash]);
  match include(resolver, &format!("{directory}mark")) {
    | Ok(IncludeOutcome::Found(marks)) => marks[0].text().to_owned(),
    | other => panic!("no mark beside `{origin}`: {other:?}"),
  }
}

fn actual_answer(resolver: &FsIncludeResolver, target: &str) -> String {
  match include(resolver, target) {
    | Ok(IncludeOutcome::Found(sources)) => {
      let beside = |origin| mark_beside(resolver, origin);
      let sources = sources.iter().map(|it| format!("{:?} {} {}", it.syntax(), it.text(), beside(it.origin())));
      format!("Found({})", sources.collect::<Vec<_>>().join(", "))
    },
    | Ok(IncludeOutcome::Missing) => "Missing".to_owned(),
    | Err(error) if error.reason().contains("outside of the root") => "OutsideRoot".to_owned(),
    | Err(_) => "CannotBeRead".to_owned(),
  }
}

/// Returns the number of includes that were compared.
fn replay(step: &str, traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  let mut includes = 0;
  for (walk, trace) in traces.iter().enumerate() {
    let states = list(trace, "states");
    let first = member(&states[0], "state");
    let tree = tree_of(&format!("{step}-{walk}"), first);
    let opt_in = matches!(member(first, "optIn"), ConfigValue::Bool(true, _));
    let resolver = if opt_in { tree.resolver().allow_outside_root() } else { tree.resolver() };
    for state in states[1..].iter().map(|state| member(state, "state")) {
      let target = target_of(state);
      let (expected, actual) = (expected_answer(state), actual_answer(&resolver, &target));
      if expected != actual {
        return Err(Mismatch { target, expected, actual });
      }
      includes += 1;
    }
  }
  Ok(includes)
}

fn assert_every_include_was_compared(includes: Result<usize, Mismatch>) {
  assert_eq!(includes, Ok(SAMPLES * 8), "each of the 8 steps of a walk is one include");
}

fn assert_the_link_leads_out(mismatch: &Mismatch) {
  assert!(mismatch.target.starts_with("link"), "{mismatch:?}");
  assert!(mismatch.expected.starts_with("Found(") && mismatch.expected.contains(" Outside "), "{mismatch:?}");
  assert_eq!(mismatch.actual, "OutsideRoot", "{mismatch:?}");
}

fn assert_the_opt_in_is_missed(mismatch: &Mismatch) {
  assert!(mismatch.target.starts_with("../outside/doc"), "{mismatch:?}");
  assert_eq!(mismatch.expected, "OutsideRoot", "{mismatch:?}");
  assert!(mismatch.actual.starts_with("Found(") && mismatch.actual.contains(" Outside Outside"), "{mismatch:?}");
}

#[test]
fn cached_walks_match() {
  assert_every_include_was_compared(replay("cached", &cached(&walks("step"))));
}

#[test]
fn cached_walks_of_each_mutant_are_rejected() {
  let rejected =
    |mutant: &'static str| replay(mutant, &cached(&walks(mutant))).expect_err("the walks of a mutant must diverge");
  assert_the_link_leads_out(&rejected("mutantStepLexicalOnly"));
  assert_the_opt_in_is_missed(&rejected("mutantStepOptInIgnored"));
}

/// Replays the walks that `quint` generates, or the cached ones in the CI job without `quint`.
fn generated(step: &'static str, test: &str) -> Result<usize, Mismatch> {
  let test = format!("config_include_sandbox_mbt_test::{test}");
  run_mbt(SPEC, &walks(step), &test, |traces| replay(&format!("generated-{step}"), traces))
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn sandbox_matches_quint_spec() {
  assert_every_include_was_compared(generated("step", "sandbox_matches_quint_spec"));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn sandbox_rejects_judging_the_text_of_a_path_only() {
  let includes = generated("mutantStepLexicalOnly", "sandbox_rejects_judging_the_text_of_a_path_only");
  assert_the_link_leads_out(&includes.expect_err("a link that leads out of the root must diverge"));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn sandbox_rejects_ignoring_the_opt_in() {
  let includes = generated("mutantStepOptInIgnored", "sandbox_rejects_ignoring_the_opt_in");
  assert_the_opt_in_is_missed(&includes.expect_err("a refusal in spite of the opt-in must diverge"));
}
