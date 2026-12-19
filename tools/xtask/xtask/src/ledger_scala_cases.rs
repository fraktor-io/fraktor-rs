// SPDX-License-Identifier: Apache-2.0
//! `xtask ledger-scala-cases`: the ScalaTest cases of a Pekko Scala original, as the ledger
//! counts them, and what each of its lines declares.
//!
//! `read <file> [--require-heading] [--steps-per-character N]` prints `{"headings": [heading, ...],
//! "cases": [[heading index or null, name], ...], "unreadable": null}`, each heading once, or
//! `{"headings": null, "cases": null, "unreadable": "<reason>"}` for a file the reader cannot
//! account for in full. `lines <file> [--steps-per-character N]` prints `{"lines":
//! [{"closes_first": <n>, "kind": "plain" | "heading" | "case", "terms": [...], "keyword": "must" |
//! "should", "name": <case>, "binding": [name, value or null] or null, "depth_change": <n>}, ...],
//! "unread": "<reason>" or null}`, the lines read in order up to the first one that cannot be read.
//! `declarations <file> [--steps-per-character N]` prints the declarations on each line, `{"lines":
//! [<count> | "exceeded", ...], "unreadable": null}`. Both read within a bound of `N` character
//! examinations per character (8, the ledger's bound, when not given).

use std::{fs, path::Path};

use ledger_scala_cases_domain::{
  declaration_lines, line_verdicts, read_scala_cases, LineDeclarations, LineKind, LineVerdict, Lines, ScalaCases,
  StepsPerCharacter,
};
use serde_json::{json, Value};

const USAGE: &str = "usage: xtask ledger-scala-cases read <file> [--require-heading] [--steps-per-character \
                     N]\n       xtask ledger-scala-cases lines <file> [--steps-per-character N]\n       xtask \
                     ledger-scala-cases declarations <file> [--steps-per-character N]";

pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  let Some((command, rest)) = args.split_first() else {
    return Err(USAGE.to_owned());
  };
  let Some((file, options)) = rest.split_first() else {
    return Err(USAGE.to_owned());
  };
  let (mut require_heading, mut bound, mut options) = (false, StepsPerCharacter::LEDGER, options.iter());
  while let Some(option) = options.next() {
    match option.as_str() {
      | "--require-heading" if command == "read" => require_heading = true,
      | "--steps-per-character" => {
        let steps = options.next().ok_or_else(|| USAGE.to_owned())?;
        bound = steps
          .parse()
          .ok()
          .and_then(StepsPerCharacter::new)
          .ok_or_else(|| format!("--steps-per-character takes a positive whole number, not {steps}"))?;
      },
      | _ => return Err(USAGE.to_owned()),
    }
  }
  if command == "read" {
    println!("{}", cases_json(read_file(Path::new(file), require_heading, bound)));
    return Ok(());
  }
  let text = source(Path::new(file));
  match command.as_str() {
    | "lines" => println!("{}", lines_json(text.map(|text| line_verdicts(&text, bound)))),
    | "declarations" => println!("{}", to_json(text.and_then(|text| declaration_lines(&text, bound)))),
    | _ => return Err(USAGE.to_owned()),
  }
  Ok(())
}

fn to_json(read: Result<Vec<LineDeclarations>, String>) -> Value {
  match read {
    | Ok(lines) => {
      let lines: Vec<Value> = lines
        .into_iter()
        .map(|line| match line {
          | LineDeclarations::Counted(count) => json!(count),
          | LineDeclarations::Exceeded => json!("exceeded"),
        })
        .collect();
      json!({ "lines": lines, "unreadable": null })
    },
    | Err(reason) => json!({ "lines": null, "unreadable": reason }),
  }
}

fn verdict_json(verdict: &LineVerdict) -> Value {
  let (kind, terms, keyword, name) = match &verdict.kind {
    | LineKind::Plain => ("plain", None, None, None),
    | LineKind::Heading { terms, keyword } => ("heading", Some(terms), Some(*keyword), None),
    | LineKind::Case { name } => ("case", None, None, Some(name)),
  };
  json!({
    "closes_first": verdict.closes_first,
    "kind": kind,
    "terms": terms,
    "keyword": keyword,
    "name": name,
    "binding": verdict.binding.as_ref().map(|(name, value)| json!([name, value])),
    "depth_change": verdict.depth_change,
  })
}

fn lines_json(read: Result<Lines, String>) -> Value {
  match read {
    | Ok(lines) => json!({
      "lines": lines.verdicts.iter().map(verdict_json).collect::<Vec<_>>(),
      "unread": lines.unread,
    }),
    | Err(reason) => json!({ "lines": [], "unread": reason }),
  }
}

/// The text of `path` with `\r\n` and `\r` turned into `\n`, as Python's `read_text` gives it.
fn source(path: &Path) -> Result<String, String> {
  fs::read_to_string(path)
    .map(|text| text.replace("\r\n", "\n").replace('\r', "\n"))
    .map_err(|e| format!("the file cannot be read: {e}"))
}

/// The cases of the original at `path`; only a `.scala` file is read.
fn read_file(path: &Path, require_heading: bool, bound: StepsPerCharacter) -> ScalaCases {
  if path.extension().and_then(|e| e.to_str()) != Some("scala") {
    return ScalaCases::Unreadable("not a Scala file".to_owned());
  }
  match source(path) {
    | Ok(text) => read_scala_cases(&text, require_heading, bound),
    | Err(reason) => ScalaCases::Unreadable(reason),
  }
}

fn cases_json(read: ScalaCases) -> Value {
  match read {
    | ScalaCases::Read(read) => {
      let cases: Vec<Value> = read.cases.iter().map(|(heading, name)| json!([heading, name])).collect();
      json!({ "headings": read.headings, "cases": cases, "unreadable": null })
    },
    | ScalaCases::Unreadable(reason) => json!({ "headings": null, "cases": null, "unreadable": reason }),
  }
}
