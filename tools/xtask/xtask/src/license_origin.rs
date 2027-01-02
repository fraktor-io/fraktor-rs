// SPDX-License-Identifier: Apache-2.0
//! `xtask license-origin`: decides for `tools/license-headers` whether a Rust file may gain, lose
//! or keep an upstream notice (#4168). Standard input holds one question with its facts as JSON,
//! and standard output gets the verdict as a JSON string. The rules are
//! `check_domain::license_origin`.

use std::io::{stdin, stdout, Read, Write};

use check_domain::license_origin::{
  gain_verdict, keep_verdict, original_verdict, row_reserves, swap_verdict, Evidence, GainVerdict, Holder, KeepVerdict,
  Kept, ManifestRow, NoticeLine, Origin, OriginalVerdict, Provenance, Sources, SwapVerdict, Versions,
};
use serde::Deserialize;

const USAGE: &str = "usage: xtask license-origin < question.json";

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum HolderFact {
  Nobody,
  Lightbend,
  Shared,
  Other,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct LineFact {
  holder: HolderFact,
  stays:  bool,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "kebab-case")]
enum EvidenceFact {
  Nothing,
  GenericWords,
  EqualName,
  NamesPekko,
  Ledger,
  PortMarker,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct OriginFact {
  own:  EvidenceFact,
  root: EvidenceFact,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct VersionFacts {
  base: Option<OriginFact>,
  now:  OriginFact,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct RowFact {
  self_authored: bool,
  apache:        bool,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProvenanceFacts {
  origin:    OriginFact,
  row:       Option<RowFact>,
  lightbend: bool,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct KeptFacts {
  base: ProvenanceFacts,
  now:  ProvenanceFacts,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct SourceFacts {
  lightbend: bool,
  named:     bool,
  rendered:  bool,
}

#[derive(Deserialize)]
#[serde(tag = "question", rename_all = "kebab-case", deny_unknown_fields)]
enum Question {
  Row { row: RowFact },
  Gain { now: Vec<LineFact>, before: Vec<LineFact>, origin: Option<OriginFact> },
  Keep { before: Vec<LineFact>, now: Vec<LineFact>, versions: Option<KeptFacts> },
  Original { row: Option<RowFact>, before: Vec<LineFact>, versions: Option<VersionFacts> },
  Swap { before: Vec<LineFact>, now: Vec<LineFact>, sources: Option<SourceFacts> },
}

fn lines(facts: &[LineFact]) -> Vec<NoticeLine> {
  let holder = |fact| match fact {
    | HolderFact::Nobody => Holder::Nobody,
    | HolderFact::Lightbend => Holder::Lightbend,
    | HolderFact::Shared => Holder::Shared,
    | HolderFact::Other => Holder::Other,
  };
  facts.iter().map(|fact| NoticeLine { holder: holder(fact.holder), stays: fact.stays }).collect()
}

fn evidence(fact: EvidenceFact) -> Evidence {
  match fact {
    | EvidenceFact::Nothing => Evidence::Nothing,
    | EvidenceFact::GenericWords => Evidence::GenericWords,
    | EvidenceFact::EqualName => Evidence::EqualName,
    | EvidenceFact::NamesPekko => Evidence::NamesPekko,
    | EvidenceFact::Ledger => Evidence::Ledger,
    | EvidenceFact::PortMarker => Evidence::PortMarker,
  }
}

fn origin(fact: OriginFact) -> Origin {
  Origin { own: evidence(fact.own), root: evidence(fact.root) }
}

fn manifest_row(fact: RowFact) -> ManifestRow {
  ManifestRow { self_authored: fact.self_authored, apache: fact.apache }
}

fn provenance(facts: ProvenanceFacts) -> Provenance {
  Provenance { origin: origin(facts.origin), row: facts.row.map(manifest_row), lightbend: facts.lightbend }
}

fn answer(question: &Question) -> &'static str {
  match question {
    | Question::Row { row } => {
      if row_reserves(manifest_row(*row)) {
        "reserved"
      } else {
        "free"
      }
    },
    | Question::Gain { now, before, origin: read } => {
      match gain_verdict(&lines(now), &lines(before), read.map(origin)) {
        | GainVerdict::Accepted => "accepted",
        | GainVerdict::Unproven => "unproven",
        | GainVerdict::ReadOrigin => "read-origin",
      }
    },
    | Question::Keep { before, now, versions } => {
      let read = versions.map(|read| Kept { base: provenance(read.base), now: provenance(read.now) });
      match keep_verdict(&lines(before), &lines(now), read) {
        | KeepVerdict::Accepted => "accepted",
        | KeepVerdict::EvidenceLost => "evidence-lost",
        | KeepVerdict::SourceLost => "source-lost",
        | KeepVerdict::ReadProvenance => "read-provenance",
      }
    },
    | Question::Original { row, before, versions } => {
      let read = versions.map(|read| Versions { base: read.base.map(origin), now: origin(read.now) });
      match original_verdict(row.map(manifest_row), &lines(before), read) {
        | OriginalVerdict::Accepted => "accepted",
        | OriginalVerdict::ReservedRow => "reserved-row",
        | OriginalVerdict::OtherHolder => "other-holder",
        | OriginalVerdict::TiedToPekko => "tied-to-pekko",
        | OriginalVerdict::ReadOrigin => "read-origin",
      }
    },
    | Question::Swap { before, now, sources } => {
      let read =
        sources.map(|read| Sources { lightbend: read.lightbend, named: read.named, rendered: read.rendered });
      match swap_verdict(&lines(before), &lines(now), read) {
        | SwapVerdict::Accepted => "accepted",
        | SwapVerdict::NoLightbendBefore => "no-lightbend-before",
        | SwapVerdict::NoAsfNotice => "no-asf-notice",
        | SwapVerdict::OtherNoticeLost => "other-notice-lost",
        | SwapVerdict::ReadSources => "read-sources",
        | SwapVerdict::LightbendSource => "lightbend-source",
        | SwapVerdict::NoNamedSource => "no-named-source",
        | SwapVerdict::OtherSource => "other-source",
      }
    },
  }
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  if !args.is_empty() {
    return Err(USAGE.into());
  }
  let mut input = String::new();
  stdin().read_to_string(&mut input).map_err(|e| format!("license-origin: cannot read the question: {e}"))?;
  let question: Question =
    serde_json::from_str(&input).map_err(|e| format!("license-origin: malformed question: {e}"))?;
  writeln!(stdout(), "\"{}\"", answer(&question)).map_err(|e| format!("license-origin: cannot write the verdict: {e}"))
}
