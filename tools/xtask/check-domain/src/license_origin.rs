// SPDX-License-Identifier: Apache-2.0
//! Decisions of `tools/license-headers` about an upstream notice: which Rust file may gain a
//! Lightbend line, which one may lose it, and what one that keeps it has to keep as well (#4168).
//! The Python callers read the files and say what each notice line, file and manifest row shows;
//! every rule is here.

/// Whom a line of a notice names as copyright holder.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Holder {
  Nobody,
  /// Lightbend, or Typesafe as it was called before, and nobody else.
  Lightbend,
  /// Lightbend together with words that may name somebody else.
  Shared,
  Other,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct NoticeLine {
  pub holder: Holder,
  /// The changed notice has the line too, or it is part of the license text that every notice has.
  pub stays:  bool,
}

/// The strongest thing that ties a file to Pekko.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Evidence {
  Nothing,
  /// Words of a port, such as "upstream" or "original", that do not say of what.
  GenericWords,
  /// An upstream file or type only has the same name.
  EqualName,
  NamesPekko,
  /// `ledger/nodes.yaml` records the upstream file.
  Ledger,
  /// A port marker, `Ported from`, `Port of` or `Mirrors` that names Pekko.
  PortMarker,
}

/// What one version of a file shows, with the module root of the same tree.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Origin {
  pub own:  Evidence,
  /// `Nothing` for a file without a module root, and for a unit test, which inherits nothing.
  pub root: Evidence,
}

/// The versions of a file that a change is judged by. The tool sees no base commit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Versions {
  pub base: Option<Origin>,
  pub now:  Origin,
}

/// The row of a file in the frozen origin manifest.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ManifestRow {
  /// The row found no trace of Pekko.
  pub self_authored: bool,
  /// The row settled on `Apache-2.0`.
  pub apache:        bool,
}

/// What the upstream files of a file show.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Sources {
  /// An upstream file that some version may come from is not under the ASF notice alone.
  pub lightbend: bool,
  /// The current version names an upstream file.
  pub named:     bool,
  /// The new notice is the one of the named upstream files.
  pub rendered:  bool,
}

/// What one version of a file brings to a later change of its Lightbend notice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Provenance {
  pub origin:    Origin,
  pub row:       Option<ManifestRow>,
  /// An upstream file that the version may come from is not under the ASF notice alone.
  pub lightbend: bool,
}

/// The two versions of a file that keeps its Lightbend notice.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Kept {
  pub base: Provenance,
  pub now:  Provenance,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GainVerdict {
  Accepted,
  /// The change adds a Lightbend notice, and nothing ties the file to Pekko for certain.
  Unproven,
  /// The answer depends on the origin, which the caller has not read yet.
  ReadOrigin,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum OriginalVerdict {
  Accepted,
  ReservedRow,
  /// The notice is not one of Lightbend alone.
  OtherHolder,
  TiedToPekko,
  ReadOrigin,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SwapVerdict {
  Accepted,
  NoLightbendBefore,
  /// The new notice names Lightbend too, or there is none.
  NoAsfNotice,
  OtherNoticeLost,
  /// The answer depends on the upstream files, which the caller has not read yet.
  ReadSources,
  LightbendSource,
  NoNamedSource,
  OtherSource,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeepVerdict {
  Accepted,
  /// Less ties the file to Pekko than before.
  EvidenceLost,
  /// No upstream file under a Lightbend copyright is left that the file may come from.
  SourceLost,
  /// The answer depends on the provenance, which the caller has not read yet.
  ReadProvenance,
}

/// What a whole notice shows.
struct Summary {
  lightbend:  bool,
  other:      bool,
  other_lost: bool,
}

fn names_lightbend(holder: Holder) -> bool {
  matches!(holder, Holder::Lightbend | Holder::Shared)
}

fn names_other(holder: Holder) -> bool {
  matches!(holder, Holder::Shared | Holder::Other)
}

/// Whether the change loses a line that is not one of Lightbend alone.
fn is_other_loss(line: NoticeLine) -> bool {
  !line.stays && !matches!(line.holder, Holder::Lightbend)
}

fn summary(lines: &[NoticeLine]) -> Summary {
  let mut lightbend = false;
  let mut other = false;
  let mut other_lost = false;
  let mut index = 0;
  while index < lines.len() {
    let line = lines[index];
    lightbend |= names_lightbend(line.holder);
    other |= names_other(line.holder);
    other_lost |= is_other_loss(line);
    index += 1;
  }
  Summary { lightbend, other, other_lost }
}

/// Whether the file, or a module root that was ported for certain, gives any reason to keep a
/// notice.
fn is_tied(origin: Origin) -> bool {
  !matches!(origin.own, Evidence::Nothing) || matches!(origin.root, Evidence::PortMarker)
}

/// Whether the file may carry a Lightbend notice. Generic words and equal names are only guesses.
fn is_proven(origin: Origin) -> bool {
  matches!(origin.own, Evidence::NamesPekko | Evidence::Ledger | Evidence::PortMarker)
    || matches!(origin.root, Evidence::PortMarker)
}

/// Whether the manifest keeps a file from becoming an original one.
pub fn row_reserves(row: ManifestRow) -> bool {
  !(row.self_authored && row.apache)
}

fn is_reserved(row: Option<ManifestRow>) -> bool {
  match row {
    | None => false,
    | Some(row) => row_reserves(row),
  }
}

/// Whether `original_verdict` refuses the version because of its evidence or its row.
fn is_held(version: Provenance) -> bool {
  is_tied(version.origin) || is_reserved(version.row)
}

/// Decides whether a file that has a Lightbend notice before and after a change may have the new
/// provenance. The next change is judged by this one as its base. So whatever keeps the notice has
/// to stay as long as the notice does.
pub fn keep_verdict(before: &[NoticeLine], now: &[NoticeLine], versions: Option<Kept>) -> KeepVerdict {
  if !summary(before).lightbend || !summary(now).lightbend {
    return KeepVerdict::Accepted;
  }
  match versions {
    | None => KeepVerdict::ReadProvenance,
    | Some(Kept { base, now }) => {
      if (is_proven(base.origin) && !is_proven(now.origin)) || (is_held(base) && !is_held(now)) {
        KeepVerdict::EvidenceLost
      } else if base.lightbend && !now.lightbend {
        KeepVerdict::SourceLost
      } else {
        KeepVerdict::Accepted
      }
    },
  }
}

/// Decides whether a file may have the notice `now`. `before` has the lines of all its
/// predecessors.
pub fn gain_verdict(now: &[NoticeLine], before: &[NoticeLine], origin: Option<Origin>) -> GainVerdict {
  if !summary(now).lightbend || summary(before).lightbend {
    return GainVerdict::Accepted;
  }
  match origin {
    | None => GainVerdict::ReadOrigin,
    | Some(origin) => {
      if is_proven(origin) {
        GainVerdict::Accepted
      } else {
        GainVerdict::Unproven
      }
    },
  }
}

/// Decides whether a file with reviewed evidence of being original may lose the notice `before`.
/// The default notice, which the tool once gave to every file (#3532), follows the same rule as
/// one of other years.
pub fn original_verdict(
  row: Option<ManifestRow>,
  before: &[NoticeLine],
  versions: Option<Versions>,
) -> OriginalVerdict {
  if is_reserved(row) {
    return OriginalVerdict::ReservedRow;
  }
  let notice = summary(before);
  if !notice.lightbend || notice.other {
    return OriginalVerdict::OtherHolder;
  }
  match versions {
    | None => OriginalVerdict::ReadOrigin,
    | Some(versions) => {
      let was_tied = match versions.base {
        | None => false,
        | Some(base) => is_tied(base),
      };
      if was_tied || is_tied(versions.now) {
        OriginalVerdict::TiedToPekko
      } else {
        OriginalVerdict::Accepted
      }
    },
  }
}

/// Decides whether the notice `now` of an upstream file under the ASF alone may replace `before`.
pub fn swap_verdict(before: &[NoticeLine], now: &[NoticeLine], sources: Option<Sources>) -> SwapVerdict {
  let old = summary(before);
  if !old.lightbend {
    return SwapVerdict::NoLightbendBefore;
  }
  if now.is_empty() || summary(now).lightbend {
    return SwapVerdict::NoAsfNotice;
  }
  if old.other_lost {
    return SwapVerdict::OtherNoticeLost;
  }
  match sources {
    | None => SwapVerdict::ReadSources,
    | Some(sources) => {
      if sources.lightbend {
        SwapVerdict::LightbendSource
      } else if !sources.named {
        SwapVerdict::NoNamedSource
      } else if !sources.rendered {
        SwapVerdict::OtherSource
      } else {
        SwapVerdict::Accepted
      }
    },
  }
}
