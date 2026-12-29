// SPDX-License-Identifier: Apache-2.0

//! The documents that the target of an include stands for.

use fraktor_config_port::SourceSyntax;

/// The known extensions. A later one overrides the ones before it (`HOCON.md` "Include semantics: file formats and
/// extensions").
const EXTENSIONS: [(&str, SourceSyntax); 2] = [(".json", SourceSyntax::Json), (".conf", SourceSyntax::Conf)];

/// Returns the format that the extension of `target` names. Case matters, as it does in `config` v1.4.9.
fn syntax_from_extension(target: &str) -> Option<SourceSyntax> {
  EXTENSIONS.iter().find(|(extension, _)| target.ends_with(extension)).map(|(_, syntax)| *syntax)
}

/// Returns the paths to look for in the order in which they are parsed.
///
/// A target without a known extension is a basename, so `name.prod` stands for `name.prod.json` and `name.prod.conf`.
pub(crate) fn candidates(target: &str) -> Vec<(String, SourceSyntax)> {
  match syntax_from_extension(target) {
    | Some(syntax) => vec![(target.to_owned(), syntax)],
    | None => EXTENSIONS.iter().map(|(extension, syntax)| ([target, extension].concat(), *syntax)).collect(),
  }
}
