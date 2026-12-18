// SPDX-License-Identifier: Apache-2.0
use md_links_domain::{verdict, Lang, Link, Target, Verdict};

const LANGS: [Lang; 2] = [Lang::En, Lang::Ja];
const TARGETS: [Target; 3] = [Target::Other, Target::Markdown(Lang::En), Target::Markdown(Lang::Ja)];

fn link(source: Lang, target: Target, tracked: bool, ja_sibling: bool, counterpart: bool) -> Link {
  Link { source, target, tracked, ja_sibling, counterpart }
}

#[test]
fn rejects_only_broken_and_cross_language_links() {
  for source in LANGS {
    for target in TARGETS {
      for bits in 0..8 {
        let (tracked, ja_sibling, counterpart) = (bits & 1 == 1, bits & 2 == 2, bits & 4 == 4);
        let expected = match () {
          | () if !tracked => Verdict::Missing,
          | () if counterpart => Verdict::Valid,
          | () if source == Lang::Ja && target == Target::Markdown(Lang::En) && ja_sibling => Verdict::JaToEn,
          | () if source == Lang::En && target == Target::Markdown(Lang::Ja) => Verdict::EnToJa,
          | () => Verdict::Valid,
        };
        assert_eq!(verdict(link(source, target, tracked, ja_sibling, counterpart)), expected);
      }
    }
  }
}

#[test]
fn language_switchers_pass() {
  assert_eq!(verdict(link(Lang::Ja, Target::Markdown(Lang::En), true, true, true)), Verdict::Valid);
  assert_eq!(verdict(link(Lang::En, Target::Markdown(Lang::Ja), true, false, true)), Verdict::Valid);
}

#[test]
fn cross_language_links_fail() {
  assert_eq!(verdict(link(Lang::Ja, Target::Markdown(Lang::En), true, true, false)), Verdict::JaToEn);
  assert_eq!(verdict(link(Lang::En, Target::Markdown(Lang::Ja), true, false, false)), Verdict::EnToJa);
  assert_eq!(verdict(link(Lang::En, Target::Markdown(Lang::En), false, false, false)), Verdict::Missing);
}

#[test]
fn single_language_targets_pass() {
  assert_eq!(verdict(link(Lang::Ja, Target::Markdown(Lang::En), true, false, false)), Verdict::Valid);
}

#[test]
fn codes_match_the_quint_spec() {
  let codes = [Verdict::Valid, Verdict::Missing, Verdict::JaToEn, Verdict::EnToJa].map(Verdict::code);
  assert_eq!(codes, ["valid", "missing", "ja-to-en", "en-to-ja"]);
}
