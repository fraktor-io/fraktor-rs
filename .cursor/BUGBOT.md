# Bugbot Review Rules

Write all reviews in English. The authoritative repository rules live in `AGENTS.md` and `docs/guides/`.

## Language, Commits, and Documentation Convention

- Pull Request titles, bodies, headings, comments, and review thread replies must be 100% English.
- Commit messages must follow English Conventional Commits (`type(scope): subject`) with no AI signatures or `Co-Authored-By` trailers.
- Markdown documentation (`*.md`) must be written in English by default, with Japanese translations placed in `*.ja.md` counterparts.

## Clean-Room and GPL / OpenJDK Prohibition

Criteria: `docs/guides/porting-and-design.md` §9 and `docs/guides/coding-rules.md`.

- Flag as an "origin-check candidate" any sign that GPL, LGPL, or AGPL code (including OpenJDK under GPLv2 + Classpath Exception) was copied, or that Java source code was translated line-by-line preserving line order, variable names, or branch structure. Do not state infringement as a certainty; ask the author to cite Apache Pekko v2.0.0 (`file:line`), a reference that an exception in `docs/guides/porting-and-design.md` §9 permits for that crate, or public API documentation as the origin.
- Watch for these four indicators:
  1. JDK class names, method names, or internal field names absent from Apache Pekko v2.0.0 used directly as Rust type, function, or field names.
  2. Comments that read like translations of non-Pekko JDK implementation comments.
  3. `@author` tags, Oracle or Sun Microsystems copyright lines, or GPL / Classpath Exception license text.
  4. Comments citing JDK `.java` source paths or URLs.
- Do not flag JDK public API names called by Apache Pekko v2.0.0 when the upstream `file:line` citation is provided.
- In diffs that add dependencies or bump versions, inspect new direct and transitive entries in `Cargo.lock` and `package-lock.json` and flag any dependency licensed exclusively under GPL, LGPL, or AGPL (without an approved `OR` alternative). Allowed Cargo SPDX licenses are strictly the 6 licenses in `deny.toml` (`Apache-2.0`, `MIT`, `BSD-2-Clause`, `BSD-3-Clause`, `Unicode-3.0`, `MPL-2.0`).
- Do not flag dual/multi-licensed expressions offering an approved license (such as `MIT OR Apache-2.0 OR LGPL-2.1-or-later`) or unmodified `MPL-2.0` dependencies. Flag any `MPL-2.0` dependency modified via `patches/` (`patch-package`) or Cargo `[patch]`.
