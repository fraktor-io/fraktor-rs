# Documentation policy

English | [日本語](documentation-policy.ja.md)

## Record design decisions

When a design decision settles, update the relevant specification or guide. Explain the rationale in two or three lines beside the rule. Do not create standalone append-only architecture decision records (ADRs) or an ADR index. Git history and pull requests preserve earlier discussions.

## Choose what to publish

From `website/docs/`, `website/scripts/build_site.py` copies only the home pages, `common/` for shared concepts, `user/` for users, `dev/` for contributors and `assets/` for static files. The repository’s top-level `docs/` directory stays outside the site.

See the [repository documentation map](https://github.com/fraktor-io/fraktor-rs/blob/main/docs/README.md) for contributor rules, verification baselines, and compatibility records. Link to the relevant guide when readers need the full procedure.

Keep discussion notes in `website/docs/wip/` and delete them once you incorporate the decisions into a specification or guide. The build skips this directory. Keep `exclude_docs = "wip/**"` in `website/zensical.toml` as a second safeguard.

## Update both languages

- Author the English page as `<name>.md` and the Japanese counterpart as `<name>.ja.md` in the same directory.
- Place a language switcher at the top of every page using GitHub-native relative links:
  - English pages: `English | [日本語](<name>.ja.md)`
  - Japanese pages: `[English](<name>.md) | 日本語`
- Link within one language. A Japanese page links `foo.ja.md` whenever it exists, and an English page never links a `*.ja.md` page. The language switcher to the page's own counterpart is the only exception. `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- md-links` checks this and that every relative link resolves to a tracked file, for every tracked Markdown file in the repository.
- `website/scripts/markdown_links.py` rewrites relative `.md` and `.ja.md` links during staging so the English site publishes at `/` and the Japanese site publishes at `/ja/`. Check link destinations in both languages after staging.
- When adding a new page, add its English entry to `nav` in `website/zensical.toml` and register its Japanese label in `JA_NAV_LABELS` inside `website/scripts/build_site.py`.

`makers crate-status-matrix` generates both languages of [Crate status matrix](../common/crate-status-matrix.md). Do not edit these pages. Run the command again to update the numbers.

## Check the output

Keep local paths and private identifiers out of published content. Run `scripts/check_public_hygiene.py` to check tracked files.

Follow [Development setup](development-setup.md) to build both languages and run `verify_site.py`. It checks for pages missing from `nav`, excluded paths, broken internal links and Cloudflare Pages limits (20,000 files, 25 MiB each). If you mounted generated API documentation with `--with-api`, pass `--check-api` to the verifier too.

## Related guides

- [Contributing to fraktor-rs](contributing.md)
- [Development setup](development-setup.md)
- [Testing and verification](testing-and-verification.md)
