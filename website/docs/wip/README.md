# Work-in-progress notes (`website/docs/wip/`)

English | [日本語](README.ja.md)

This directory holds fluid, in-progress discussion notes and draft outlines for upcoming documentation work.

## Policy

1. **Excluded from Web output and search**: The build pipeline never stages `website/docs/wip/**`, and `website/zensical.toml` also sets `exclude_docs = "wip/**"`. Files here must never appear in generated HTML or search indexes.
2. **Temporary lifetime**: Once a discussion settles and its outcomes are reflected in the current published guides or specifications, delete the temporary note from `HEAD`. Git history remains the archive.
