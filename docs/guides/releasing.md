# Release Policy

English | [日本語](releasing.ja.md)

This guide describes how `fraktor-rs` versions, tags, and publishes product releases. No product release has been made yet; the only GitHub release in this repository is a tool mirror (see [Tool mirrors](#tool-mirrors)).

## Versioning

- Versions follow [Semantic Versioning](https://semver.org/) (`MAJOR.MINOR.PATCH`). While the major version is `0` (before `1.0`), a minor release may include breaking API changes.
- Each product release is tagged `vX.Y.Z` on `main`. Product release tags do not use a pre-release suffix; only [nightly pre-releases](#nightly-pre-releases) do.
- All library crates share one version. A breaking change before `1.0` raises the minor version (`0.1.0` to `0.2.0`), not the major version.

## Release switches

Two values, hardcoded in the workflows, decide what a release does.

| Switch | Workflow | Current value | When `'true'` |
|---|---|---|---|
| `PUSH_RELEASE_TAG` | [`lib-bump-version.yml`](../../.github/workflows/lib-bump-version.yml) and [`lib-release.yml`](../../.github/workflows/lib-release.yml) | `'true'` | Tags a squash-merged version bump, packages the crates, seals their SHA-256 manifest, and creates the GitHub Release |
| `PUBLISH_CRATES_IO` | [`lib-release.yml`](../../.github/workflows/lib-release.yml) | `'false'` | Also runs `publish` (OIDC token and crates.io upload), `confirm`, and `docs-deploy` |

While `PUBLISH_CRATES_IO` is `'false'`, those three jobs are skipped and the GitHub Release needs only the `package` job. While it is `'true'`, the GitHub Release also needs `confirm` to succeed. Changing it to `'true'` requires explicit approval, because a crates.io upload cannot be undone.

## Making a `0.x` release

Before the first release:

- Set `version` in `[workspace.package]` to `0.0.0`, make every library crate inherit it with `version.workspace = true`, and set every internal entry in `[workspace.dependencies]` to the same version. Until then `Lib Bump Version` refuses to open a version bump, and pushes to `main` create no tag.
- Check that the repository variable `MERGE_LINE_APP_ID` and the secret `MERGE_LINE_APP_PRIVATE_KEY` name the GitHub App of this repository, with `contents: write` and `pull-requests: write`. `Lib Bump Version` pushes the release branch and the tag with tokens of that App. A tag pushed with the default `GITHUB_TOKEN` would not start `Lib Release`.

For each release:

1. Run `Lib Bump Version` on `main` with the target version, for example `0.1.0`. It opens a pull request from `release/v0.1.0` that changes only the root `Cargo.toml`, the root `Cargo.lock`, and the `Cargo.lock` of every standalone workspace (such as `fuzz` and `benchmarks/*`) that records a crate from `crates/`. `release-gate.py update-lockfiles` finds and rewrites those lockfiles, and `release-gate.py verify-bump` refuses any other change and any lockfile left at the old version. The tag check repeats this on the merged commit.
2. Squash-merge the pull request. The push to `main` verifies the merged commit and pushes the tag `v0.1.0` on it, also when the merge queue lands other pull requests in the same push. Do not queue two release pull requests together: a push with more than one release fails without a tag.
3. The tag starts `Lib Release`, which packages the crates and creates the GitHub Release with `release-manifest.json` and notes that `xtask release-notes` sorts by Conventional Commits type, from the commits since the previous `vX.Y.Z` tag. Every `v0.*.*` release is marked as a pre-release on GitHub; `v1.0.0` and later are not.
4. Edit the generated notes to meet the policy below.

To resume a failed release, run `Lib Release` on `main` with the existing tag.

While `PUBLISH_CRATES_IO` is `'false'`, the crates are packaged without `Cargo.lock`, because Cargo cannot resolve unpublished internal crates on crates.io. The digests in such a manifest identify the archives of that run and are not checksums of a crates.io upload.

## Nightly pre-releases

[`nightly-release.yml`](../../.github/workflows/nightly-release.yml) runs at 00:00 and 12:00 UTC, and on demand. It creates the GitHub pre-release `v<workspace version>-nightly.<YYYYMMDD>-<HH>`, for example `v0.1.0-nightly.20261227-12`, on the newest commit of `main`. Its notes cover the commits since the newest milestone or nightly tag.

- A manual run is a dry run unless `dry_run` is `false`. It plans the tag, uploads the notes as the artifact `nightly-release-notes`, and creates neither a tag nor a GitHub Release. It works on every branch: `gh workflow run nightly-release.yml --ref <branch> -f dry_run=true`. GitHub accepts a manual run only for a workflow file that is already on `main`.
- Only a run on `main` creates a release: a scheduled one, or `gh workflow run nightly-release.yml --ref main -f dry_run=false`.
- A run does nothing when `main` has no commit since that tag.
- A run does nothing, with a warning, while `[workspace.package]` has no `version` or its `version` is `0.0.0`.
- A nightly changes no file, opens no pull request, packages no crate, and never reaches crates.io. `Lib Release` ignores every tag that contains `-`.
- The version in the tag is the current workspace version, so `v0.1.0-nightly.*` tags cut after `v0.1.0` contain later commits than `v0.1.0`, although Semantic Versioning sorts them before it.

## Release notes

Each product release has a GitHub Release. This policy does not cover the generated notes of nightly pre-releases. The notes of a product release must:

- summarize the user-visible changes and the upgrade impact, including any breaking changes;
- list every fixed vulnerability with its GHSA or CVE ID;
- not be a raw `git log`.

Report new vulnerabilities through the [security policy](../../SECURITY.md) instead of public issues or pull requests.

## Tool mirrors

GitHub Releases and Git tags hold product releases and their nightly pre-releases only. Mirrors of tools that CI uses live in GitHub Packages, for example [`ghcr.io/fraktor-io/aeneas-mirror`](https://github.com/orgs/fraktor-io/packages/container/package/aeneas-mirror). See [Updating Aeneas](../design/lean-pilot.md#updating-aeneas).

## Current status

No product release has been made yet. The crates are not on crates.io, and `0.x` releases stay on GitHub only while `PUBLISH_CRATES_IO` is `'false'`. The policy above applies to the first and subsequent releases.
