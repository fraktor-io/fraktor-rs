# Release Policy

English | [日本語](releasing.ja.md)

This guide describes how `fraktor-rs` versions, tags, and publishes product releases. [Current status](#current-status) says where the library crates stand on crates.io.

## Versioning

- Versions follow [Semantic Versioning](https://semver.org/) (`MAJOR.MINOR.PATCH`). While the major version is `0` (before `1.0`), a minor release may include breaking API changes.
- Each product release is tagged `vX.Y.Z` on `main`. Product release tags do not use a pre-release suffix; only [nightly pre-releases](#nightly-pre-releases) do.
- All library crates share one version. A breaking change before `1.0` raises the minor version (`0.1.0` to `0.2.0`), not the major version.

## Release switches

Two values, hardcoded in the workflows, decide what a release does.

| Switch | Workflow | Current value | When `'true'` |
|---|---|---|---|
| `PUSH_RELEASE_TAG` | [`lib-bump-version.yml`](../../.github/workflows/lib-bump-version.yml) and [`lib-release.yml`](../../.github/workflows/lib-release.yml) | `'true'` | Tags a squash-merged version bump, packages the crates, seals their SHA-256 manifest, and creates the GitHub Release |
| `PUBLISH_CRATES_IO` | [`lib-release.yml`](../../.github/workflows/lib-release.yml) | `'true'` | Also runs `publish` (OIDC token and crates.io upload), `confirm`, and `docs-deploy` |

While `PUBLISH_CRATES_IO` is `'false'`, those three jobs are skipped and the GitHub Release needs only the `package` job. While it is `'true'`, the GitHub Release also needs `confirm` to succeed. A crates.io upload cannot be undone. A version can only be [yanked](https://doc.rust-lang.org/cargo/commands/cargo-yank.html). To stop uploads, set `PUBLISH_CRATES_IO` to `'false'` in a pull request.

## Making a `0.x` release

Before the first release:

- Set `version` in `[workspace.package]` to `0.0.0`, make every library crate inherit it with `version.workspace = true`, and set every internal entry in `[workspace.dependencies]` to the same version. Until then `Lib Bump Version` refuses to open a version bump, and pushes to `main` create no tag.
- Check that the repository variable `MERGE_LINE_APP_ID` and the secret `MERGE_LINE_APP_PRIVATE_KEY` name the GitHub App of this repository, with `contents: write` and `pull-requests: write`. `Lib Bump Version` pushes the release branch and the tag with tokens of that App. A tag pushed with the default `GITHUB_TOKEN` would not start `Lib Release`.

For each release:

1. Run `Lib Bump Version` on `main` with the target version, for example `0.1.0`. It opens a pull request from `release/v0.1.0` that changes only the root `Cargo.toml`, the root `Cargo.lock`, and the `Cargo.lock` of every standalone workspace (such as `fuzz` and `benchmarks/*`) that records a crate from `crates/`. `release-gate.py update-lockfiles` finds and rewrites those lockfiles, and `release-gate.py verify-bump` refuses any other change and any lockfile left at the old version. The tag check repeats this on the merged commit.
2. Squash-merge the pull request. The push to `main` verifies the merged commit and pushes the tag `v0.1.0` on it, also when the merge queue lands other pull requests in the same push. Do not queue two release pull requests together: a push with more than one release fails without a tag.
3. The tag starts `Lib Release`, which packages the crates, uploads them to crates.io (see [Publishing to crates.io](#publishing-to-cratesio)), and creates the GitHub Release with `release-manifest.json` and notes that `xtask release-notes` sorts by Conventional Commits type, from the commits since the previous `vX.Y.Z` tag. Every `v0.*.*` release is marked as a pre-release on GitHub; `v1.0.0` and later are not.
4. Edit the generated notes to meet the policy below.

If a release fails, see [Resuming a failed release](#resuming-a-failed-release).

## Publishing to crates.io

The `publish` job uses [Trusted Publishing](https://crates.io/docs/trusted-publishing). GitHub proves the identity of the run with an OIDC token, and crates.io exchanges it for a short-lived token. The repository stores no crates.io token.

A release uploads every library crate that crates.io accepts, in dependency order. `python3 .github/crates-io.py plan --format lines` prints them. A crate with `publish = false` stays out of the plan, but it still has the shared version and passes the packaging checks. At present these are `fraktor-cluster-domain`, `fraktor-cluster-sharding-domain`, and `fraktor-distributed-data-domain`, which have no runtime yet. The plan stops when a published crate depends on one of them.

### What the workflow guarantees

- `package` holds no credential. It seals the SHA-256 digest of every archive and of `Cargo.lock` in `release-manifest.json`.
- `publish` is the only job with `id-token: write` and the only one in the environment `release`. It runs the scripts of the release commit, not of `main`, so a fix of these scripts on `main` takes effect from the next version on. It packages each crate again, uploads it only if its digest is the sealed one, and moves on only when crates.io serves it with that checksum.
- crates.io ends a token after 30 minutes. The job gets its first token when it is about to upload the first missing crate. When a token is 15 minutes old, the job revokes it and gets a new one before the next upload, so a long release does not end at an expired token. If crates.io does not confirm a revocation within 4 attempts, the job gets no second token and stops. A last step revokes the remaining token, also after a failure or a cancellation. If crates.io refuses that as well, the run shows a warning, and the token ends by itself. A re-run cannot revoke that token and gets its own.
- `confirm` reads the checksum of every crate from the sparse index and from the API of crates.io, without a credential.

### Setting up Trusted Publishing

The environment `release` admits only the branch `main` and the tags `v*.*.*`. It has no required reviewers. The approval of a `0.x` release is the review of its version bump.

crates.io accepts a Trusted Publisher only for a crate that exists, and a token from Trusted Publishing cannot create a crate. Do this for every new crate before the first release that uploads it:

1. On `main`, before the next version bump, remove `publish = false` from the crate. The crates that it depends on must be on crates.io in the current version.
2. Create a crates.io API token with the scopes `publish-new` and `publish-update`, limited to `fraktor-*`, with a short expiry.
3. Publish the new crate by hand with `cargo publish --locked -p <crate>`. Publish several new crates in the order of the plan. crates.io allows 5 new crates at once, and then one every 10 minutes.
4. Revoke the API token.
5. In the settings of the crate on crates.io, add a Trusted Publisher: owner `fraktor-io`, repository `fraktor-rs`, workflow `lib-release.yml`, environment `release`.

Do not merge a version bump while a crate of the plan is missing on crates.io or has no Trusted Publisher. The release would stop at that crate, after it uploaded the crates before it.

### Resuming a failed release

Open the `Lib Release` run that the tag started, and choose **Re-run failed jobs**. This also applies when the 60 minutes of the upload are over, or when crates.io refused to revoke a token. The `publish` job skips every crate whose version is already on crates.io with the sealed checksum, and uploads the rest. The run keeps its sealed archives for 7 days. After that, choose **Re-run all jobs**. This packages the crates again, and the release stops if an archive differs from the one that crates.io already has.

A run of `Lib Release` on `main` with an existing tag can only finish a release whose crates are all on crates.io. crates.io records the commit of the run that uploads a crate, and the workflow accepts only the commit of the tag. If a crate is missing, such a run therefore stops before it uploads anything.

**Do not run `Lib Release` for the tag `v0.4.0`.** The crates of that version are published by hand, so crates.io has no Trusted Publishing record of them, and the run fails. The first version that the workflow publishes is the one after it.

### With uploads switched off

While `PUBLISH_CRATES_IO` is `'false'`, the crates are packaged without `Cargo.lock`, because Cargo cannot resolve internal crates of a version that is not on crates.io. The digests in such a manifest identify the archives of that run and are not checksums of a crates.io upload.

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

`v0.1.0` to `v0.3.0` are GitHub Releases only. The first version on crates.io is `0.4.0`, whose crates are published by hand, because Trusted Publishing needs crates that exist. `Lib Release` publishes every later version.
