# リリース方針

[English](releasing.md) | 日本語

このガイドでは、`fraktor-rs` の製品リリースのバージョン、タグ、公開の方法を説明します。製品のリリースはまだありません。このリポジトリの GitHub リリースは現在、ツールのミラーだけです（[ツールミラー](#ツールミラー)参照）。

## バージョン

- バージョンは [セマンティックバージョニング](https://semver.org/)（`MAJOR.MINOR.PATCH`）に従います。メジャーバージョンが `0` の間（`1.0` より前）は、マイナーバージョンのリリースに破壊的な API 変更を含めることがあります。
- 各製品リリースには `main` 上で `vX.Y.Z` のタグを付けます。製品リリースのタグにプレリリースの接尾辞は付けません。接尾辞を付けるのは[ナイトリーのプレリリース](#ナイトリーのプレリリース)だけです。
- すべてのライブラリクレートは同じバージョンを使います。`1.0` より前の破壊的変更では、メジャーバージョンではなくマイナーバージョンを上げます（`0.1.0` から `0.2.0`）。

## リリースのスイッチ

リリースで何を行うかは、ワークフローに直接書いた 2 つの値で決まります。

| スイッチ | ワークフロー | 現在の値 | `'true'` のときの動作 |
|---|---|---|---|
| `PUSH_RELEASE_TAG` | [`lib-bump-version.yml`](../../.github/workflows/lib-bump-version.yml) と [`lib-release.yml`](../../.github/workflows/lib-release.yml) | `'true'` | squash マージされたバージョン更新にタグを付け、クレートをパッケージ化し、SHA-256 マニフェストを封緘して、GitHub Release を作る |
| `PUBLISH_CRATES_IO` | [`lib-release.yml`](../../.github/workflows/lib-release.yml) | `'false'` | さらに `publish`（OIDC トークンの取得と crates.io への公開）、`confirm`、`docs-deploy` を実行する |

`PUBLISH_CRATES_IO` が `'false'` の間は、この 3 つのジョブをスキップし、GitHub Release は `package` ジョブの成功だけを条件に作ります。`'true'` のときは、`confirm` の成功も条件になります。crates.io への公開は取り消せないため、`'true'` への変更には明示的な承認が必要です。

## `0.x` リリースの手順

最初のリリースの前に、次の準備をします。

- `[workspace.package]` の `version` を `0.0.0` にし、すべてのライブラリクレートが `version.workspace = true` で引き継ぐようにして、`[workspace.dependencies]` の内部クレートも同じバージョンにそろえます。それまでは、`Lib Bump Version` がバージョン更新の作成を拒否し、`main` への push でもタグは作られません。
- リポジトリの変数 `MERGE_LINE_APP_ID` とシークレット `MERGE_LINE_APP_PRIVATE_KEY` に、このリポジトリの GitHub App（`contents: write` と `pull-requests: write` を持つもの）が設定されていることを確認します。`Lib Bump Version` は、リリースブランチとタグをこの App のトークンで push します。既定の `GITHUB_TOKEN` で push したタグでは `Lib Release` が起動しません。

リリースごとの手順は次のとおりです。

1. `main` で `Lib Bump Version` を、目標のバージョン（たとえば `0.1.0`）を指定して実行します。ルートの `Cargo.toml` と `Cargo.lock`、および `crates/` のクレートを記録している独立ワークスペース（`fuzz` や `benchmarks/*` など）の `Cargo.lock` だけを変更するプルリクエストが `release/v0.1.0` から作られます。対象のロックファイルは `release-gate.py update-lockfiles` が見つけて書き換えます。それ以外の変更や、古いバージョンのまま残ったロックファイルは `release-gate.py verify-bump` が拒否します。タグを付ける前の検証でも、マージされたコミットに同じ検査をします。
2. プルリクエストを squash マージします。`main` への push で、マージされたコミットを検証し、そのコミットにタグ `v0.1.0` を push します。マージキューが同じ push で別のプルリクエストをマージした場合も同じです。リリースのプルリクエストを 2 つ同時にキューへ入れないでください。1 回の push に複数のリリースがあると、タグを作らずに失敗します。
3. タグの push で `Lib Release` が起動し、クレートをパッケージ化して GitHub Release を作ります。リリースには `release-manifest.json` と、直前の `vX.Y.Z` タグ以降のコミットを `xtask release-notes` が Conventional Commits の種別で分類したノートを付けます。`v0.*.*` のリリースはすべて GitHub 上でプレリリースになり、`v1.0.0` 以降はなりません。
4. 自動生成されたノートを、下の方針に合うように編集します。

失敗したリリースを再開するには、`main` で `Lib Release` に既存のタグを指定して実行します。

`PUBLISH_CRATES_IO` が `'false'` の間は、`Cargo.lock` を含めずにクレートをパッケージ化します。未公開の内部クレートを Cargo が crates.io 上で解決できないためです。このときのマニフェストのダイジェストは、その実行で作ったアーカイブを示すもので、crates.io に公開されたもののチェックサムではありません。

## ナイトリーのプレリリース

[`nightly-release.yml`](../../.github/workflows/nightly-release.yml) は、毎日 00:00 と 12:00（UTC）に動き、手動でも実行できます。`main` の最新コミットに、GitHub のプレリリース `v<ワークスペースのバージョン>-nightly.<YYYYMMDD>-<HH>`（たとえば `v0.1.0-nightly.20261227-12`）を作ります。ノートの対象は、最新のマイルストーンまたはナイトリーのタグ以降のコミットです。

- 手動の実行は、`dry_run` を `false` にしない限り予行です。タグを計画し、ノートをアーティファクト `nightly-release-notes` として保存しますが、タグも GitHub Release も作りません。`gh workflow run nightly-release.yml --ref <branch> -f dry_run=true` のように、どのブランチでも実行できます。ただし GitHub が手動の実行を受け付けるのは、ワークフローのファイルが `main` に入った後だけです。
- リリースを作るのは `main` での実行だけです。定時の実行か、`gh workflow run nightly-release.yml --ref main -f dry_run=false` です。
- そのタグ以降に `main` のコミットが無ければ、何もしません。
- `[workspace.package]` に `version` が無い間と、`version` が `0.0.0` の間は、警告を出して何もしません。
- ファイルの変更、プルリクエストの作成、クレートのパッケージ化、crates.io への公開は行いません。`Lib Release` は `-` を含むタグをすべて無視します。
- タグのバージョンは現在のワークスペースのバージョンです。そのため、`v0.1.0` より後に作った `v0.1.0-nightly.*` は `v0.1.0` より新しいコミットを含みますが、セマンティックバージョニングの順序では `v0.1.0` より前に並びます。

## リリースノート

各製品リリースには GitHub Release を用意します。ナイトリーのプレリリースの自動生成ノートは、この方針の対象外です。製品リリースのノートは次の条件を満たす必要があります。

- 利用者に見える変更とアップグレードへの影響（破壊的な変更を含む）をまとめる。
- 修正したすべての脆弱性を、GHSA または CVE の ID とともに列挙する。
- `git log` の生の出力にしない。

新しい脆弱性は、公開の Issue やプルリクエストではなく[セキュリティポリシー](../../SECURITY.md)の手順で報告してください。

## ツールミラー

GitHub Release と Git タグに置くのは、製品リリースとそのナイトリーのプレリリースだけです。CI が使うツールのミラーは GitHub Packages に置きます（たとえば [`ghcr.io/fraktor-io/aeneas-mirror`](https://github.com/orgs/fraktor-io/packages/container/package/aeneas-mirror)）。手順は [Aeneas の更新手順](../design/lean-pilot.ja.md#aeneas-の更新手順)を参照してください。

## 現在の状況

製品のリリースはまだありません。クレートは crates.io に公開されておらず、`PUBLISH_CRATES_IO` が `'false'` の間、`0.x` のリリースは GitHub だけで行います。上の方針は最初のリリースとその後のリリースに適用します。
