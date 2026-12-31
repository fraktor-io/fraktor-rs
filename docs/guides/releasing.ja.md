# リリース方針

[English](releasing.md) | 日本語

このガイドでは、`fraktor-rs` の製品リリースのバージョン、タグ、公開の方法を説明します。ライブラリクレートの crates.io での状況は[現在の状況](#現在の状況)にあります。

## バージョン

- バージョンは [セマンティックバージョニング](https://semver.org/)（`MAJOR.MINOR.PATCH`）に従います。メジャーバージョンが `0` の間（`1.0` より前）は、マイナーバージョンのリリースに破壊的な API 変更を含めることがあります。
- 各製品リリースには `main` 上で `vX.Y.Z` のタグを付けます。製品リリースのタグにプレリリースの接尾辞は付けません。接尾辞を付けるのは[ナイトリーのプレリリース](#ナイトリーのプレリリース)だけです。
- すべてのライブラリクレートは同じバージョンを使います。`1.0` より前の破壊的変更では、メジャーバージョンではなくマイナーバージョンを上げます（`0.1.0` から `0.2.0`）。

## リリースのスイッチ

リリースで何を行うかは、ワークフローに直接書いた 2 つの値で決まります。

| スイッチ | ワークフロー | 現在の値 | `'true'` のときの動作 |
|---|---|---|---|
| `PUSH_RELEASE_TAG` | [`lib-bump-version.yml`](../../.github/workflows/lib-bump-version.yml) と [`lib-release.yml`](../../.github/workflows/lib-release.yml) | `'true'` | squash マージされたバージョン更新にタグを付け、クレートをパッケージ化し、SHA-256 マニフェストを封緘して、GitHub Release を作る |
| `PUBLISH_CRATES_IO` | [`lib-release.yml`](../../.github/workflows/lib-release.yml) | `'true'` | さらに `publish`（OIDC トークンの取得と crates.io への公開）、`confirm`、`docs-deploy` を実行する |

`PUBLISH_CRATES_IO` が `'false'` の間は、この 3 つのジョブをスキップし、GitHub Release は `package` ジョブの成功だけを条件に作ります。`'true'` のときは、`confirm` の成功も条件になります。crates.io への公開は取り消せず、できるのはバージョンの [yank](https://doc.rust-lang.org/cargo/commands/cargo-yank.html) だけです。公開を止めるには、プルリクエストで `PUBLISH_CRATES_IO` を `'false'` にします。

## `0.x` リリースの手順

最初のリリースの前に、次の準備をします。

- `[workspace.package]` の `version` を `0.0.0` にし、すべてのライブラリクレートが `version.workspace = true` で引き継ぐようにして、`[workspace.dependencies]` の内部クレートも同じバージョンにそろえます。それまでは、`Lib Bump Version` がバージョン更新の作成を拒否し、`main` への push でもタグは作られません。
- リポジトリの変数 `MERGE_LINE_APP_ID` とシークレット `MERGE_LINE_APP_PRIVATE_KEY` に、このリポジトリの GitHub App（`contents: write` と `pull-requests: write` を持つもの）が設定されていることを確認します。`Lib Bump Version` は、リリースブランチとタグをこの App のトークンで push します。既定の `GITHUB_TOKEN` で push したタグでは `Lib Release` が起動しません。

リリースごとの手順は次のとおりです。

1. `main` で `Lib Bump Version` を、目標のバージョン（たとえば `0.1.0`）を指定して実行します。ルートの `Cargo.toml` と `Cargo.lock`、および `crates/` のクレートを記録している独立ワークスペース（`fuzz` や `benchmarks/*` など）の `Cargo.lock` だけを変更するプルリクエストが `release/v0.1.0` から作られます。対象のロックファイルは `release-gate.py update-lockfiles` が見つけて書き換えます。それ以外の変更や、古いバージョンのまま残ったロックファイルは `release-gate.py verify-bump` が拒否します。タグを付ける前の検証でも、マージされたコミットに同じ検査をします。
2. プルリクエストを squash マージします。`main` への push で、マージされたコミットを検証し、そのコミットにタグ `v0.1.0` を push します。マージキューが同じ push で別のプルリクエストをマージした場合も同じです。リリースのプルリクエストを 2 つ同時にキューへ入れないでください。1 回の push に複数のリリースがあると、タグを作らずに失敗します。
3. タグの push で `Lib Release` が起動し、クレートをパッケージ化し、crates.io に公開して（[crates.io への公開](#cratesio-への公開)参照）、GitHub Release を作ります。リリースには `release-manifest.json` と、直前の `vX.Y.Z` タグ以降のコミットを `xtask release-notes` が Conventional Commits の種別で分類したノートを付けます。`v0.*.*` のリリースはすべて GitHub 上でプレリリースになり、`v1.0.0` 以降はなりません。
4. 自動生成されたノートを、下の方針に合うように編集します。

リリースが失敗したときは、[失敗したリリースの再開](#失敗したリリースの再開)を参照してください。

## crates.io への公開

`publish` ジョブは [Trusted Publishing](https://crates.io/docs/trusted-publishing) を使います。GitHub が OIDC トークンで実行の身元を証明し、crates.io がそれを短時間だけ有効なトークンと交換します。リポジトリに crates.io のトークンは保存しません。

リリースでは、crates.io に公開できるすべてのライブラリクレートを、依存関係の順に公開します。対象は `python3 .github/crates-io.py plan --format lines` で表示できます。`publish = false` のクレートは公開計画に入りませんが、共通のバージョンを使い、パッケージの検査も受けます。現在は、まだランタイムのない `fraktor-cluster-domain`、`fraktor-cluster-sharding-domain`、`fraktor-distributed-data-domain` の 3 つです。公開するクレートがこれらに依存していると、計画の作成が止まります。

### ワークフローが保証すること

- `package` は認証情報を持ちません。すべてのアーカイブと `Cargo.lock` の SHA-256 ダイジェストを `release-manifest.json` に封緘します。
- `id-token: write` を持つのも、環境 `release` で動くのも `publish` だけです。実行するスクリプトは `main` のものではなくリリースのコミットのものなので、`main` でスクリプトを直しても、反映されるのは次のバージョンからです。クレートごとにパッケージを作り直し、封緘したダイジェストと一致するときだけ公開します。crates.io がそのチェックサムで配信を始めてから、次のクレートに進みます。
- crates.io のトークンは 30 分で切れます。ジョブは、まだ公開されていない最初のクレートを公開する直前にトークンを取得します。取得から 15 分たったトークンは、次の公開の前に失効させて取り直します。そのため、長いリリースでもトークンの期限切れでは止まりません。4 回試しても crates.io が失効を確認しないときは、2 つ目のトークンを取得せずに止まります。残ったトークンは最後のステップで失効させます。失敗したときやキャンセルしたときも同じです。それも crates.io に拒まれたときは実行に警告が出て、トークンは期限で切れます。再実行ではそのトークンを失効させられず、別のトークンを取得します。
- `confirm` は、すべてのクレートのチェックサムを crates.io の sparse index と API の両方から、認証情報なしで確認します。

### Trusted Publishing の設定

環境 `release` を使えるのは、ブランチ `main` とタグ `v*.*.*` だけです。必須のレビュアーは設定していません。`0.x` のリリースでは、バージョン更新のレビューが承認にあたります。

crates.io で Trusted Publisher を登録できるのは、すでに存在するクレートだけです。Trusted Publishing のトークンでクレートを新しく作ることもできません。新しいクレートごとに、それを公開する最初のリリースより前に次の作業をします。

1. 次のバージョン更新より前の `main` で、そのクレートの `publish = false` を消します。依存先のクレートは、現在のバージョンで crates.io に公開されている必要があります。
2. スコープが `publish-new` と `publish-update`、対象が `fraktor-*` で、期限の短い crates.io の API トークンを作ります。
3. `cargo publish --locked -p <crate>` で、新しいクレートを手動で公開します。複数ある場合は計画の順に公開します。crates.io で続けて作れる新しいクレートは 5 件までで、その後は 10 分に 1 件です。
4. API トークンを失効させます。
5. crates.io のクレートの設定で Trusted Publisher を追加します。owner は `fraktor-io`、repository は `fraktor-rs`、workflow は `lib-release.yml`、environment は `release` です。

計画にあるクレートのうち、crates.io にないものや Trusted Publisher が未登録のものが残っている間は、バージョン更新をマージしないでください。リリースは、それより前のクレートを公開した後、そのクレートで止まります。

### 失敗したリリースの再開

タグの push で始まった `Lib Release` の実行を開き、**Re-run failed jobs** を選びます。公開の制限時間の 60 分が過ぎて止まったときや、crates.io がトークンの失効を拒んで止まったときも同じです。`publish` ジョブは、封緘したチェックサムと同じ内容で crates.io に公開済みのクレートを飛ばし、残りを公開します。封緘したアーカイブは 7 日間残ります。それを過ぎたら **Re-run all jobs** を選びます。このときはクレートをパッケージし直すため、crates.io に公開済みのものと内容が違うアーカイブがあると、リリースは止まります。

`main` で既存のタグを指定した `Lib Release` の実行で完了できるのは、すべてのクレートが公開済みのリリースだけです。crates.io は公開した実行のコミットを記録し、ワークフローはタグのコミットしか受け付けません。そのため、公開されていないクレートがあると、この実行は何も公開せずに止まります。

**タグ `v0.4.0` で `Lib Release` を実行しないでください。** このバージョンのクレートは手動で公開するため、crates.io に Trusted Publishing の記録がなく、実行は失敗します。ワークフローが公開する最初のバージョンは、その次のバージョンです。

### 公開を止めている間

`PUBLISH_CRATES_IO` が `'false'` の間は、`Cargo.lock` を含めずにクレートをパッケージ化します。crates.io にないバージョンの内部クレートを Cargo が解決できないためです。このときのマニフェストのダイジェストは、その実行で作ったアーカイブを示すもので、crates.io に公開されたもののチェックサムではありません。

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

`v0.1.0` から `v0.3.0` までは GitHub Release だけです。crates.io で最初のバージョンは `0.4.0` です。Trusted Publishing には既存のクレートが必要なので、このバージョンのクレートは手動で公開します。それより後のバージョンは `Lib Release` が公開します。
