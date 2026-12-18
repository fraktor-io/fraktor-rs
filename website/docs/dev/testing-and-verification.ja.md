# テストと検証

[English](testing-and-verification.md) | 日本語

## PR を作る前に

ドキュメントだけを変更した場合は、リポジトリのルートで `bash scripts/check_fast_gates.sh` を実行します。サイトの変更には[英日両版のビルドと検査](development-setup.ja.md)も必要です。

Rust の変更では、フォーマット、Clippy、変更したテストをローカルで確認します。`.qnt` を変更したら `npx quint test <path-to-spec.qnt>` と Apalache を実行します。Lean の検証対象に含まれる Rust コードを変更した場合は、抽出結果を再生成します。

`scripts/check_pr.sh` の全工程と Lean の証明検査は PR の CI で実行します。CI は変更したクレートとその依存元、対象となる Quint・Lean の検証項目を差分から選びます。

高速ゲートは `tools/xtask` の `check-workflows` を呼び出し、選択した検査を実行します。Docs CI はサイトをビルドし、生成ページのリンクと文書の意味を検証し、公開内容に非公開の識別子が含まれていないか確認します。

## Rust テスト規約

Apache Pekko v2.0.0 の仕様移植および Rust テスト追加では次の基準に従います。

- **テストファースト移植**: 実装前に upstream のテストケースを移植し、初期失敗（RED）を確認します。
- **理由付き `#[ignore]`**: すべての `#[ignore]` には空でない理由を記載します（`scripts/check_ignored_tests.py`）。オープンなバグ Issue を参照する `#[ignore]` は、その Issue を閉じる Pull Request で同時に除去します。
- **時間倍率の適用**: 実時間待機とタイムアウトには `FRAKTOR_TEST_TIME_FACTOR`（`TestKitSettings::dilated` など）を適用します（`scripts/check_test_time_factor.py`）。保証範囲は `1.0` から `3.0`（既定 `1.0`、ローカル検証 `2.0`、CI `3.0`）です。API が内部で時間倍率を適用する場合、呼び出し側で再度掛けないでください。`Duration::ZERO` と仮想クロック進行は除外されます。
- **`no_std` と依存ライセンス検証**: `cargo check -p fraktor-actor --no-default-features --target thumbv7em-none-eabihf` で `fraktor-actor` が組み込みターゲット向けにビルドできることを確認し、`python3 scripts/check_cargo_deny_licenses.py` で依存クレートのライセンスを検査します。

## Quint・MBT・Lean 4

状態遷移・順序・ロック・リトライ・再入・並行性に関わる振る舞いの変更では、同一 Pull Request 内で形式検証を実施します。

1. **Quint 仕様**: Apache Pekko v2.0.0 の意味論に基づいて `crates/*/specs/*.qnt` を追加・更新し、設定を `quint-verify/<spec>.json` に 1 エントリ 1 ファイルで登録します。
2. **実経路 MBT と負例検証**: 実行可能な `.qnt` ごとに Rust の実経路 MBT リプレイを 1 対 1 で接続し、`mbt-replays/<id>.json` と `ledger/mbt-targets/<id>.json` に登録します。修正前または変異版を再現する負例（negative control）を含め、最初に逸脱するアクションと状態差分を明示的に検証します。
3. **Lean 4 証明**: 純粋な判定ロジックを `*-domain` クレートへ切り出し、Quint の不変条件とアクションを正本として `tools/lean/` に証明を記述します。対象は `tools/lean/targets/<Name>.json` に登録し、`tools/lean/scripts/build.sh` 経由でビルドします。`sorry` や `admit` を残さず、`omega` の代わりに `scalar_tac` や `agrind` を使用します。

## 夜間のファジング

Fuzz ワークフローは毎晩または手動で `fuzz/` の `cargo-fuzz` ターゲットを実行します。クラッシュ時には原因となった入力をアップロードします。[ファジングガイド](https://github.com/fraktor-io/fraktor-rs/blob/main/fuzz/README.ja.md)に従って入力を最小化し、回帰テストを追加します。

## バグのシフトレフト分析

`bug` Issue を閉じるすべての Pull Request には、`scripts/bug_pr_shift_left.py` で検証される `## Shift-Left Analysis` セクションを記載します。この Pull Request で閉じる不具合ごとに、`Stage`、`Added check`、`Reason not added` の `N` にその Issue 番号を使います。たとえば、Issue #1282 なら `Stage #1282:` と記載します。

- `Stage #<N>:` に最も早く検出できた工程（`Design`、`Spec`、`Quint`、`Static Analysis`、`Test Strength`、`Review`、`CI/Ops` のいずれか）を 1 つ記載します。
- `Added check #<N>:` には、この PR の差分に含まれる検査ファイルのパスをバッククォートで囲んで記載するか、後続 Issue の番号を記載します。検査を追加しない場合は `Reason not added #<N>:` に理由を記載します。
- 逸脱原因を 4 分類（仕様の遷移不足、純粋ロジック未分離または Lean 証明不足、実経路 MBT 未接続、Quint/Lean 外の並行・ロック・`unsafe` 要因）へ整理し、対応する強化策を同一 Pull Request で反映します。

## 関連ガイド

- [fraktor-rs へのコントリビューション](contributing.ja.md)
- [開発環境セットアップ](development-setup.ja.md)
- [ドキュメント方針](documentation-policy.ja.md)
