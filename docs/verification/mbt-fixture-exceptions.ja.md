<!-- SPDX-License-Identifier: Apache-2.0 -->
# MBT Fixture 例外台帳

[English](mbt-fixture-exceptions.md) | 日本語

- 追跡 Issue: #2158（関連: #1982）
- 機械強制: `cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mbt-replay-policy`（`scripts/check_fast_gates.sh` に配線し、`xtask check-workflows` で確認）
- 関連規約: [MBT 定義基準とゲート設計](../design/mbt-definition-and-gate.ja.md)、[試験・Spec 移植・Quint / MBT](../guides/testing-and-verification.ja.md#3-quint-と-mbt)

## 方針の要約

`mbt-replays/*.json` に新規追加する MBT 登録は `"mode": "quint-connect"` を標準とし、静的な JSON fixture を事前コミットするのではなく、試験実行時に Quint 仕様から ITF トレースを生成して再生する。

`main` 上の既存の `"mode": "fixture"` 登録（初期凍結時点で 1,315 件：正の再生 430 件・負の対照 885 件）は [`mbt-replays/frozen-fixtures.lock`](../../mbt-replays/frozen-fixtures.lock) に凍結する。

- `mbt-replays/frozen-fixtures.lock` は**厳密非増加**かつ**無言の凍結禁止**とする。後方互換シムやサイレントな既得権維持は禁止であり、新規行の追加は認めず、`"mode": "quint-connect"` へ移行した登録・削除された登録・承認済み例外へ切り替えた登録は直ちにロックから削除する。残件があるあいだ `xtask mbt-replay-policy` は毎回の通過時に凍結行ごとの `warning[legacy-fixture-compat]`（`tools/syn-check` と同形式）と GitHub Actions の `::warning::` アノテーションを出力し、0 件到達後もファイルが残っていれば削除されるまで `warning[empty-legacy-compat-lock]` を出し続ける。
- **変更時移行（migrate-on-touch）**：凍結中の登録が参照する `fixture` / `fixtures` JSON を変更した場合、または凍結中の登録の意味フィールド（`spec`・`test`・`mode`・`fixture`/`fixtures`・`generator`）を変更した場合は、`"mode": "quint-connect"` へ移行して `frozen-fixtures.lock` から外すか、下記の承認済み例外として明示登録しなければならない。

## 許可する例外カテゴリ

`mbt-replays/frozen-fixtures.lock` 外で `"mode": "fixture"` 登録を許可するのは、次の 3 カテゴリのいずれかに該当し、登録 JSON に `"fixture_exception_kind"`・空でない 1 行の `"fixture_exception_reason"`・リポジトリ内に実在する再生成ツールパス `"generator"` を記載し、かつ英語版台帳（`docs/verification/mbt-fixture-exceptions.md`）と 1 対 1 で一致する場合に限る。

| `fixture_exception_kind` | 対象範囲 |
|---|---|
| `simulation` | `quint-connect` で表現できない `quint run` シミュレーション |
| `cli-replay` | エンドツーエンドの CLI・外部プロセス再生 |
| `negative-control` | `quint-connect` で表現できない反例または負の対照 |

作業の手間や `quint-connect` 配線回避を理由とした例外は認めない。

## 承認済み Fixture 例外一覧

現在、`mbt-replays/frozen-fixtures.lock` 外に登録された承認済み例外は 0 件である（既存の 1,315 件はすべて `mbt-replays/frozen-fixtures.lock` に凍結され、変更時移行の対象となっている）。

正式な機械照合用の例外一覧表は英語版 [docs/verification/mbt-fixture-exceptions.md](mbt-fixture-exceptions.md) の `mbt-fixture-exceptions` テーブルで管理する。例外を追加・更新する際は、英語版テーブルと本書の記述を同時に更新すること。
