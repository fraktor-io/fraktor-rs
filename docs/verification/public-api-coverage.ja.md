# 公開 API の検証カバレッジ

[English](public-api-coverage.md) | 日本語

`crates/` の 13 crate を AST から列挙し、[公開 API 台帳](public-api-coverage.tsv) と照合する。初回の基準は `90e024079`。追従先の `main`（`964d3e25d`）では 5,285 件すべてに台帳行があり、照合違反は 0 件。

| 台帳の状態 | API 数 | 全体に占める割合 |
| --- | ---: | ---: |
| 根拠が 1 軸以上ある | 215 | 4.07% |
| 名前空間・再公開の宣言 | 135 | 2.55% |
| 値型・定数・アクセサなど | 183 | 3.46% |
| テストキットの補助 API | 11 | 0.21% |
| 追跡 issue で照合する API | 87 | 1.65% |
| 初回登録時点で API と根拠の対応が未確認 | 4,654 | 88.06% |

215 件のうち、Quint に 121 件、負の対照付き MBT に 35 件、PBT に 20 件、Lean に 90 件を対応付けた。複数軸に対応する API は各軸で数えた。割合の分母は 5,285 件。計上した振る舞いは [証拠プロファイル](public-api-evidence.json) の `scope` に記載する。名前空間の配下は、公開 API ごとに根拠を確認する。

追跡中の 87 件は、Stream の I/O、圧縮、TCP・TLS の境界が 80 件（[#1900](https://github.com/fraktor-io/fraktor-rs/issues/1900)）、resizer と Typed Props の検証が 7 件（[#2306](https://github.com/fraktor-io/fraktor-rs/issues/2306)）。Framing とファイル I/O の Rust 再生は fixture を読む。MBT レジストリ上の実行方式は `quint-connect` のため、この集計には対応する Quint と Lean の根拠を計上した。

## 既存ギャップの優先順位

初回登録のギャップ 4,660 件のうち、現行の署名が残る 4,654 件を集計した。追加検証が必要な API と、既存の根拠の確認が残っている API が含まれる。個々の ID は台帳に、確認すべき振る舞いはプロファイルの `reason` にある。

| 優先度 | 件数 | 確認する順序 |
| --- | ---: | --- |
| 1 | 2,427 | Actor 実行器・終了・監督 824、Stream 実行時 778、Typed 実行時 382、host・同期 220、期限・FSM 103、メールボックス・dispatcher 77、Stream DSL 43 |
| 2 | 2,215 | テストキットの状態 694、コレクション・値変換 344、イベント・ログ 253、Stream のドメイン判定 385、Actor の設定 142、Actor のドメイン判定 163、ルーティング 125、port 契約 109 |
| 3 | 12 | 値型・定数・イベント表現 |

優先度 1 は配送の欠落、二重終端、停止後の再入、タイムアウトの順序に関わる公開経路から着手する。優先度 2 は公開操作と既存の定理・独立した参照モデルを照合する。優先度 3 は型ごとに境界条件の証拠か対象外の根拠を確定する。トレース駆動 MBT・PBT・負の対照を強化したときの検証箇所は、[PBT・MBT の検証記録](pbt-mbt-findings-2306.ja.md)を参照する。

## 台帳の更新

公開モジュール・公開 API を追加したときや振る舞いを変えたときは、その公開経路で保証する振る舞いと検証の根拠を台帳に記録する。Quint・MBT・PBT を強化した場合は、壊した版を検出できる負の対照を同じ PR に入れる。MBT は Quint のトレースを再生し、PBT はシードや入力列を記録して失敗を再現できる形にする。[試験と検証のガイド](../guides/testing-and-verification.ja.md#3-quint-と-mbt)

`bash scripts/check_fast_gates.sh` は、公開 API や証拠の入力に差分があるときに照合する。CI も同じスクリプトを呼ぶ。ローカルで個別に確かめる場合は、次を実行する。

```sh
cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- public-api-coverage
cargo test --locked --manifest-path tools/xtask/Cargo.toml --test public_api_coverage
```

1. API の追加や署名の変更時は、エラーが出した宣言の位置と署名を確認する。`--inventory` を渡すと、現在の署名と宣言位置を JSON で取得できる。
2. `public-api-coverage.tsv` に署名とプロファイル ID を 1 行で登録する。署名で昇順に並べる。削除した API の行は消す。
3. プロファイルを追加するときは `public-api-evidence.json` に、検証する振る舞いを表す `scope` と、下表の軸を 1 つ以上書く。同じプロファイルを共有するのは、その根拠が各 API に当てはまる場合に限る。
4. 対象外にする場合は `exclude` と具体的な `reason` を記録する。追跡中のものは `pending-issue:#番号` を指定する。初回の `baseline-gap` を解消するときは台帳行のプロファイルを置き換える。`public-api-baseline.sha256` は初回の署名集合を固定し、その署名を持たない API への `baseline-gap` 指定を拒否する。

| 軸 | プロファイルの参照先 |
| --- | --- |
| `quint` | `quint-verify/` に登録された `.qnt#宣言名`。対象のアクション、不変条件、またはその定義を指定する。 |
| `mbt` | `mbt-replays/` の正の再生 ID。既存の MBT 検査を使って同一仕様の負の対照、テスト関数、step ごとの照合を確認する。fixture の場合は対象テストまたはその同一ファイル内のヘルパーから読み込む。Quint Connect の場合は仕様のパスを再生関数へ渡す。 |
| `pbt` | `*.rs#テスト関数名`。テストの入力列を反復して性質を照合する。再現できる seed または有限の入力列を使う。 |
| `lean` | `tools/lean/targets/<Name>.json` の `lean_paths` に登録された `.lean#定理名`。宣言があり、証明に `sorry` や `admit` がないことを確認する。 |

AST は crate のルートから公開パスをたどり、非公開の葉から再公開した項目も含める。対象はモジュール、公開型・関数、固有メソッド、公開トレイトの項目、公開フィールド、enum の変種、定数、公開マクロ宣言。機能構成ごとの AST の和を取り、同一署名は 1 件とする。マクロ展開、依存 crate の内部、トレイトの実装ごとの振る舞いは Rust コンパイラや各検証ジョブで確かめる。照合の exit 0 は参照と登録の整合を表す。変更する振る舞いと証拠の対応はレビューで確かめる。

検証中に見つけた原典の曖昧な点、`no_std` や再入時の注意点は、実装の `file:line`、Pekko v2.0.0 の根拠、具体的な再現条件とともに記録する。[仕様の曖昧さ・注意点台帳](spec-ambiguities-and-pitfalls.ja.md)
