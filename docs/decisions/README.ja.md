# docs/decisions — 設計判断の受け皿

[English](README.md) | 日本語

ここには設計判断を「提案 → 承認 → 決定」の状態付きで置く。

## ルール

- Fable を含む外部モデル／エージェントからの回答は、まず**提案（draft）**としてここに受ける。
  提案が置かれただけでは設計設定にはならない
- 設計設定になるのは、ユーザーが承認したものだけである。承認されたものは状態を
  `accepted` に変え、承認日と根拠（どの事実層に基づくか）を記録する
- 却下された提案も消さない。状態を `rejected` にし、理由を1行残す
  （同じ提案が別経路で再浮上したときに、判断済みだと分かるようにするため）
- 事実層（`docs/baseline/`）と判断層（ここ）を混ぜない。事実は台帳が正であり、
  ここに書くのは事実の上での判断だけである

## ドキュメント一覧

| ファイル | 状態 | 内容 |
|:---|:---|:---|
| [pekko-semantics-first.md](pekko-semantics-first.md)（[日本語](pekko-semantics-first.ja.md)） | 決定済み | Pekko v2.0.0 の意味論を速さ・便宜より優先する基本決定 |
| [scala-java-to-rust-correspondence.md](scala-java-to-rust-correspondence.md)（[日本語](scala-java-to-rust-correspondence.ja.md)） | 決定済み | Scala / Java から Rust への型の対応・例外・`null` の写し方の前例 |
| [crate-structure-comparison.md](crate-structure-comparison.md)（[日本語](crate-structure-comparison.ja.md)） | 決定済み | クレート構成と Port & Adaptor 境界の比較・決定（#931 で段階 2 の crate 分割へ移行済み） |
| [ownership-model-arc-overhead.md](ownership-model-arc-overhead.md) | 決定済み | 所有権モデル（単独所有＋ハンドル型）とシャード境界の方針 |
| [fable-graph-model-proposal.md](fable-graph-model-proposal.md)（[日本語](fable-graph-model-proposal.ja.md)） | 承認済み | テストクラス粒度のノード・辺・ゴール・ロールアップの承認済み設計 |
| [takt-workflow-design.md](takt-workflow-design.md) | 決定済み | TAKT ワークフローと facet 構成の設計 |
| [spark-operation-rules.md](spark-operation-rules.md)（[日本語](spark-operation-rules.ja.md)） | 決定済み | DGX Spark 運用ルール |
| [ledger-schema-draft.md](ledger-schema-draft.md) | 草案（`draft`） | リポジトリ台帳（`ledger/nodes.yaml`）のスキーマ叩き台（ノード粒度・ID・種別・ケース単位除外は承認済み、欄の名前と並びは未承認の叩き台） |
