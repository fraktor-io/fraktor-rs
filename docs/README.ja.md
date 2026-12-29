# リポジトリ内のドキュメント

[English](README.md) | 日本語

`docs/` には、開発者や CI が変更を検証するための規約と記録を置きます。[ドキュメントサイト](../website/docs/index.ja.md)では fraktor-rs の使い方と開発への参加方法を説明します。サイトで規約に触れるときは、その規約を定めたガイドにリンクします。

## 変更の記録先

| 変更内容 | 更新先 |
|---|---|
| コーディング・移植・レビュー・CI の規約 | [開発ガイド](guides/README.ja.md)と[規約と検査の対応表](../AGENTS.ja.md#ルールと強制手段の対応表) |
| 移植元のバージョンや移植対象 | [Pekko の基準](baseline/README.ja.md)と[移植台帳](../ledger/nodes.yaml)。個々の移植作業は[ゴールの記録](goals/)にまとめます。 |
| Pekko との振る舞いの違い | [Pekko との差の一覧](pekko-differences/README.ja.md)に差異ごとに YAML ファイルを 1 つ置きます。 |
| Pekko との互換性に関係しない中程度・軽微な課題 | [見つけた穴の台帳](known-gaps.ja.md) |
| 公開 API の検証範囲や根拠 | [カバレッジ台帳](verification/public-api-coverage.ja.md)、[検証の脅威モデル](verification/threat-model.ja.md)、および[検証用ファイル](verification/) |
| 設計上の制約や採用理由 | 該当する[設計仕様書](design/)やガイド。[台帳スキーマの草案](decisions/ledger-schema-draft.ja.md)はツールが参照している間だけ残します。 |

## サイトの公開範囲

`website/docs/` のうち、[common/](../website/docs/common/overview.ja.md) では共通の概念、[user/](../website/docs/user/getting-started.ja.md) ではアプリケーションの作り方、[dev/](../website/docs/dev/contributing.ja.md) では初めて変更を提案する手順を説明します。[wip/](../website/docs/wip/README.ja.md) とリポジトリ直下の `docs/` は公開しません。[クレートの状況一覧](../website/docs/common/crate-status-matrix.ja.md)は、クレートグループごとの成熟度、検証の進み具合、実行できるサンプルの数をリポジトリから生成したページです。翻訳と公開の手順は[ドキュメント方針](../website/docs/dev/documentation-policy.ja.md)を参照してください。
