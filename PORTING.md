# PORTING.md — 移植台帳 (provenance ledger)

本家 fastsh から何を・どう移植したかをファイル単位で記録する台帳。
台帳に無いコード移植はしない（設計メモ DESIGN.md §3 の運用ルール）。

- 移植元: QwinkleTee/fastsh, v1.1.0
- 移植元 commit: `57e79e390f929c9c7e908726b9a6d6493b14c919`（固定。以後の追随は差分を見て判断）
- 本プロジェクト版: 0.1.2 (Phase 0.1)。0.1.2 は 2026-12-08 のソース監査指摘（spill 権限・失効、symlink 対策、キャプチャ上限、get の ID 制限、Cargo.lock 固定）の修正版で、由来の切り分けに変更はない

## ライセンス確認の記録

- 確認日: **2026-12-08**
- 確認対象: 上記 commit 時点の本家リポジトリ `LICENSE` ファイル
- 確認結果: **MIT License、Copyright (c) 2026 fastsh contributors** であることを精査時点で確認した。
  本家 `Cargo.toml` の `license = "MIT"` 表記とも一致。
- 取り扱い: 本家の LICENSE 全文を `LICENSE-MIT-upstream` として同梱し、コード移植ファイルの
  ヘッダに著作権表示を保持、`NOTICE` に由来モジュール一覧を記載する。
  本プロジェクト自体のライセンスは Apache 2.0（`LICENSE`）とし、MIT 部分は上記で切り分ける。
- 備考: 公開直前の再確認は次工程で行う（本記録は精査時点のもの）。
- 再確認（private リポジトリ作成時）: **2026-12-08**、GitHub API で本家 `LICENSE` を再取得し、MIT License / Copyright (c) 2026 fastsh contributors のまま変更なしを確認。本家の最終 push は 2026-12-07 で、移植元 commit 以後の変更なし。
- 再確認（公開直前）: **2026-12-09**、GitHub API で本家 `LICENSE` を再取得し、MIT のまま変更なしを確認。本家はその後も活発に開発が進み v1.4.0 に到達しているが、本移植の移植元は上記 commit（v1.1.0 時点）に固定したままであり、ライセンス条件への影響はない。

## ファイル別台帳

| ファイル | 由来モジュール | 種別 | 改変概要 |
|---|---|---|---|
| `src/digest.rs` | 本家 `src/output.rs` + `src/digest.rs` | **コード移植**（改変あり） | `strip_ansi`、UTF-8境界ヘルパ、`truncate_head_tail_strict`、`fold_compact`、フェンス追跡と fence-safe 切断は本家コードを移植。構造マップ（`smart_digest`）は本家の `L...` 表記と予算方式に倣った縮小再実装（本家の BM25 抽出・JSONスケルトン・表・ビルドログ専用処理は未移植）。spill 保存先を `%TEMP%` から XDG キャッシュ（`~/.cache/fastsh-linux/outputs/`）へ置換。取得API（`--lines` / `--find` / `--section`）は本家 fetch の二段取得の作法をコマンド出力向けに適用 |
| `src/main.rs` | 本家 `src/main.rs` | **コード移植**（インターフェース）+ 独自実装（輸送層） | MCPツールは本家と同じ3つだけ（`run` / `run_batch` / `session`）、引数形と「anyOf/oneOf を使わない」方針を移植。輸送層は rmcp を使わず serde/serde_json で JSON-RPC を直接実装（理由は下記）。CLIサブコマンドは本家の作法に寄せた（`run` / `run_batch` / `get` / `doctor` / `mcp`） |
| `src/session.rs` | 本家 `src/session.rs` | 独自実装（インターフェースのみ移植） | start/read/write/kill と `s<N>` 形式のIDは本家に倣う。中身はインメモリの最小実装。本家の `wait_for`（正規表現 / `port:<N>`）、root フェンス、初期出力のキャップは Phase 0.1 では未移植 |
| `src/runner.rs` | 概念のみ: 本家 `src/runner_win.rs` | **独自実装** | Win32 Job Object + 150ms 孤児パイプクローズの「概念」を、Unix の setsid / プロセスグループ kill で実装。本家コードはコピーしていない。timeout 既定値: 本家 `run` は timeout 未指定が作法だが、無人利用の安全網として本実装は既定 60 秒を置いた（相違点として明記） |
| `Cargo.toml` | — | 独自 | 依存は serde / serde_json / libc のみ。本家の rmcp・deno_task_shell・windows-sys・grep-* 等は持ち込まない |
| `LICENSE` | — | — | Apache License 2.0 全文（本プロジェクトのライセンス） |
| `LICENSE-MIT-upstream` | 本家 `LICENSE` | コピー | 本家 MIT ライセンス全文（無改変） |
| `NOTICE` | — | — | 本家由来の表示と移植元モジュール一覧 |
| `README.md` | — | 独自 | 冒頭の引用は @studio_yebisu の紹介ポストへの言及（本文の転載ではない） |

## rmcp を使わない判断と理由

- 本家の MCP 実装は rmcp クレート（+ schemars 等の伝播依存）で構築されているが、
  Phase 0.1 のツール面は3つだけで、必要な JSON-RPC メソッドも
  `initialize` / `ping` / `tools/list` / `tools/call` の4種に限られる。
- 依存を serde / serde_json のみに絞ることで、ビルド可能性と監査容易性を優先した。
  スキーマは手書き JSON とし、「ツールは3つだけ・anyOf/oneOf ゼロ」を単体テストで固定する。
- 将来ツール面が広がる場合は rmcp 採用を再検討する。

## Phase 0.1 で移植しなかったもの（設計メモ §2.2 / §2.3）

- `run_batch` の DAG 実行（`jobs` の `after` / `after_any`、`$OUT_<id>` / `$FILE_<id>`）→ 0.2
- `fetch` / `websearch` の蒸留、workspace_cache、`--root` フェンス、metrics/stats、UI → 0.2 以降
- 内蔵コマンド50+の再実装、Windows パス変換、Windows 向け install/uninstall → 移植しない
