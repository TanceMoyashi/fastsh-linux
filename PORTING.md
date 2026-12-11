# PORTING.md — 移植台帳 (provenance ledger)

本家 fastsh から何を・どう移植したかをファイル単位で記録する台帳。
台帳に無いコード移植はしない（設計メモ DESIGN.md §3 の運用ルール）。

- 移植元: QwinkleTee/fastsh（当初 v1.1.0、0.1.3 で v1.4.0 の差分に部分追随）
- 移植元 commit: 当初 `57e79e390f929c9c7e908726b9a6d6493b14c919`（v1.1.0）。0.1.3 の追随対象は `109cd1fe2f0fdee8998b4e9c1cd88846546b2f88`（v1.4.0）までの差分のうち下記「0.1.3 の追随記録」に挙げた部分のみで、それ以外の由来は当初 commit のまま
- 本プロジェクト版: 0.2.2 (Phase 0.2)。0.1.2 は 2026-12-08 のソース監査指摘（spill 権限・失効、symlink 対策、キャプチャ上限、get の ID 制限、Cargo.lock 固定）の修正版。0.1.3 は本家 v1.4.0 への追随版（下記）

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
| `src/digest.rs` | 本家 `src/output.rs` + `src/digest.rs` | **コード移植**（改変あり） | `strip_ansi`、UTF-8境界ヘルパ、`truncate_head_tail_strict`、`fold_compact`、フェンス追跡と fence-safe 切断は本家コードを移植。構造マップ（`smart_digest`）は本家の `L...` 表記と予算方式に倣った縮小再実装（本家の BM25 抽出・JSONスケルトン・表・ビルドログ専用処理は未移植）。spill 保存先を `%TEMP%` から XDG キャッシュ（`~/.cache/fastsh-linux/outputs/`）へ置換。取得API（`--lines` / `--find` / `--section`）は本家 fetch の二段取得の作法をコマンド出力向けに適用。0.1.3 で本家 v1.4.0 の `classify_signal_line` 一式（output.rs）を追加移植し、`smart_digest` に診断行の優先表示（本家 digest.rs の commit `46dae40` の方針を縮小実装に適応）を追加 |
| `src/main.rs` | 本家 `src/main.rs` | **コード移植**（インターフェース）+ 独自実装（輸送層） | MCPツールは本家と同じ3つだけ（`run` / `run_batch` / `session`）、引数形と「anyOf/oneOf を使わない」方針を移植。輸送層は rmcp を使わず serde/serde_json で JSON-RPC を直接実装（理由は下記）。CLIサブコマンドは本家の作法に寄せた（`run` / `run_batch` / `get` / `doctor` / `mcp`） |
| `src/batch.rs` | 本家の `run_batch` インターフェース | **独自実装** | `jobs` の `after` / `after_any` による DAG 実行と `$OUT_<id>` / `$FILE_<id>` を実装。`FILE_` のファイルはバッチの実行中のみ利用可能。`max_concurrency` で同時実行数を制限し、`fail_fast` で最初の失敗後に未開始のジョブを取り消せる |
| `src/session.rs` | 本家 `src/session.rs` | 独自実装（インターフェースのみ移植） | start/read/write/kill/list、`wait_for` と `s<N>` 形式のIDは本家に倣う。中身はインメモリの最小実装。`wait_for` は正規表現または `port:<N>` に対応。正規表現は未読み取りのバッファのみを照合する。0.2.2 では MCP クライアントに応じた出力上限を start/read/write に適用し、超過分は次回の読み取り用に保持する。root フェンスは未移植 |
| `src/runner.rs` | 概念のみ: 本家 `src/runner_win.rs` | **独自実装** | Win32 Job Object + 150ms 孤児パイプクローズの「概念」を、Unix の setsid / プロセスグループ kill で実装。本家コードはコピーしていない。timeout 既定値: 本家 `run` は timeout 未指定が作法だが、無人利用の安全網として本実装は既定 60 秒を置いた（相違点として明記） |
| `Cargo.toml` | — | 独自 | 依存は serde_json / libc / regex。本家の rmcp・deno_task_shell・windows-sys・grep-* 等は持ち込まない |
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

## 0.1.3 の追随記録（本家 v1.1.0 → v1.4.0、差分 67 コミット）

取り込んだもの:

- `src/output.rs` の信号分類刷新（`SignalLevel` / `classify_signal_line` と補助関数群）を `src/digest.rs` にコード移植。従来の部分文字列一致 `is_critical_signal_line` を置き換え（互換ラッパとして残置）。単語境界マッチ、ゼロ件抑制（「0 failed」「Errors: 0」「exit code 0」）、chatter/pass 形状ガード、CJK キーワードが入った
- `src/digest.rs` の commit `46dae40`（ログ圧縮でエラーブロックを警告より優先）の方針を、当方のマップ方式に適応して `smart_digest` に実装: リード範囲外のエラー行を `--- errors (N) ---` として行番号付きで優先表示し、警告は診断予算（全体の約22%、上限 2,000B）の残りでのみ表示する

見送ったもの（理由つき）:

- 本家 `smart_digest` の全アーキテクチャ（DocProfile 一括解析、BM25、JSON スケルトン、表・diff 専用処理）: 当方は縮小再実装が既定方針で、全面差し替えは Phase の判断が必要なため
- `session` の UTF-8 リング・O(N) カーソル: 当方のバッファ方式（Vec を read 時に全量ドレイン）に該当しない
- `fold_compact` の本家変更: 小バッファ再利用による性能改善のみで挙動同一のため取り込まず。`strip_ansi` はバイト単位で同一、`truncate_head_tail_strict` は内部関数の抽出のみで挙動同一
- 予算既定値（run 16,384B / batch 8,800B）は本家でも不変のため変更なし
- shell モジュール分割、内蔵コマンド群、workspace_cache、metrics、UI、install: 従来どおり対象外（Windows 固有または 0.2 以降）

- ライセンス再確認（0.1.3 追随時）: **2026-12-09**、本家 v1.4.0 時点でも MIT のまま変更なし（公開直前再確認の記録と同一）。

## 未移植の機能（設計メモ §2.2 / §2.3）

- `fetch` / `websearch` の蒸留、workspace_cache、`--root` フェンス、metrics/stats、UI → 0.2 以降
- 内蔵コマンド50+の再実装、Windows パス変換、Windows 向け install/uninstall → 移植しない
