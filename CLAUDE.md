# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Build & Run

```bash
cargo build          # 編譯
cargo run -- <監控目錄> <通知電子郵件>  # 執行
cargo check          # 快速語法檢查
cargo test           # 執行測試（位於 src/main.rs 的 tests 模組）
cargo fmt -- --check # 檢查格式
```

執行前需複製 `.env.example` 為 `.env` 並填入 SMTP 設定。

## 架構概覽

Rust 單檔專案（`src/main.rs`），功能為監控指定目錄的檔案變動並透過 SMTP 發送電子郵件通知。

核心流程：
1. 將監控目錄 canonicalize，載入或初始化該目錄下的 `hashes.txt`（SHA256 雜湊對照表）
2. 使用 `notify-debouncer-full` 遞迴監聽檔案系統事件；事件只作為觸發訊號，啟動時、收到事件時與每 60 秒都會重新掃描整個目錄
3. 比對新舊雜湊值，產生新的雜湊表與待寄郵件（`plan_rescan`）；無法讀取的檔案沿用舊雜湊
4. 先將雜湊表經暫存檔寫回 `hashes.txt`，成功後才更新記憶體狀態並排入郵件；寄信失敗不回滾
5. 單一背景 worker 依序寄出郵件（`lettre`）

只排除監控根目錄的 `hashes.txt` 與 `hashes.txt.tmp`，子目錄中的同名檔案仍會被監控。

設定從環境變數或 `.env` 載入：`SMTP_HOST`、`SMTP_USERNAME`、`SMTP_PASSWORD`、`SMTP_FROM` 為必填，`SMTP_PORT`（預設 587）與 `DEBOUNCE_MS`（預設 500）為選填。
