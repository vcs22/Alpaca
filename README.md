# Alpaca gap 計數 — GitHub Actions 版

Victor 嘅 Alpaca paper key pair 只放喺 GitHub repo 嘅 secrets，
腳本喺 GitHub 嘅機器上自動跑，唔使 Cloudflare、唔使 OAuth。
湯圓同布甸都唔會接觸到 key 本身。

## 檔案

- `gap_premarket_count.py` — 布甸審計過嘅 v8 加連接方式，計數邏輯無改；
  只用 `GET /v2/stocks/bars` 同 `GET /v2/stocks/quotes`（data.alpaca.markets），
  唔落單、唔掂戶口。`--mock` 離線測試已通過。
- `universe_count.csv` — Massive universe 計數結果（>$200M 掃描池）。
- `.github/workflows/gap-count.yml` — 手動觸發（可選 1/2/3 年、NBBO 開關），
  結果上傳做 artifact；cache 令中斷後重跑唔使由頭拉數據。

## 設定（約 5 分鐘，一次過）

1. GitHub 開一個 **private** repo（例如 `victor-gap-count`）。
   ⚠️ 一定要 private，唔好 public。
2. 將呢個資料夾入面所有檔案上傳到 repo 根目錄，
   保持 `.github/workflows/gap-count.yml` 嘅路徑
   （網頁版拖放成個資料夾入去就會保留結構）。
3. Repo → **Settings → Secrets and variables → Actions → New repository secret**，
   加兩個 secret（值只入喺 GitHub 頁面，唔好貼 chat）：
   - `ALPACA_API_KEY_ID` — paper Key ID（`PK` 開頭）
   - `ALPACA_API_SECRET_KEY` — paper Secret
4. Repo → **Actions** 分頁 → 左邊揀 **Gap premarket count (Alpaca)**
   → **Run workflow** → 年期揀 1、NBBO 保持開 → Run。

## 攞結果

跑完之後入返嗰次 run，底部 **Artifacts** 下載
`gap-count-results`（入面有 `gap_premarket_count.json` 同
`gap_premarket_candidates.csv`），傳返畀湯圓分析同交布甸。

## 安全守則

- Workflow 會拒絕非 `PK` 開頭嘅 key，live key 放錯都跑唔起。
- Secrets 喺 log 會自動遮蔽；唔好將 key 寫入任何檔案或者 commit。
- 之前嗰對 paper key 曾經入錯 OAuth 欄位，建議 Victor 喺 Alpaca
  regenerate 一對新嘅，先至入 GitHub secrets，舊嗰對作廢。
- 之後想定時自動跑：取消 workflow 入面 `schedule` 嗰兩行註解即可，
  結果一樣喺 artifacts 攞。
