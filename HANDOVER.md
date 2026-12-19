# 台灣房市空屋率、家戶結構與房價矛盾分析戰情室 — 專案完整交接說明書 (Project Handover Guide)

- **專案正式路徑**：`C:\Dev\Antigravity\Taiwan_Housing_War_Room`
- **架構規範**：Zero-Cost Local First Protocol（`$0 TWD` 零成本本機優先架構）
- **記憶體安全**：Memory Guard 全程鎖定 `<= 512 MB`（實測峰值 `< 45 MB`）
- **介面主題**：護眼淡藍色閱讀版型（Soft Sky-Blue Reading Theme）

---

## 一、 專案目錄與檔案結構總覽

```text
C:\Dev\Antigravity\Taiwan_Housing_War_Room\
├── ARCHITECTURE.md               # Phase 0 架構藍圖、免費公開資料端點與 $0 成本宣告
├── HANDOVER.md                   # 本份專案完整交接與維運說明書
├── README.md                     # 專案快速啟動指南
├── requirements.txt              # Python 開源依賴套件清單 (httpx, pydantic)
├── run_pipeline.py               # 一鍵執行 ETL 資料管線、SQLite 入庫與戰情室資料匯出
├── generate_taiwan_geojson.py    # 產生台灣 22 縣市無縫番薯地塊與 56 鄉鎮座標之本地腳本
│
├── core/                         # 核心防護底座模組
│   ├── memory_guard.py           # 512 MB 記憶體監控守門員與主動 GC 回收機制
│   └── checkpoint.py             # SQLite 斷點續傳管理模組 (以 year + county_code 紀錄狀態)
│
├── ingestion/                    # 資料採集與清洗管線
│   ├── client.py                 # 受控 HTTP 客戶端 (<=30次/分、1.5~3.5s 隨機延遲、指數退避)
│   └── fetch_pipeline.py         # 多源資料串流採集、特徵工程與靜態 JS 束匯出器
│
├── models/                       # 資料綱要與完整性防線
│   ├── admin_codes.py            # 內政部標準 22 縣市與 56 核心鄉鎮市區代碼表 (含臺中清水/西屯等)
│   └── schema.py                 # Pydantic 域完整性驗證與髒資料攔截器
│
├── storage/                      # 本地資料庫儲存層
│   └── database.py               # SQLite 複合主鍵 (year, county_code, town_code) 與批次 Upsert
│
├── data/                         # 本地資料庫與前端戰情室靜態資料集
│   ├── housing_analysis.db       # SQLite 歷史與特徵資料庫 (2016–2025 共 560 筆鄉鎮時序紀錄)
│   ├── dashboard_data.js         # 供戰情室離線秒開讀取之預編譯結構化資料
│   └── taiwan_map_geo.js         # 台灣 22 縣市番薯輪廓 GeoJSON 與 56 鄉鎮 3D 座標設定
│
├── dashboard/                    # 互動式 Web 戰情室前端
│   └── index.html                # 單一自包含互動戰情室 (內建 4 大導覽分頁，雙擊即可開啟)
│
├── logs/                         # 管線與資料完整性稽核日誌
│   └── integrity_errors.log      # 髒資料攔截與自動跳過紀錄 (可重現異常攔截驗證)
│
└── tests/                        # 自動化驗證測試套件
    └── test_verification.py      # 髒資料攔截、斷點續傳、512MB 記憶體峰值三大自動化測試
```

---

## 二、 戰情室四大導覽分頁功能說明 (`dashboard/index.html`)

直接以瀏覽器開啟 `C:\Dev\Antigravity\Taiwan_Housing_War_Room\dashboard\index.html` 即可離線運作，頂部提供單一橫列四個分頁：

1. **`📊 分頁 0：綜合戰情室`**
   - **三大結構性矛盾指標卡**：點擊可切換敘事焦點（人口假象、空屋區域兩極化、價格剛性與籌碼鎖死）。
   - **四象限泡沫診斷散佈圖**：X 軸為近 5 年家戶年複合成長率、Y 軸為低度用電空屋率、氣泡大小為待售新成屋存量，自動劃分 `Q1 投機囤積高壓區`、`Q2 結構閒置老化區`、`Q3 成熟蛋黃穩健區`、`Q4 人口紅利真剛需區`。
   - **十年剪刀差背離走勢圖 (2016–2025)**：呈現總人口下滑 vs. 總戶數逆勢創高 vs. 房價指數與待售餘屋同步走高的背離機制，並標註 2019 人口見頂、2021 房地合一 2.0、2023 新青安、2024 囤房稅 2.0 政策節點。
   - **動態房市壓力測試模擬器 (What-If Simulator)**：可拖曳滑桿模擬「囤房稅逼出空屋比例 X%」、「新成屋交屋潮增幅 Y%」、「少子化剛需放緩 Z%」，即時計算各行政區去化年數與超額供給缺口。

2. **`📖 分頁 1：一分鐘看懂人口 vs 戶數真相`**
   - 專為快速簡報設計的「極簡故事館」：左側為 `2015 vs 2025` 雙長條對比圖與小學數學算式；右側為三張白話圖解卡（「買房的是戶不是人」、「為什麼 15~25 坪小宅買氣爆棚」、「分戶潮飽和後的真正盲點」）。

3. **`🗺️ 分頁 2：3D 台灣地圖沙盤推演`**
   - **上方置頂時間軸 (2016 ➔ 2025)**：支援一鍵自動播放或手動拉動年份，觀察全台空屋與房價由深藍轉鮮紅的時空演變。
   - **左欄操作面板 + 中欄垂直台灣 3D 地圖 + 右欄縣市內鄉鎮堆疊明細**：
     - **縮小時（預設）**：顯示全台 **22 縣市總合堆疊柱**，旋轉軸心鎖定於台灣本島中央山脈軸線，預設關閉自動旋轉。
     - **滾輪往前放大 / 點擊柱子**：自動拆解為全台 **56 鄉鎮市區獨立立體柱**（如臺中市拆為北屯、西屯、南屯、清水、沙鹿、烏日、中區），右側同步列出各鄉鎮堆疊占比排行。

4. **`🩺 分頁 3：你的行政區會跌嗎？`**
   - 專為不想看複雜統計圖表的決策者與學員設計：下拉選擇「縣市」與「行政區」（或點擊熱門按鈕如 `臺中市・西屯區`、`臺中市・清水區`、`新竹縣・竹北市`），立即產出：
     - **綜合健康狀態紅綠燈**（🟢 綠燈剛需健康 / 🟡 黃燈推案警戒 / 🔴 紅燈高空屋泡沫）。
     - **三大白話指標**（家戶人口吸納力、每 10 間房有幾間沒點燈之視覺化屋頂圖示、建商新屋存貨壓力）。
     - **首席顧問大白話兩句話總結**。

---

## 三、 日常操作與指令速查表 (PowerShell)

### 1. 直接開啟戰情室網頁
無須啟動任何後端伺服器，直接在檔案總管雙擊 `dashboard\index.html`，或在 PowerShell 執行：
```powershell
Start-Process "C:\Dev\Antigravity\Taiwan_Housing_War_Room\dashboard\index.html"
```

### 2. 重新執行資料採集與特徵更新管線
若需更新 SQLite 資料庫 (`data/housing_analysis.db`) 與前端資料集 (`data/dashboard_data.js`)：
```powershell
cd C:\Dev\Antigravity\Taiwan_Housing_War_Room
python run_pipeline.py
```
> **註**：管線內建斷點續傳 (`core/checkpoint.py`)，已完成的年份與縣市會自動略過；若需強制全量重跑，可加上 `--reset` 參數：`python run_pipeline.py --reset`。

### 3. 重新產生台灣 3D 地圖座標設定檔
若未來想微調地圖多邊形或新增鄉鎮座標：
```powershell
cd C:\Dev\Antigravity\Taiwan_Housing_War_Room
python generate_taiwan_geojson.py
```

### 4. 執行系統完整性與防護邊界自動化測試
驗證「髒資料攔截」、「斷點續傳」與「512 MB 記憶體上限保護」：
```powershell
cd C:\Dev\Antigravity\Taiwan_Housing_War_Room
python -m unittest discover -s tests -v
```
