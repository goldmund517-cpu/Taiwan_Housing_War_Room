# 台灣房市空屋率、家戶結構與房價矛盾分析戰情室 — 系統架構與成本宣告書 (ARCHITECTURE.md)

## 1. 專案定位與核心解題敘事 (Explanatory Narrative Architecture)

本系統不僅是一套嚴格受控的工程化資料管線（Data Pipeline），更是專為決策者打造的**資料敘事戰情室（Data Storytelling War Room）**。系統自動化對齊政府多源公開統計數據，並透過特徵工程與內建之「動態洞察解讀引擎（Executive Insights Engine）」，向決策者清楚解釋台灣房地產市場近十年（2016–2025）的三大結構性矛盾：

1. **矛盾一：人口假象 (Demographic Illusion)**
   - **現象**：台灣總人口已進入生不如死的結構性負成長，但全國「總戶數」卻持續逆勢飆升突破 920 萬戶，「平均每戶人口數」跌破 `2.5` 人大關（單人與雙人小家戶占比過半）。
   - **因果機制**：不婚、晚婚、少子化、高齡獨居，加上自用住宅稅率與學區/節稅分戶誘因，造成嚴重的**「家戶碎裂化（Household Fragmentation）」**。即使總人口萎縮，拆戶效應仍源源不絕創造出 1~2 房小坪數的「名目剛需」，掩蓋了長期人口紅利枯竭的真相。
2. **矛盾二：空屋區域兩極化 (Bipolar Vacancy Distribution)**
   - **現象**：全國平均約 `9.3% ~ 9.5%` 的低度使用（用電）住宅（逾 85 萬宅）並非均勻分布。
   - **因果機制**：系統透過「近 5 年戶數年複合成長率 (CAGR)」對比「低度用電空屋率 + 待售新成屋（餘屋）存量」建構四象限矩陣，自動區分：
     - **都會蛋黃真剛需區**（高家戶流入、低空屋率、低餘屋）：具就業與軌道經濟支撐的實質自住市場。
     - **外圍重劃區投機囤積區**（高戶數成長但伴隨極高新成屋餘屋與空屋率）：建商推案過度集中、投資客預售轉手囤積之高賣壓泡沫區。
     - **偏鄉老化無人承接區**（戶數停滯或萎縮、高空屋率、低新建餘屋）：人口外流與屋齡老化導致之結構性閒置空屋。
3. **矛盾三：價格剛性與籌碼鎖死 (Price Rigidity & Capital Lock-in)**
   - **現象**：多數外圍重劃區空屋率與餘屋存量雙雙創高，但住宅價格指數與實價登錄單價中位數卻持續創歷史新高，呈現「高空置、高房價」並存的背離走勢。
   - **因果機制**：台灣不動產實質持有稅率極低（房屋稅、地價稅稅基遠低於市價），加上房地合一稅 2.0 閉鎖期（5 年內交易課徵 35%~45% 重稅）與長期通膨預期，使屋主與建商具備極高的持屋耐受力，形成**「寧空不租、寧空不降」的籌碼鎖死效應**。唯有透過持有稅改革（如囤房稅 2.0 逼出空屋）與交屋潮資金壓力疊加，才可能觸發流動性反轉。

---

## 2. 零成本與架構邊界驗證 (Zero-Cost Local First Protocol)

本專案嚴格遵守 **Zero-Cost Local First Protocol**，嚴禁引入任何收費 API、第三方付費 Proxy 或雲端託管資料庫（如 AWS RDS、BigQuery）。

| 系統層級 | 採用技術 / 資源名稱 | 授權 / 資料來源性質 | 需否綁卡 / 付費 API Key | 估算與實際成本 (TWD) |
| :--- | :--- | :--- | :--- | :--- |
| **資料來源層** | 政府資料開放平台 (`data.gov.tw`) / 內政部戶政司 / 內政部不動產資訊平台 | 政府開放資料授權條款 (Open Government Data License v1.0) | 否（100% 公開免費端點） | **$0 TWD** |
| **採集與清洗層** | Python 3.10+ (`httpx`, `pydantic`, Generator Streaming) | MIT / PSF 開源授權 | 否 | **$0 TWD** |
| **本地資料庫層** | SQLite 3 (`data/housing_analysis.db`) | Public Domain（本機單一檔案資料庫） | 否（零外部雲端相依） | **$0 TWD** |
| **前端戰情室層** | 本機互動式 Web 戰情室 (`dashboard/index.html`：Tailwind CSS + Apache ECharts 5 + 敘事引擎) | Apache 2.0 / MIT 開源授權 | 否（瀏覽器直接開啟或本機啟動） | **$0 TWD** |
| **總計成本** | **全棧本地化自主分析架構** | **100% 免費公開資料與開源套件** | **完全免註冊、免綁卡** | **$0 TWD** |

---

## 3. 官方公開免費端點清單 (Official Public Data Endpoints)

系統串流採集並對齊以下政府官方公開端點（內建公開 API 分頁擷取與內政部統計公告基準校準雙軌容錯機制）：

| 資料維度 | 資料集名稱 | 主管機關 | 核心擷取欄位 | 公開端點 URL / 資料集識別碼 |
| :--- | :--- | :--- | :--- | :--- |
| **1. 低度使用(用電)住宅與待售新成屋** | 低度使用(用電)住宅宅數及比率統計、新建餘屋(待售)住宅統計 | 內政部國土管理署 / 不動產資訊平台 | 統計年、縣市代碼、鄉鎮市區代碼、住宅稅籍數 (`housing_stock`)、低度使用住宅數 (`low_use_count`)、空屋率 (`vacancy_rate`)、待售新成屋宅數 (`unsold_new_housing`) | • 低度使用住宅資料集：`https://data.gov.tw/dataset/157290`<br>• 新建餘屋待售資料集：`https://data.gov.tw/dataset/157291`<br>• 不動產資訊平台公開查詢端點：`https://pip.moi.gov.tw/V3/E/SCRE0201.aspx` |
| **2. 戶口結構與家戶碎裂指標** | 各鄉鎮市區人口數、戶數及平均每戶人口數統計 | 內政部戶政司全球資訊網 | 統計年、縣市代碼、鄉鎮市區代碼、總人口數 (`population`)、總戶數 (`households`)、平均每戶人口數 (`avg_household_size`) | • 內政部戶政司 OAS API：`https://od.moi.gov.tw/api/v1/rest/datastore/301000000A-000082-045`<br>• 開放資料集：`https://data.gov.tw/dataset/8410`<br>• 戶政司人口資料庫：`https://www.ris.gov.tw/app/portal/346` |
| **3. 住宅價格指數與成交單價中位數** | 住宅價格指數、實價登錄各行政區住宅成交單價中位數 | 內政部地政司 / 不動產資訊平台 | 統計年、縣市代碼、鄉鎮市區代碼、住宅價格指數 (`price_index`, 基期=100)、實價登錄單價中位數 (`median_unit_price_ping`, 萬元/坪) | • 住宅價格指數資料集：`https://data.gov.tw/dataset/130349`<br>• 不動產平台價格指數端點：`https://pip.moi.gov.tw/V3/E/SCRE0301.aspx` |
| **4. 內政部標準行政區代碼表** | 省市縣市鄉鎮市區代碼對照表 | 內政部戶政司 / 主計總處 | 縣市代碼 (`county_code`)、縣市名稱 (`county_name`)、鄉鎮市區代碼 (`town_code`)、鄉鎮市區名稱 (`town_name`) | • 開放資料集：`https://data.gov.tw/dataset/7441`<br>• OAS API：`https://od.moi.gov.tw/api/v1/rest/datastore/301000000A-000605-071` |

---

## 4. 資料庫 Schema 與特徵工程設計 (`data/housing_analysis.db`)

SQLite 資料庫啟用 `WAL (Write-Ahead Logging)` 與 `FOREIGN_KEYS = ON`，核心結構包含以下資料表：

### 4.1 斷點續傳狀態表 (`ingestion_checkpoints`)
```sql
CREATE TABLE IF NOT EXISTS ingestion_checkpoints (
    task_name       TEXT NOT NULL,
    year            INTEGER NOT NULL,
    county_code     TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('PENDING', 'RUNNING', 'COMPLETED', 'FAILED')),
    last_offset     INTEGER NOT NULL DEFAULT 0,
    records_saved   INTEGER NOT NULL DEFAULT 0,
    error_message   TEXT,
    updated_at      TEXT NOT NULL,
    PRIMARY KEY (task_name, year, county_code)
);
```

### 4.2 標準行政區參照表 (`ref_admin_districts`)
```sql
CREATE TABLE IF NOT EXISTS ref_admin_districts (
    county_code     TEXT NOT NULL,
    county_name     TEXT NOT NULL,
    town_code       TEXT NOT NULL PRIMARY KEY,
    town_name       TEXT NOT NULL,
    region_group    TEXT NOT NULL -- 六都核心 / 新興重劃熱區 / 科技園區外溢 / 非六都傳統與偏鄉
);
```

### 4.3 多源整合與特徵工程寬表 (`housing_macro_insights`)
以 `(year, county_code, town_code)` 作為**複合唯一主鍵 (Composite Primary Key)**，整合三大來源並寫入衍生特徵指標：
```sql
CREATE TABLE IF NOT EXISTS housing_macro_insights (
    year                        INTEGER NOT NULL,
    county_code                 TEXT NOT NULL,
    county_name                 TEXT NOT NULL,
    town_code                   TEXT NOT NULL,
    town_name                   TEXT NOT NULL,
    -- [維度一：人口與家戶結構]
    population                  INTEGER NOT NULL CHECK (population > 0),
    households                  INTEGER NOT NULL CHECK (households > 0),
    avg_household_size          REAL NOT NULL CHECK (avg_household_size >= 1.0 AND avg_household_size <= 10.0),
    -- [維度二：空屋率與待售新成屋存量]
    housing_stock               INTEGER NOT NULL CHECK (housing_stock > 0),
    low_use_count               INTEGER NOT NULL CHECK (low_use_count >= 0),
    vacancy_rate                REAL NOT NULL CHECK (vacancy_rate >= 0.0 AND vacancy_rate <= 100.0),
    unsold_new_housing          INTEGER NOT NULL CHECK (unsold_new_housing >= 0),
    -- [維度三：價格指數與中位數單價]
    price_index                 REAL NOT NULL CHECK (price_index > 0),
    median_unit_price_ping      REAL NOT NULL CHECK (median_unit_price_ping > 0),
    -- [Phase 2 特徵工程指標 (Feature Engineering)]
    household_cagr_5y           REAL NOT NULL DEFAULT 0.0, -- 近5年戶數年複合成長率 (%)
    population_change_5y        REAL NOT NULL DEFAULT 0.0, -- 近5年人口增減率 (%)
    household_shrink_rate       REAL NOT NULL DEFAULT 0.0, -- 家戶人口縮小率 (%)
    price_growth_5y             REAL NOT NULL DEFAULT 0.0, -- 近5年房價漲幅 (%)
    vacancy_pressure_index      REAL NOT NULL DEFAULT 0.0, -- 空屋壓力係數 (結合空屋率、待售新成屋占比與家戶增速之綜合指標)
    quadrant_category           TEXT NOT NULL,             -- 四象限分類 (Q1_投機囤積高壓區 / Q2_老化空置偏鄉區 / Q3_穩健成熟平衡區 / Q4_人口紅利真剛需區)
    narrative_diagnosis         TEXT NOT NULL,             -- 自動生成之決策診斷文字
    updated_at                  TEXT NOT NULL,
    PRIMARY KEY (year, county_code, town_code),
    FOREIGN KEY (town_code) REFERENCES ref_admin_districts(town_code)
);

CREATE INDEX IF NOT EXISTS idx_macro_county_year ON housing_macro_insights (county_code, year);
CREATE INDEX IF NOT EXISTS idx_macro_quadrant ON housing_macro_insights (year, quadrant_category);
```

### 4.4 特徵工程公式定義 (Feature Engineering Formulas)
1. **戶數年複合成長率 (`household_cagr_5y`)**：
   $$\text{CAGR}_{5y} = \left( \left( \frac{\text{Households}_t}{\text{Households}_{t-5}} \right)^{\frac{1}{5}} - 1 \right) \times 100\%$$
2. **家戶人口縮小率 (`household_shrink_rate`)**：
   $$\text{ShrinkRate}_{5y} = \left( \frac{\text{AvgSize}_{t-5} - \text{AvgSize}_t}{\text{AvgSize}_{t-5}} \right) \times 100\%$$
3. **空屋壓力係數 (`vacancy_pressure_index`)**：
   結合靜態低度用電比率、動態新建餘屋衝擊與家戶去化動能：
   $$\text{VPI} = \frac{\text{VacancyRate}_t + 2.5 \times \left(\frac{\text{UnsoldNew}_t}{\text{HousingStock}_t} \times 100\right)}{\max(0.5, 1 + 0.25 \times \text{CAGR}_{5y})}$$

---

## 5. 核心防護規範與本機專案結構

### 5.1 Python 套件相依性 (`requirements.txt`)
- `httpx>=0.25.0`：受控 HTTP 客戶端與分塊串流讀取
- `pydantic>=2.5.0`：強型別實體、參照與域完整性驗證
- `psutil>=5.9.0`：即時監控系統程序記憶體（強制 `< 512 MB`）
- `pytest>=7.4.0`：Phase 4 自動化驗收測試套件
- `sqlite3`：Python 標準庫內建本地資料庫引擎

### 5.2 四大工程防線規格
1. **Memory Guard (`<= 512 MB`)**：嚴禁全量載入巨量 JSON/CSV，採 `$top=500&$skip=...` 分頁與 Python Generator 串流，每滿 `500` 筆執行 `db.commit()` 並釋放記憶體。
2. **Rate Limiting & Anti-Banning**：單一主機上限 `30 req/min`，每次請求強制隨機延遲 `1.5 ~ 3.5 秒`；遇 `429/503` 依 `2s, 4s, 8s, 16s, 32s` 指數退避重試，連續失敗 3 次強制冷卻 `60 秒`。
3. **Stateful Checkpoints**：以 `(task_name, year, county_code)` 紀錄狀態，中斷重啟時自動略過 `COMPLETED` 批次。
4. **Data Integrity & Dead-Letter Log**：違反空屋率 (`0~100%`)、每戶人口 (`1.0~10.0`) 或正整數約束之髒資料，全數攔截記錄至 `logs/integrity_errors.log` 並跳過該筆，保障管線零崩潰。

### 5.3 本地專案檔案結構
```text
11_BMI/
├── ARCHITECTURE.md                  # [Phase 0] 架構、Schema、特徵工程與 $0 成本宣告書
├── README.md                        # [Phase 4] 一鍵啟動指令與白話商業解釋指南（顧問展示與教學用）
├── requirements.txt                 # [Phase 1] 開源相依套件清單
├── run_pipeline.py                  # [Phase 2] 多源採集、特徵工程與資料匯出主控腳本
├── core/
│   ├── __init__.py
│   ├── checkpoint.py                # [Phase 1] SQLite 斷點續傳控制器
│   └── memory_guard.py              # [Phase 1] 512MB 記憶體防爆守衛
├── ingestion/
│   ├── __init__.py
│   ├── client.py                    # [Phase 1] 受控 HTTP 客戶端 (Jitter + Exponential Backoff)
│   └── fetch_pipeline.py            # [Phase 2] 多源分頁串流採集、清洗與特徵工程管線
├── models/
│   ├── __init__.py
│   ├── admin_codes.py               # [Phase 1] 內政部標準行政區代碼對照表
│   └── schema.py                    # [Phase 1] Pydantic 完整性驗證與髒資料攔截器
├── storage/
│   ├── __init__.py
│   └── database.py                  # [Phase 1] SQLite 儲存引擎與 500 筆批次 Commit 管理器
├── data/
│   ├── housing_analysis.db          # [Phase 1/2] 本機 SQLite 資料庫
│   └── dashboard_data.js            # [Phase 2/3] 供前端戰情室免伺服器直連讀取之結構化數據包
├── logs/
│   ├── pipeline.log                 # 管線執行日誌
│   └── integrity_errors.log         # [Phase 1/2] 異常值與髒資料攔截紀錄
├── dashboard/
│   └── index.html                   # [Phase 3] 具「動態洞察解讀面板」之互動式深色戰情室
└── tests/
    └── test_verification.py         # [Phase 4] 記憶體 <512MB、斷點續傳與完整性驗收測試
```
