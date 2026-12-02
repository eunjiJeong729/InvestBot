# 🔄 DAG 상세 명세 및 스케줄링 정책

## 1. `dag_market` (마켓 데이터 공급)

* **스케줄**: `CronTriggerTimetable("*/5 8-15 * * 1-5")` (평일 08:00~15:55 KST, 5분 슬롯. `logical_date` = 실행 시각)
* **Task Workflow**:
```text
gate_fetch_d_market_asset_master → fetch_d_market_asset_master
gate_market_window → gate_asset_master_ready → fetch_s_market_ohlcv → insert_s_market_ohlcv_history
```
### Task 상세 역할
| Task | 설명 |
| :--- | :--- |
| `fetch_d_market_asset_master` | Kiwoom 종목 마스터 수집 → `d_market_asset_master` (TRUNCATE+INSERT) |
| `fetch_s_market_ohlcv` | 슬롯 기준 최신 7개 5분봉 fetch → `s_market_ohlcv` (Staging & Trading master) |
| `insert_s_market_ohlcv_history` | Staging → `s_market_ohlcv_history` UPSERT (일별 파티션). 완료 시 Dataset `s_market_ohlcv_history` 갱신 → `dag_trading` 트리거 |

### Gate 정책 (KST, `logical_date` 기준)

| Gate | 통과 조건 | skip 사유 |
| :--- | :--- | :--- |
| `gate_fetch_d_market_asset_master` | 거래일 & (08:10 정규 실행 또는 08:15~08:55 당일 미갱신 시 재시도) | `not_a_trading_day`, `missing_calendar_row`, `outside_asset_master_window`, `asset_master_already_updated_today` |
| `gate_market_window` | 거래일 & 09:00~15:35, 15:21부터 15:29(동호가) 제외 | `not_a_trading_day`, `missing_calendar_row`, `outside_market_window`, `closing_duplicate_window_1521_1529` |
| `gate_asset_master_ready` | 09:00 이후 & 당일 `d_market_asset_master` 갱신 완료 | `before_ohlcv_window_0900`, `asset_master_stale` |

* 거래일 판단(`not_a_trading_day`)은 `weekday()` 계산이 아니라 `d_market_calendar`
  테이블 조회 기준이다. 주말·법정공휴일·대체공휴일·KRX 연말 폐장(12/31)을
  하나의 판단 기준으로 통합한다.
* `d_market_calendar`는 `dag_market`이 채우지 않는다. `exchange_calendars`
  (XKRX)로 계산해 `scripts/load_d_market_calendar.py`를 연 1회 또는 임시공휴일
  발표 시 수동 실행해 채운다. 해당 날짜 행이 없으면 게이트는
  `missing_calendar_row`로 skip하며, 이는 재적재가 필요하다는 신호다.
* 15:30~15:35 구간은 실제 세션 시간이 아니라, 마지막 봉(15:30)의 확정값을
  UPSERT로 수집하기 위해 추가로 열어둔 구간이다.

---

## 2. `dag_dw_migration` (DW 이관 — MySQL → S3 Bronze)

* **스케줄**: `CronTriggerTimetable("45 15 * * 1-5")` (평일 15:45 KST — 장 마감 직후. `logical_date` = 실행 시각)
* **Task Workflow**:
```text
gate_trading_day → extract_s_market_ohlcv_history → gate_dq_s_market_ohlcv_history
  → convert_s_market_ohlcv_history → upload_s_market_ohlcv_history
  → gate_glue_registration_s_market_ohlcv_history → register_glue_partition_s_market_ohlcv_history
upload_s_market_ohlcv_history → purge_s_market_ohlcv_history
```

### Task 상세 역할

| Task | 설명 |
| :--- | :--- |
| `extract_s_market_ohlcv_history` | ``source_table``(기본 `s_market_ohlcv_history`)에서 당일 `partition_date` 구간 추출 → 로컬 Parquet |
| `gate_dq_s_market_ohlcv_history` | pandas DQ Gate (Null/중복/범위/시간 갭). 실패 시 downstream 차단 |
| `convert_s_market_ohlcv_history` | pyarrow 스키마 정규화 → `data.parquet` + S3 manifest |
| `upload_s_market_ohlcv_history` | 1일 1 PUT |
| `register_glue_partition_s_market_ohlcv_history` | Glue Data Catalog에 당일 파티션 등록 (테이블이 없으면 생성, 이미 등록된 파티션은 skip) |
| `purge_s_market_ohlcv_history` | S3 이관 완료한 ``partition_date`` 파티션만 MySQL `DROP PARTITION` |

### Gate 정책 (KST, `logical_date` 기준)

| Gate | 통과 조건 | skip 사유 |
| :--- | :--- | :--- |
| `gate_trading_day` | 거래일 (`d_market_calendar.is_market_open`) | `not_a_trading_day`, `missing_calendar_row`, `missing_logical_date` |
| `gate_dq_s_market_ohlcv_history` | 추출 Parquet DQ 통과 | skip이 아닌 **태스크 failed**로 처리(재시도 없음): `missing_extracted_parquet`, `DQ Gate failed: ...` |
| `gate_glue_registration_s_market_ohlcv_history` | `run_glue_registration=true` | `glue_registration_disabled_by_config` |

* DQ Gate는 PySpark가 아닌 **pandas**로 구현 (1일 배치 규모 고려).
* S3/Glue 파티션 키는 `partition_year → partition_month → partition_date` 3단 계층. parquet는 하루 1파일.
* devcontainer에서는 **moto_server** (`http://moto:5000`)로 S3 업로드·Glue 파티션 등록까지 E2E 검증 가능.
* EC2(Docker)에서 실제 S3 업로드 및 Glue 파티션 등록까지 연동 검증 완료.
* E2E 테스트는 `s_market_ohlcv_history_test` 테이블에서 실행되며 실 데이터(`s_market_ohlcv_history`)는 전혀 조회/수정되지 않음.
* ⚠️ **운영 주의사항**: `INVESTBOT_CONFIG`는 DAG import 시점에 1회 로드 및 고정되며 실 데이터 `s_market_ohlcv_history`를 바라보는 라이브 config로 기동된 Airflow에서는 이 DAG를 수동 트리거할 경우 실 데이터 파티션을 그대로 `DROP`할 수 있음.
* 안전한 검증 절차: ① `export INVESTBOT_CONFIG=configs/dev/e2e.json` 후 Airflow를 기동 → ② `python scripts/seed_e2e_test_data.py`로 더미 데이터 생성 → ③ Airflow UI에서 `dag_dw_migration`을 수동 트리거.

---

## 3. `dag_trading` (주문 실행)

* **스케줄**: `DatasetOrTimeSchedule` — `dag_market`의 분봉 적재 완료(Dataset `s_market_ohlcv_history`) 또는 `CronTriggerTimetable("10,15 15 * * 1-5")` (평일 15:10·15:15 KST). `max_active_runs=1`
* **Task Workflow**:
```text
gate_trading_day → gate_market_window_trading → gate_kill_switch
  → fetch_s_trading_signal → fetch_s_trading_account → choose_execution_state
  → submit_new_buy | manage_pending_buy | setup_sell_order | manage_pending_sell | submit_eod_liquidation | log_noop
```

### Task 상세 역할

| Task | 설명 |
| :--- | :--- |
| `fetch_s_trading_signal` | Kiwoom 미체결·체결 조회 결과를 `s_trading_signal`에 반영 |
| `fetch_s_trading_account` | Kiwoom 잔고·예수금 조회 → `s_trading_account` (TRUNCATE+INSERT) |
| `choose_execution_state` | 계좌·주문 상태와 실행 시각으로 다음에 실행할 Task 하나를 선택 |
| `submit_new_buy` | 밴드 API에서 종목과 가격을 받아 신규 매수 주문 (14:30 전까지) |
| `manage_pending_buy` | 체결되지 않은 매수 주문을 정정 또는 취소 |
| `setup_sell_order` | 보유 종목에 매도 주문 |
| `manage_pending_sell` | 체결되지 않은 매도 주문을 정정, 또는 취소 후 시장가 매도 |
| `submit_eod_liquidation` | 15:10 이후 미체결 주문을 취소하고 보유 종목을 시장가로 청산 |
| `log_noop` | 실행할 작업이 없을 때 사유만 로그에 기록 |

### Gate 정책 (KST, `logical_date` 기준)

| Gate | 통과 조건 | skip 사유 |
| :--- | :--- | :--- |
| `gate_trading_day` | 거래일 (`d_market_calendar.is_market_open`) | `not_a_trading_day`, `missing_calendar_row`, `missing_schedule_slot` |
| `gate_market_window_trading` | 09:30~15:15 | `outside_trading_window`, `missing_schedule_slot` |
| `gate_kill_switch` | 설정 `kill_switch=false` | `kill_switch_on` |

* 밴드 계산은 별도 API에서 하며 이 DAG는 최근 시세를 보내 받은 밴드로 주문한다. 받은 밴드는 `f_trading_asset_band`(최신), `f_trading_asset_band_history`(이력)에 기록한다.
* 15:10·15:15 시간 트리거는 `dag_market`이 실패하거나 skip된 날에도 장마감 청산이 실행되도록 하기 위함이다.