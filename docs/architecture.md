# 🏗️ InvestBot 데이터 아키텍처 & 네이밍 컨벤션 명세서

본 문서는 **InvestBot** 시스템의 하이브리드 데이터 파이프라인, 메달리온 아키텍처 적용 기준, 물리적 DB 설계 전략 및 데이터 네이밍 컨벤션을 다룹니다.

---

## 📌 1. 데이터 아키텍처 개요 (Overview)

InvestBot은 **실시간 매매 집행의 정시성**과 **대용량 과거 시계열 데이터 분석의 효율성**을 동시에 달성하기 위해 **하이브리드 Dual-Layer 아키텍처**를 채택했습니다.

* **실시간 영역 (Service Layer - MySQL OLTP)**:
  * 5분 주기로 동작하며, 최신 시세(`s_market_ohlcv`)는 30분 슬라이딩 윈도우로, 누적 이력(`s_market_ohlcv_history`)은 장 마감 후 S3 이관 전까지만 MySQL에 보관합니다.
  * DB 메모리 및 I/O 부하를 최적화하여 트레이딩 런타임 상태 판단 및 주문 실행을 타이트하게 수행합니다.
* **분석 영역 (Data Lakehouse Layer - AWS S3 OLAP)**:
  * 하루 1회 장 마감 후(15:45 KST) 배치 작업을 통해 pandas 기반의 **Data Quality Gate**를 거친 데이터만 이관합니다.
  * 장기 시계열 데이터를 영구 보존하고 이후 분석에 활용합니다.

---

## 🏛️ 2. 메달리온 아키텍처 & 저장소 구분 (Medallion Architecture)

| 저장소 (Storage) | DB / Layer | 데이터 성격 | 주요 역할 |
| :--- | :--- | :--- | :--- |
| **MySQL**¹ | `trading_prod` | OLTP / Staging | 실시간 시세 수집, 30분 슬라이딩 윈도우, 계좌·주문·체결 상태 관리 |
| **AWS S3** | `dw_trading_bronze` | OLAP (Raw Lake) | DQ Gate 검증을 통과한 원천 데이터의 일별 파티션 영구 보존 |
| **AWS S3** | `dw_trading_gold` | OLAP (Data Mart) | 당일 체결 내역과 수집 시세 데이터를 결합한 스타 스키마 기반의 성과 분석 마트 (예정) |

¹ RDS 대신 EC2 내부 직접 설치 방식 채택. 근거는 `engineering_decisions.md` 9번 항목 참고.

---


## 🔄 3. 데이터 생애주기 & 파이프라인 단계 (Data Lifecycle & Flow)
```text
[dag_market] 평일 5분 주기
  Kiwoom API ──► d_market_asset_master, s_market_ohlcv
  s_market_ohlcv ──(UPSERT)──► s_market_ohlcv_history (MySQL, 이관 전까지 당일 보관)
        │
        ▼ Dataset 트리거 (+ 평일 15:10·15:15)
[dag_trading]
  Kiwoom 계좌·체결 조회 ──► s_trading_account, s_trading_signal
  밴드 API 호출         ──► f_trading_asset_band, f_trading_asset_band_history
  주문 제출·정정·취소    ──► s_trading_signal

[dag_dw_migration] 평일 15:45 KST
  s_market_ohlcv_history ──► DQ Gate (pandas) ──► dw_trading_bronze (S3)
  S3 이관 확인 후 ──► MySQL 당일 partition_date DROP
```

### 파이프라인 단계별 세부 명세

| 단계 | DAG | 주기 | 주요 작업 | 대상 테이블 / API |
| :--- | :--- | :---: | :--- | :--- |
| 수집 | `dag_market` | 5분 | 종목 마스터(1회/일) 및 최근 30분(5분봉 7개) OHLCV 수집 | `d_market_asset_master`<br>`s_market_ohlcv`<br>`s_market_ohlcv_history` |
| 상태 반영 | `dag_trading` | 분봉 적재 시 | 잔고·예수금, 미체결·체결 조회 결과 반영 | `s_trading_account`<br>`s_trading_signal` |
| 밴드 조회 | `dag_trading` | 분봉 적재 시 | 최근 시세를 보내 밴드 API 응답 수신·기록 | 밴드 API<br>`f_trading_asset_band`<br>`f_trading_asset_band_history` |
| 주문 실행 | `dag_trading` | 분봉 적재 시 + 15:10·15:15 | 신규 주문, 정정·취소, 장마감 청산 및 주문 상태 기록 | Kiwoom 주문 API<br>`s_trading_signal` |
| 검증·이관 | `dag_dw_migration` | 1회/일(15:45) | pandas DQ Gate 후 S3 적재·Glue 등록 | `dw_trading_bronze` |
| Purge | `dag_dw_migration` | 1회/일 | 이관 완료한 당일 파티션만 DROP | `s_market_ohlcv_history` |

---

## 🏷️ 4. 데이터 네이밍 컨벤션 (Naming Conventions)

> MySQL 테이블 DDL은 `src/common/sql/ddl/`에 테이블당 한 파일로 둔다(여러 서비스가 함께 쓰는 테이블이라 서비스별 `sql/`이 아닌 common에 위치).

> 아래 접두사/접미사 체계는 Kimball 방법론의 Dimension/Fact/Staging 개념을 참고하여, 본 프로젝트의 서비스 구조(마켓 데이터 수집·트레이딩·DW 이관)에 맞게 직접 설계했습니다.

### 1) 테이블 네이밍 규칙 (`[접두사]_[서비스명]_[본문]_[이력(선택)]`)

#### 🔹 접두사 (Prefix): 데이터 성격 및 역할
* **`d_` (Dimension - 기준 정보)**: 변경 주기가 길고 분석/조회의 기준이 되는 마스터 데이터
  * *예시*: `d_market_asset_master` (종목 마스터), `d_market_calendar` (거래일 캘린더)
* **`s_` (Stage / Source - 원천 로그)**: 외부 API나 시스템 내부 이벤트에서 발생한 원천 데이터
  * *예시*: `s_market_ohlcv` (시세 Staging), `s_trading_signal` (주문 시그널)
* **`f_` (Fact - 집계/가공 데이터)**: 비즈니스 로직 연산을 거쳐 가공된 핵심 지표 데이터
  * *예시*: `f_trading_asset_band` (밴드 API 응답)

#### 🔹 접미사 (Suffix): 데이터 적재 행위 및 시점 상태
* **원형 (Overwrite/Latest)**: 별도의 접미사를 붙이지 않으며, 현재 시점의 최신 상태만 유지/갱신함을 의미합니다.
  * *예시*: `f_trading_asset_band`
* **`_history` (Insert/UPSERT)**: 최신 상태 테이블명 뒤에 명시하며, 시계열 스냅샷 및 이력이 누적되는 테이블임을 나타냅니다.
  * *예시*: `s_market_ohlcv_history`

---

### 2) Airflow DAG 및 Task 네이밍 규칙

* **DAG ID**: 서비스 도메인 단위로 명확하게 1:1 매핑하여 명명합니다.
  * `dag_market`: 마켓 데이터 수집 및 마스터 관리 서비스
  * `dag_trading`: 계좌·주문 상태 반영, 밴드 API 호출 및 주문 실행 서비스
  * `dag_dw_migration`: Data Quality Gate 검증 및 S3 이관 서비스
* **Task ID**: `[행위]_[테이블명 또는 목적]` 형태의 소문자 snake_case를 사용합니다.
  * *예시*: `gate_market_window`, `fetch_s_market_ohlcv`, `insert_s_market_ohlcv_history`

### 3) SQL 파일 네이밍 규칙

* **기본**: 태스크 하나가 쿼리 하나만 쓰면 SQL 파일 이름을 Task ID와 같게 둡니다.
  * *예시*: `extract_s_market_ohlcv_history`
* **예외**: 태스크 하나가 여러 쿼리를 쓰거나 여러 태스크가 같은 쿼리를 함께 쓰면 `<동작>_<테이블명>_<조건>`으로 짓습니다. 조건은 필요할 때만 붙입니다.
  * *예시*: `update_s_trading_signal_status`, `select_s_trading_account_held`

---

## 🛡️ 5. 데이터 품질 검증 관문 & Purge 정책 (DQ Gate & Purge)
### 1) pandas 기반 Data Quality Gate 검증 항목
S3 DW 적재 전 배치 파이프라인에서 다음 4가지 핵심 조건 검증을 통과해야만 DW 이관 및 MySQL Purge가 진행됩니다.
- Null Check: asset_code, market_time, close_price 등 필수 필드 결측치 존재 여부
- Duplicate Check: 동일 (asset_type, asset_code, market_time) 복합키 중복 적재 여부
- Range Check: close_price <= 0 또는 volume < 0 등 금융 데이터 유효 범위 이탈 여부
- Gap Check: 거래 시간 내 5분 단위 연속성 유실(Gap) 비율 모니터링

### 2) MySQL Purge 정책
- 실행 시점: dag_dw_migration이 평일 1회(장마감 직후, 15:45 KST) 실행되며, 그 run이 방금 S3로 이관 완료한 당일 partition_date 파티션만을 대상으로 합니다.
- 실행 방식: s_market_ohlcv_history 파티션 중 작업일 partition_date만 수행. 아직 S3로 이관되지 않은 과거 파티션은 대상에서 제외합니다.(미이관 데이터 유실 위험 차단)