# 📈 InvestBot

> **Kiwoom API 기반의 준실시간 마켓 데이터 수집, 주문 실행 및 S3 Data Lakehouse 이관을 담당하는 Airflow 기반 데이터 파이프라인입니다.**
> 
> 증권사 API 호출 제한이나 네트워크 오류로 수집이 늦어지거나 누락되어도 다음 실행에서 누락된 구간이 자동으로 채워지도록 만들었습니다. 매번 최근 30분치를 다시 받아 덮어쓰는 방식(**Sliding Window + UPSERT**)이라 멱등성을 유지합니다.
>
> 테이블 네이밍 컨벤션, DAG/Task 구조, 메달리온 계층 설계까지 처음부터 직접 정의했습니다.

**🔴 이 저장소는 주문 실행 구조를 보여주기 위한 개인 프로젝트이며 투자 권유나 매매 전략을 담고 있지 않습니다. 가격 기준(밴드)은 별도 비공개 API에서 계산합니다.**

---

## 📌 1. DAG 개발 및 파이프라인 현황

| 서비스 도메인 | 대표 DAG ID | 스케줄 주기 | 현재 상태 | 주요 역할 |
| :--- | :--- | :--- | :---: | :--- |
| **마켓 데이터 공급** | `dag_market` | 평일 08:00~15:55 KST (5분 슬롯) | **`완료`** | Kiwoom API 종목 마스터 갱신 및 5분봉 OHLCV 수집/이력 적재 |
| **주문 실행** | `dag_trading` | 분봉 적재 완료 시(Dataset) + 평일 15:10·15:15 KST | **`완료`** | 계좌·체결 상태 반영, 밴드 API 호출, 주문 실행 및 장마감 청산 |
| **DW 이관 (S3)** | `dag_dw_migration` | 평일 15:45 KST (장 마감 직후) | **`완료`** | pandas DQ Gate 검증 후 S3 Bronze 적재 및 Glue 파티션 등록 |

👉 자세한 DAG 동작 등 세부 사항은 [docs/dags.md](docs/dags.md)를 참고하세요.

---

## 🏗️ 2. 전체 시스템 아키텍처 (Summary)
```text
[External]                 [Service Layer: MySQL (OLTP)]                  [DW Layer: S3 (OLAP)]
Kiwoom API
│
├─ (평일 1회/08:10 KST) ───► d_market_asset_master (종목 마스터 갱신)
│
├─ (5분 주기)           ───► s_market_ohlcv (30분 Sliding Window Staging)
│                               │
│                               ▼ (UPSERT)
│                          s_market_ohlcv_history (이관 전까지 당일 보관)
│                               │
│                               ▼ Dataset Trigger (+ 평일 15:10·15:15)
│                          [dag_trading] ──► 계좌·체결 반영 / 밴드 API 호출 / 주문 실행
│
└─ (평일 15:45 KST)     ───► [Data Quality Gate (pandas)]               ──► dw_trading_bronze (S3)
```
👉 자세한 데이터 아키텍처 및 네이밍 규칙은 [docs/architecture.md](docs/architecture.md)를 참고하세요.

---

## 💻 3. 기술 스택 & 저장소 구조

* **Language & Core**: Python 3.12, Apache Airflow 2.x, pandas, pyarrow
* **Database & Storage**: MySQL 8.x (OLTP), AWS S3 (Data Lakehouse)
* **API & Infra**: Kiwoom REST API, Docker, AWS EC2 · IAM Role · boto3, moto(로컬 AWS 목킹), Dev Containers(개발환경)

```text
.
├── .devcontainer/    # VS Code/Cursor Dev Container (Airflow UI 8080 포워딩)
├── configs/          # 환경별 런타임 프로파일 (secrets 경로, env, Airflow, target universe)
├── .secrets/         # 크리덴셜 (*.example.json 활용)
├── data/             # 실행 시 자동 생성되는 런타임 산출물 (gitignore — Airflow 상태, dw_migration 임시 parquet 등)
├── docs/             # 설계 문서, 상세 DAG 명세 등
├── infra/            # HTTP, MySQL, S3 등 공통 인프라 클라이언트
├── src/
│   ├── common/       # entity, config, logging, 공통 API client(Kiwoom, 밴드 API) 유틸, MySQL 테이블 DDL(sql/ddl/)
│   ├── market/       # [완료] dag_market 및 fetch/insert task
│   ├── trading/      # [완료] dag_trading 및 주문 task
│   └── dw_migration/ # [완료] dag_dw_migration
├── docker/           # Dockerfile, compose, entrypoint
├── scripts/          # 실행 헬퍼
├── setup.sh          # EC2 배포 (Docker 설치 + compose 기동)
├── requirements.txt
└── requirements-dev.txt  # devcontainer용 (moto 포함)
```
---
## 📚 4. 프로젝트 문서 목차
- 🏗️ 데이터 아키텍처 & 네이밍 컨벤션
- ⚡ 핵심 엔지니어링 의사결정 및 시스템 최적화 리포트
- 🔄 DAG별 세부 명세 및 Gate 정책
---
## ⚡ 5. 핵심 엔지니어링 의사결정 & 시스템 최적화 (Key Engineering Decisions)

### 1. API Rate Limit과 Airflow 지연 간의 연쇄 병목 차단
- **Problem & Constraint:** 키움 REST API는 TR별 초당 호출 한도가 상이하며(국내주식
  실전 기준 초당 5회), 현재 사용 중인 모의투자 계좌는 이보다 제한적인 초당 1회가
  적용됨. 이 제약 하에서 Airflow 지연 발생 시 연쇄 병목 발생.
- **Decision:** Catchup 순차 실행 대신 Dynamic Sliding Window(최신 30분) + UPSERT 기법 채택.
- **Result:** 정시 실행률 확보 및 과거 갭 데이터 자가 복구 구현.

### 2. 1분봉 대신 5분 집계봉 채택 및 결측 처리 기준
- **Problem & Constraint:** 1분봉은 노이즈가 많아 후속 밴드 분석에 불리. 저유동성 종목은
  5분 구간 내 일부 1분봉이 존재하지 않는 경우 발생.
- **Decision:** 1분봉 5개를 묶어 5분봉 하나로 집계(open/high/low/close/volume). 거래가 없어 비어 있는
  1분봉은 따로 채우지 않고 실제 체결된 분봉만으로 집계.
- **Result:** 노이즈 완화로 분석 입력 품질 향상, 결측으로 인한 불필요한 수집 실패/skip 없이 안정 적재.

### 3. 서비스 확장을 고려한 모듈 분리 기준 수립
- **Problem & Constraint:** 후속 서비스(`dag_trading`, `dag_dw_migration`) 추가를 앞두고, 아직 쓰일지
  모르는 코드를 미리 공통 모듈로 생성할지, task마다 따로 구현할지 결정 필요.
- **Decision:** Task 경계는 "부분 실패 시 함께 재시도되어야 하는 범위"로, 코드 재사용은
  "실제 재사용 근거가 있는가"로 별도 기준을 세워 분리 (YAGNI 원칙).
- **Result:** 재사용 근거가 확인된 로직만 선별적으로 공통화해 실질적 코드 중복 감소, 근거 없는 부분은
  추상화를 보류해 후속 서비스 요구사항 확정 전 잘못된 추상화를 만들었다가 되돌리는 재작업 비용 방지.

### 4. 밴드 계산 로직과 주문 실행의 분리
- **Problem & Constraint:** 매매 기준(밴드)을 계산하는 로직과 증권사 API에 맞춰 주문을 내고 관리하는 로직은
  바뀌는 주기와 성격이 다름.
- **Decision:** 밴드 계산은 별도 API로 분리하고, `dag_trading`은 최근 시세를 보내고 밴드를 받는
  요청·응답 형식만 알도록 설계.
- **Result:** 밴드 로직과 주문 실행 코드를 따로 바꿀 수 있게 되었고, 별도 API와 연동해 모의투자 계좌에서
  밴드 호출부터 주문·체결 반영까지 한 흐름으로 확인.

👉 문제 원인 및 코드 레벨의 해결 과정은 [docs/engineering_decisions.md](docs/engineering_decisions.md)에서 확인할 수 있습니다.

---
## 🚀 6. 시작하기 <sub>(직접 실행해보고 싶은 분만)</sub>
### 사전 요구사항

- Docker (Dev Container 사용 시)
- MySQL 8.x
- Kiwoom REST API 앱 키 (`KIWOOM_APP_KEY`, `KIWOOM_SECRET_KEY`)

### 1. 클론

```bash
git clone <repository-url>
cd InvestBot
pip install -r requirements-dev.txt   # devcontainer / 로컬 개발
```

### 2. Secrets 설정

example 파일을 복사한 뒤 값을 채웁니다.

```bash
mkdir -p .secrets/dev/debug
cp .secrets/mysql.example.json .secrets/dev/debug/mysql.json
cp .secrets/broker.example.json .secrets/dev/debug/broker.json
cp .secrets/aws.example.json .secrets/dev/debug/aws.json
cp .secrets/band_api.example.json .secrets/dev/debug/band_api.json
```

| 파일 | 용도 |
|---|---|
| `mysql.json` | MySQL 접속 정보 |
| `broker.json` | Kiwoom API (`base_url`, `app_key`, `app_secret`, `account_no`) |
| `aws.json` | AWS 접속 정보 (dev: moto용 더미 값 / prod: 버킷명) |
| `band_api.json` | 밴드 API 주소 (`base_url`) |

### 3. MySQL 테이블 준비

DDL은 `src/common/sql/ddl/`에 테이블당 하나씩 있습니다. 순서대로 실행합니다(`d_market_calendar`,
`d_market_asset_master`, `s_market_ohlcv`, `s_market_ohlcv_history` — `s_market_ohlcv_history`는
초기 파티션(`p_init`)만 가지고 있고, 날짜별 파티션은 `dag_market` 실행 중에 자동으로 추가됩니다).
`dag_trading`의 경우 트레이딩 테이블(`s_trading_account`, `s_trading_signal`,
`f_trading_asset_band`, `f_trading_asset_band_history`)도 추가로 실행합니다.

```bash
mysql -h <host> -P <port> -u <user> -p <database> < src/common/sql/ddl/d_market_calendar.sql
mysql -h <host> -P <port> -u <user> -p <database> < src/common/sql/ddl/d_market_asset_master.sql
mysql -h <host> -P <port> -u <user> -p <database> < src/common/sql/ddl/s_market_ohlcv.sql
mysql -h <host> -P <port> -u <user> -p <database> < src/common/sql/ddl/s_market_ohlcv_history.sql
mysql -h <host> -P <port> -u <user> -p <database> < src/common/sql/ddl/s_trading_account.sql
mysql -h <host> -P <port> -u <user> -p <database> < src/common/sql/ddl/s_trading_signal.sql
mysql -h <host> -P <port> -u <user> -p <database> < src/common/sql/ddl/f_trading_asset_band.sql
mysql -h <host> -P <port> -u <user> -p <database> < src/common/sql/ddl/f_trading_asset_band_history.sql
```

`d_market_calendar`는 테이블만 만들어지고 비어 있습니다. 거래일 캘린더를 채워야 `dag_market`/`dag_trading`의
거래일 게이트가 정상 동작합니다.

```bash
python scripts/load_d_market_calendar.py --config configs/dev/debug.json
```

### 4. Dev Container (권장)

VS Code / Cursor에서 **Reopen in Container**로 `.devcontainer/devcontainer.json` 환경을 엽니다.  
포트 `8080`(Airflow UI)이 자동 포워딩됩니다. `docker-compose.devcontainer.yml`에 **moto_server**가 포함되어
S3/Glue 로컬 목킹(`http://moto:5000`)이 기동됩니다.

### 5. Docker Compose

```bash
cp docker/.env.example .env
docker compose -f docker/docker-compose.yml up --build
```

### 설정 (`configs/`)

환경별 JSON 프로파일을 `INVESTBOT_CONFIG`로 지정해 한 번에 로드합니다.

```bash
export INVESTBOT_CONFIG=configs/dev/debug.json
```

로드되는 항목:

- `environment` — 공통 env 변수
- `environment_from_secrets` — secret JSON 필드를 env로 매핑
- `target_universe` — OHLCV 수집 대상 종목 코드 (데이터 수집 범위를 정하는 설정이며 투자나 매매를 권하는 종목 목록이 아닙니다)
- `airflow` — `AIRFLOW_HOME`, DAGs folder 등

### Airflow 로컬 실행

`configs/dev/debug.json`의 Airflow env를 적용해 스케줄러+웹서버를 기동합니다.

```bash
python scripts/run_airflow_ui.py --config configs/dev/debug.json --no-triggerer
```

- UI: http://localhost:8080
- DAGs folder: `src/` (`AIRFLOW__CORE__DAGS_FOLDER`)
- `AIRFLOW_HOME`: `data/airflow/` (로컬 생성, gitignore)
- `--no-triggerer`: deferrable operator를 쓰지 않으므로 triggerer 없이 scheduler+webserver만 기동 (메모리 절약)

