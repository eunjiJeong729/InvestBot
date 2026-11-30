"""태스크: submit_new_buy — 새 매수 주문을 낸다.

보유와 미체결이 없고 14:30 이전일 때 실행된다.
대상 종목 시세를 밴드 API에 보내 종목과 매수 가격을 받고 주문가능금액(kt00001)으로 수량을 계산해 지정가로 산다.
수량이 0이면 주문 없이 끝낸다. 시세나 밴드 응답이 이상하면 예외를 내고 멈춘다.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from decimal import Decimal

from infra.db.rdbms.mysql import MySQLClient
from src.common.band_api import BandApi, BandCredentials
from src.common.entity import FTradingAssetBand, STradingSignal
from src.common.kiwoom_api import (
    KiwoomApi,
    KiwoomCredentials,
    generate_dry_run_order_no,
    parse_kiwoom_amount,
    round_down_to_tick,
)
from src.common.utils.airflow.config import DagTradingSettings, load_dag_trading_settings, load_mysql_config
from src.common.utils.airflow.task_log import log_task_run
from src.common.utils.db.db_snapshot import replace_snapshot
from src.common.utils.io.sql_loader import format_sql
from src.trading.tasks import Task

_SERVICE = "trading"

_BAND_COLUMNS = (
    "asset_type",
    "asset_code",
    "band_q1",
    "band_q2",
    "band_q3",
    "start_market_time",
    "end_market_time",
    "execution_state",
    "created_at",
)


def _kst_now(settings: DagTradingSettings) -> datetime:
    return datetime.now(settings.timezone).replace(tzinfo=None)


def _load_candidates(
    db: MySQLClient, today: object
) -> tuple[list[dict[str, object]], dict[tuple[str, str], list[dict[str, object]]]]:
    rows = db.fetchall(format_sql(_SERVICE, "select_s_market_ohlcv_all"), (today,))
    by_asset: dict[tuple[str, str], list[dict[str, object]]] = defaultdict(list)
    for row in rows:
        by_asset[(str(row["asset_type"]), str(row["asset_code"]))].append(row)

    candidates = [
        {
            "asset_type": asset_type,
            "asset_code": asset_code,
            "bars": [
                {
                    "market_time": r["market_time"].isoformat(),
                    "open_price": float(r["open_price"]),
                    "high_price": float(r["high_price"]),
                    "low_price": float(r["low_price"]),
                    "close_price": float(r["close_price"]),
                    "volume": r["volume"],
                }
                for r in asset_rows
            ],
        }
        for (asset_type, asset_code), asset_rows in by_asset.items()
    ]
    return rows, candidates


def _ensure_fresh_and_sufficient(
    rows: list[dict[str, object]], *, settings: DagTradingSettings, now: datetime
) -> None:
    distinct_times = {row["market_time"] for row in rows}
    if len(distinct_times) < settings.min_bars_required:
        raise ValueError(
            f"fail-closed: insufficient bars={len(distinct_times)} (required={settings.min_bars_required})"
        )
    latest = max(distinct_times)
    age_minutes = (now - latest).total_seconds() / 60
    if age_minutes > settings.freshness_max_age_minutes:
        raise ValueError(
            f"fail-closed: stale market data age_minutes={age_minutes:.1f} "
            f"(max={settings.freshness_max_age_minutes})"
        )


def _validate_band_response(
    response: dict[str, object], *, asset_type: str | None = None, asset_code: str | None = None
) -> tuple[Decimal, Decimal, Decimal, datetime, datetime]:
    if asset_type is not None and str(response.get("asset_type")) != asset_type:
        raise ValueError(f"fail-closed: band response asset_type mismatch: {response}")
    if asset_code is not None and str(response.get("asset_code")) != asset_code:
        raise ValueError(f"fail-closed: band response asset_code mismatch: {response}")
    try:
        q1 = Decimal(str(response["band_q1"]))
        q2 = Decimal(str(response["band_q2"]))
        q3 = Decimal(str(response["band_q3"]))
        start_market_time = datetime.fromisoformat(str(response["start_market_time"]))
        end_market_time = datetime.fromisoformat(str(response["end_market_time"]))
    except (KeyError, ValueError, TypeError) as exc:
        raise ValueError(f"fail-closed: malformed band response: {response}") from exc
    if not (q1 > 0 and q2 > 0 and q3 > 0):
        raise ValueError(f"fail-closed: non-positive band values: {response}")
    if not (q1 <= q2 <= q3):
        raise ValueError(f"fail-closed: band values not ordered q1<=q2<=q3: {response}")
    return q1, q2, q3, start_market_time, end_market_time


def _calc_quantity(available_amount: float, price: float, *, fee_buffer_rate: float) -> int:
    if price <= 0:
        return 0
    usable = available_amount * (1 - fee_buffer_rate)
    return int(usable // price)


def _apply_max_order_quantity(quantity: int, *, max_order_quantity: int | None, logger: object) -> int:
    if max_order_quantity is None or quantity <= max_order_quantity:
        return quantity
    logger.info("capped by max_order_quantity original=%d cap=%d", quantity, max_order_quantity)
    return max_order_quantity


class SubmitNewBuy(Task):
    def __init__(self) -> None:
        super().__init__("submit_new_buy")

    def run(self, **context: object) -> int:
        with log_task_run(self.name, service=_SERVICE) as logger:
            settings = load_dag_trading_settings()
            db = MySQLClient(load_mysql_config())
            api = KiwoomApi(KiwoomCredentials.from_env())
            band_api = BandApi(BandCredentials.from_env())
            now = _kst_now(settings)
            today = now.date()

            rows, candidates = _load_candidates(db, today)
            if not candidates:
                raise RuntimeError("fail-closed: no candidate asset bars available for submit_new_buy")
            _ensure_fresh_and_sufficient(rows, settings=settings, now=now)

            band = band_api.select_asset(candidates)
            band_q1, band_q2, band_q3, start_market_time, end_market_time = _validate_band_response(band)

            asset_type = str(band.get("asset_type"))
            asset_code = str(band.get("asset_code"))
            known_assets = {(c["asset_type"], c["asset_code"]) for c in candidates}
            if (asset_type, asset_code) not in known_assets:
                raise ValueError(
                    f"fail-closed: band selected asset not in candidates: {asset_type}/{asset_code}"
                )

            conn = db.connection()
            try:
                cursor = db.execute(
                    format_sql(_SERVICE, "insert_f_trading_asset_band_history"),
                    (
                        asset_type,
                        asset_code,
                        band_q1,
                        band_q2,
                        band_q3,
                        start_market_time,
                        end_market_time,
                        FTradingAssetBand.EXECUTION_STATE_NEW_BUY,
                        now,
                    ),
                    conn=conn,
                )
                band_history_id = int(cursor.lastrowid)
                db.commit(conn)
            finally:
                conn.close()

            replace_snapshot(
                db,
                table=FTradingAssetBand.TABLE,
                columns=_BAND_COLUMNS,
                rows=[
                    (
                        asset_type,
                        asset_code,
                        band_q1,
                        band_q2,
                        band_q3,
                        start_market_time,
                        end_market_time,
                        FTradingAssetBand.EXECUTION_STATE_NEW_BUY,
                        now,
                    )
                ],
            )

            buy_price = round_down_to_tick(band_q2)
            deposit = api.fetch_deposit_detail()
            orderable_cash = parse_kiwoom_amount(deposit.get("100stk_ord_alow_amt"))
            quantity = _calc_quantity(orderable_cash, buy_price, fee_buffer_rate=settings.fee_buffer_rate)
            quantity = _apply_max_order_quantity(
                quantity, max_order_quantity=settings.max_order_quantity, logger=logger
            )

            if quantity <= 0:
                logger.info(
                    "quantity=0, skipping buy asset_code=%s price=%s ord_alowa=%s",
                    asset_code,
                    buy_price,
                    ord_alowa,
                )
                return 0

            entity = STradingSignal(
                account_no=settings.account_no,
                asset_type=asset_type,
                asset_code=asset_code,
                signal_type=STradingSignal.SIGNAL_TYPE_BUY,
                signal_reason=STradingSignal.SIGNAL_REASON_BUY_Q2,
                order_type=STradingSignal.ORDER_TYPE_LIMIT,
                order_price=buy_price,
                quantity=quantity,
                status=STradingSignal.STATUS_PENDING,
                band_history_id=band_history_id,
                created_at=now,
                updated_at=now,
            )

            conn = db.connection()
            order_no = ""
            try:
                cursor = db.execute(
                    format_sql(_SERVICE, "insert_s_trading_signal"), entity.to_insert_row(), conn=conn
                )
                signal_id = int(cursor.lastrowid)
                db.commit(conn)

                try:
                    if settings.order_mode == "dry_run":
                        response = {"ord_no": generate_dry_run_order_no()}
                    else:
                        response = api.submit_buy_order(
                            asset_code,
                            quantity=quantity,
                            order_type=STradingSignal.ORDER_TYPE_LIMIT,
                            price=buy_price,
                        )
                    order_no = str(response.get("ord_no") or "")
                    if not order_no:
                        raise RuntimeError(
                            f"Kiwoom buy order response missing ord_no "
                            f"return_code={response.get('return_code')} return_msg={response.get('return_msg')}"
                        )
                except Exception:
                    db.execute(
                        format_sql(_SERVICE, "update_s_trading_signal_status"),
                        (STradingSignal.STATUS_FAILED, _kst_now(settings), signal_id),
                        conn=conn,
                    )
                    db.commit(conn)
                    raise

                submitted_at = _kst_now(settings)
                db.execute(
                    format_sql(_SERVICE, "update_s_trading_signal_submitted"),
                    (STradingSignal.STATUS_SUBMITTED, order_no, submitted_at, submitted_at, signal_id),
                    conn=conn,
                )
                db.commit(conn)
            finally:
                conn.close()

            logger.info(
                "submitted limit buy asset_code=%s qty=%d price=%s order_no=%s band_history_id=%d",
                asset_code,
                quantity,
                buy_price,
                order_no,
                band_history_id,
            )
            return 1
