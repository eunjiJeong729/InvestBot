"""태스크: setup_sell_order — 보유 종목에 매도 주문을 건다.

보유가 있고 미체결이 없을 때 실행된다.
밴드 API가 준 가격으로 지정가 매도를 건다. 현재가가 손절 기준 이하이면 시장가로 판다.
시세나 밴드 응답이 이상하거나 팔 수량이 0이면 예외를 내고 멈춘다.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from infra.db.rdbms.mysql import MySQLClient
from src.common.band_api import BandApi, BandCredentials
from src.common.entity import FTradingAssetBand, STradingAccount, STradingSignal
from src.common.kiwoom_api import KiwoomApi, KiwoomCredentials, generate_dry_run_order_no, round_down_to_tick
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


def _load_bars(
    db: MySQLClient, asset_type: str, asset_code: str, today: object
) -> tuple[list[dict[str, object]], list[dict[str, object]]]:
    rows = db.fetchall(
        format_sql(_SERVICE, "select_s_market_ohlcv_by_asset"), (asset_type, asset_code, today)
    )
    bars = [
        {
            "market_time": row["market_time"].isoformat(),
            "open_price": float(row["open_price"]),
            "high_price": float(row["high_price"]),
            "low_price": float(row["low_price"]),
            "close_price": float(row["close_price"]),
            "volume": row["volume"],
        }
        for row in rows
    ]
    return rows, bars


def _ensure_fresh_and_sufficient(
    rows: list[dict[str, object]], *, settings: DagTradingSettings, now: datetime
) -> None:
    if len(rows) < settings.min_bars_required:
        raise ValueError(
            f"fail-closed: insufficient bars={len(rows)} (required={settings.min_bars_required})"
        )
    latest = max(row["market_time"] for row in rows)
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


class SetupSellOrder(Task):
    def __init__(self) -> None:
        super().__init__("setup_sell_order")

    def run(self, **context: object) -> int:
        with log_task_run(self.name, service=_SERVICE) as logger:
            settings = load_dag_trading_settings()
            db = MySQLClient(load_mysql_config())
            api = KiwoomApi(KiwoomCredentials.from_env())
            band_api = BandApi(BandCredentials.from_env())
            now = _kst_now(settings)
            today = now.date()

            held_rows = db.fetchall(
                format_sql(_SERVICE, "select_s_trading_account_held"),
                (settings.account_no, STradingAccount.CASH_ASSET_TYPE),
            )
            if not held_rows:
                raise RuntimeError("fail-closed: setup_sell_order called with no held asset")
            held = held_rows[0]
            asset_type = str(held["asset_type"])
            asset_code = str(held["asset_code"])
            quantity = int(held["trde_able_qty"])
            if quantity <= 0:
                raise RuntimeError(
                    f"fail-closed: setup_sell_order called but trde_able_qty={quantity} asset_code={asset_code}"
                )

            rows, bars = _load_bars(db, asset_type, asset_code, today)
            _ensure_fresh_and_sufficient(rows, settings=settings, now=now)
            current_price = Decimal(str(rows[-1]["close_price"]))

            band = band_api.single_band(asset_type=asset_type, asset_code=asset_code, bars=bars)
            band_q1, band_q2, band_q3, start_market_time, end_market_time = _validate_band_response(
                band, asset_type=asset_type, asset_code=asset_code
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
                        FTradingAssetBand.EXECUTION_STATE_SELL_SETUP,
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
                        FTradingAssetBand.EXECUTION_STATE_SELL_SETUP,
                        now,
                    )
                ],
            )

            is_stop_loss = current_price <= band_q1
            if is_stop_loss:
                signal_reason = STradingSignal.SIGNAL_REASON_STOP_LOSS_Q1
                order_type = STradingSignal.ORDER_TYPE_MARKET
                sell_price = None
            else:
                signal_reason = STradingSignal.SIGNAL_REASON_TAKE_PROFIT_Q3
                order_type = STradingSignal.ORDER_TYPE_LIMIT
                sell_price = round_down_to_tick(band_q3)

            signal_entity = STradingSignal(
                account_no=settings.account_no,
                asset_type=asset_type,
                asset_code=asset_code,
                signal_type=STradingSignal.SIGNAL_TYPE_SELL,
                signal_reason=signal_reason,
                order_type=order_type,
                order_price=sell_price,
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
                    format_sql(_SERVICE, "insert_s_trading_signal"),
                    signal_entity.to_insert_row(),
                    conn=conn,
                )
                signal_id = int(cursor.lastrowid)
                db.commit(conn)

                try:
                    if settings.order_mode == "dry_run":
                        response = {"ord_no": generate_dry_run_order_no()}
                    else:
                        response = api.submit_sell_order(
                            asset_code,
                            quantity=quantity,
                            order_type=order_type,
                            price=sell_price,
                        )
                    order_no = str(response.get("ord_no") or "")
                    if not order_no:
                        raise RuntimeError(
                            f"Kiwoom sell order response missing ord_no "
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
                "submitted %s sell asset_code=%s qty=%d price=%s order_no=%s band_history_id=%d",
                "market(stop-loss)" if is_stop_loss else "limit",
                asset_code,
                quantity,
                sell_price,
                order_no,
                band_history_id,
            )
            return 1
