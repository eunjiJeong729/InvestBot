"""태스크: manage_pending_sell — 체결되지 않은 매도 주문을 관리한다.

현재가가 손절 기준 이하이면 매도를 취소하고 시장가로 판다.
그 밖에는 새 매도 가격이 바뀌었을 때만 정정한다.
"""

from __future__ import annotations

import time
from datetime import datetime
from decimal import Decimal

from infra.db.rdbms.mysql import MySQLClient
from src.common.band_api import BandApi, BandCredentials
from src.common.entity import FTradingAssetBand, STradingAccount, STradingSignal
from src.common.kiwoom_api import (
    KiwoomApi,
    KiwoomCredentials,
    generate_dry_run_order_no,
    parse_kiwoom_int,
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

_OPEN_STATUSES = (
    STradingSignal.STATUS_PENDING,
    STradingSignal.STATUS_SUBMITTED,
    STradingSignal.STATUS_PARTIAL,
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


class ManagePendingSell(Task):
    def __init__(self) -> None:
        super().__init__("manage_pending_sell")

    def _requery_trde_able_qty(
        self, *, api: KiwoomApi, asset_code: str, settings: DagTradingSettings, logger: object
    ) -> int:
        qty = 0
        for attempt in range(settings.eod_requery_retries):
            rows = api.fetch_account_balance()
            qty = next(
                (
                    parse_kiwoom_int(row.get("trde_able_qty"))
                    for row in rows
                    if str(row.get("stk_cd") or "").removeprefix("A").strip() == asset_code
                ),
                0,
            )
            if qty > 0:
                return qty
            if attempt < settings.eod_requery_retries - 1:
                time.sleep(settings.eod_requery_interval_sec)
        logger.info(
            "trde_able_qty still 0 after %d requery attempts asset_code=%s — deferred to next run",
            settings.eod_requery_retries,
            asset_code,
        )
        return qty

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
                raise RuntimeError("fail-closed: manage_pending_sell called with no held asset")
            held = held_rows[0]
            asset_type = str(held["asset_type"])
            asset_code = str(held["asset_code"])

            open_sell = db.fetchone(
                format_sql(_SERVICE, "select_s_trading_signal_open_by_reason"),
                (asset_code, STradingSignal.SIGNAL_REASON_TAKE_PROFIT_Q3, *_OPEN_STATUSES),
            )
            if open_sell is None:
                raise RuntimeError(
                    f"fail-closed: manage_pending_sell called but no open TAKE_PROFIT_Q3 signal "
                    f"asset_code={asset_code}"
                )

            rows, bars = _load_bars(db, asset_type, asset_code, today)
            _ensure_fresh_and_sufficient(rows, settings=settings, now=now)
            current_price = Decimal(str(rows[-1]["close_price"]))

            band = band_api.single_band(asset_type=asset_type, asset_code=asset_code, bars=bars)
            band_q1, _band_q2, band_q3, start_market_time, end_market_time = _validate_band_response(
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
                        _band_q2,
                        band_q3,
                        start_market_time,
                        end_market_time,
                        FTradingAssetBand.EXECUTION_STATE_SELL_MANAGE,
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
                        _band_q2,
                        band_q3,
                        start_market_time,
                        end_market_time,
                        FTradingAssetBand.EXECUTION_STATE_SELL_MANAGE,
                        now,
                    )
                ],
            )

            if current_price <= band_q1:
                return self._stop_loss(
                    db=db,
                    api=api,
                    settings=settings,
                    asset_type=asset_type,
                    asset_code=asset_code,
                    open_sell=open_sell,
                    band_history_id=band_history_id,
                    logger=logger,
                )

            new_price = round_down_to_tick(band_q3)
            if new_price == int(open_sell["order_price"]):
                logger.info(
                    "Q3 unchanged price=%s, no amendment needed order_no=%s", new_price, open_sell["order_no"]
                )
                return 0

            return self._amend_sell(
                db=db,
                api=api,
                settings=settings,
                asset_type=asset_type,
                asset_code=asset_code,
                open_sell=open_sell,
                new_price=new_price,
                band_history_id=band_history_id,
                logger=logger,
            )

    def _stop_loss(
        self,
        *,
        db: MySQLClient,
        api: KiwoomApi,
        settings: DagTradingSettings,
        asset_type: str,
        asset_code: str,
        open_sell: dict[str, object],
        band_history_id: int,
        logger: object,
    ) -> int:
        conn = db.connection()
        try:
            if settings.order_mode != "dry_run":
                api.cancel_order(
                    orig_order_no=str(open_sell["order_no"]), asset_code=asset_code, quantity=0
                )
            db.execute(
                format_sql(_SERVICE, "update_s_trading_signal_status"),
                (STradingSignal.STATUS_CANCELLED, _kst_now(settings), open_sell["id"]),
                conn=conn,
            )
            db.commit(conn)
        finally:
            conn.close()

        quantity = self._requery_trde_able_qty(
            api=api, asset_code=asset_code, settings=settings, logger=logger
        )
        if quantity <= 0:
            logger.info("stop-loss cancel done but trde_able_qty=0 — sell deferred to next run")
            return 1

        now = _kst_now(settings)
        entity = STradingSignal(
            account_no=settings.account_no,
            asset_type=asset_type,
            asset_code=asset_code,
            signal_type=STradingSignal.SIGNAL_TYPE_SELL,
            signal_reason=STradingSignal.SIGNAL_REASON_STOP_LOSS_Q1,
            order_type=STradingSignal.ORDER_TYPE_MARKET,
            quantity=quantity,
            status=STradingSignal.STATUS_PENDING,
            band_history_id=band_history_id,
            created_at=now,
            updated_at=now,
        )
        conn = db.connection()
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
                    response = api.submit_sell_order(
                        asset_code, quantity=quantity, order_type=STradingSignal.ORDER_TYPE_MARKET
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
            "stop-loss market sell asset_code=%s qty=%d order_no=%s", asset_code, quantity, order_no
        )
        return 1

    def _amend_sell(
        self,
        *,
        db: MySQLClient,
        api: KiwoomApi,
        settings: DagTradingSettings,
        asset_type: str,
        asset_code: str,
        open_sell: dict[str, object],
        new_price: int,
        band_history_id: int,
        logger: object,
    ) -> int:
        now = _kst_now(settings)
        quantity = int(open_sell["quantity"])
        entity = STradingSignal(
            account_no=settings.account_no,
            asset_type=asset_type,
            asset_code=asset_code,
            signal_type=STradingSignal.SIGNAL_TYPE_SELL,
            signal_reason=STradingSignal.SIGNAL_REASON_TAKE_PROFIT_Q3,
            order_type=STradingSignal.ORDER_TYPE_LIMIT,
            order_price=new_price,
            quantity=quantity,
            status=STradingSignal.STATUS_PENDING,
            orig_order_no=str(open_sell["order_no"]),
            band_history_id=band_history_id,
            created_at=now,
            updated_at=now,
        )
        conn = db.connection()
        try:
            cursor = db.execute(
                format_sql(_SERVICE, "insert_s_trading_signal"), entity.to_insert_row(), conn=conn
            )
            new_signal_id = int(cursor.lastrowid)
            db.commit(conn)

            try:
                if settings.order_mode == "dry_run":
                    response = {"ord_no": generate_dry_run_order_no()}
                else:
                    response = api.modify_order(
                        orig_order_no=str(open_sell["order_no"]),
                        asset_code=asset_code,
                        quantity=quantity,
                        price=new_price,
                    )
                new_order_no = str(response.get("ord_no") or "")
                if not new_order_no:
                    raise RuntimeError(
                        f"Kiwoom modify order response missing ord_no "
                        f"return_code={response.get('return_code')} return_msg={response.get('return_msg')}"
                    )
            except Exception:
                db.execute(
                    format_sql(_SERVICE, "update_s_trading_signal_status"),
                    (STradingSignal.STATUS_FAILED, _kst_now(settings), new_signal_id),
                    conn=conn,
                )
                db.commit(conn)
                raise

            submitted_at = _kst_now(settings)
            db.execute(
                format_sql(_SERVICE, "update_s_trading_signal_submitted"),
                (STradingSignal.STATUS_SUBMITTED, new_order_no, submitted_at, submitted_at, new_signal_id),
                conn=conn,
            )
            db.commit(conn)

            db.execute(
                format_sql(_SERVICE, "update_s_trading_signal_status"),
                (STradingSignal.STATUS_MODIFIED, submitted_at, open_sell["id"]),
                conn=conn,
            )
            db.commit(conn)
        finally:
            conn.close()

        logger.info(
            "amended Q3 sell asset_code=%s qty=%d new_price=%s new_order_no=%s orig_order_no=%s",
            asset_code,
            quantity,
            new_price,
            new_order_no,
            open_sell["order_no"],
        )
        return 1
