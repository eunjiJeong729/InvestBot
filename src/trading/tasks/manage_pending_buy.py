"""태스크: manage_pending_buy — 체결되지 않은 매수 주문을 관리한다.

일부 체결됐으면 남은 수량을 취소하고 14:30이 지났으면 매수를 취소한다.
그 밖에는 같은 종목의 새 매수 가격을 받아 바뀌었을 때만 정정한다. 현금이 모자라면 취소 후 다시 주문한다.
"""

from __future__ import annotations

from datetime import datetime, time
from decimal import Decimal
from time import sleep as time_sleep

from infra.db.rdbms.mysql import MySQLClient
from src.common.band_api import BandApi, BandCredentials
from src.common.entity import FTradingAssetBand, STradingAccount, STradingSignal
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

_NEW_BUY_CUTOFF = time(14, 30)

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
) -> tuple[object, object, object, datetime, datetime]:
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


class ManagePendingBuy(Task):
    def __init__(self) -> None:
        super().__init__("manage_pending_buy")

    def run(self, **context: object) -> int:
        with log_task_run(self.name, service=_SERVICE) as logger:
            settings = load_dag_trading_settings()
            db = MySQLClient(load_mysql_config())
            api = KiwoomApi(KiwoomCredentials.from_env())
            band_api = BandApi(BandCredentials.from_env())
            now = _kst_now(settings)
            today = now.date()

            open_buy = db.fetchone(
                format_sql(_SERVICE, "select_s_trading_signal_open_buy_q2"),
                (STradingSignal.SIGNAL_REASON_BUY_Q2, *_OPEN_STATUSES),
            )
            if open_buy is None:
                raise RuntimeError("fail-closed: manage_pending_buy called but no open BUY_Q2 signal")

            asset_type = str(open_buy["asset_type"])
            asset_code = str(open_buy["asset_code"])

            held_rows = db.fetchall(
                format_sql(_SERVICE, "select_s_trading_account_held"),
                (settings.account_no, STradingAccount.CASH_ASSET_TYPE),
            )
            held_qty = int(held_rows[0]["own_quantity"]) if held_rows else 0

            if held_qty > 0:
                return self._cancel_remainder(
                    db=db, api=api, settings=settings, asset_code=asset_code, open_buy=open_buy, logger=logger
                )

            if now.time() >= _NEW_BUY_CUTOFF:
                return self._cancel_only(
                    db=db, api=api, settings=settings, asset_code=asset_code, open_buy=open_buy, logger=logger
                )

            rows, bars = _load_bars(db, asset_type, asset_code, today)
            _ensure_fresh_and_sufficient(rows, settings=settings, now=now)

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
                        FTradingAssetBand.EXECUTION_STATE_PENDING_BUY,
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
                        FTradingAssetBand.EXECUTION_STATE_PENDING_BUY,
                        now,
                    )
                ],
            )

            new_price = round_down_to_tick(band_q2)
            old_price = int(open_buy["order_price"])
            remaining_qty = int(open_buy["quantity"]) - int(open_buy["filled_qty"])

            if new_price == old_price:
                logger.info(
                    "Q2 unchanged price=%s, no amendment needed order_no=%s", new_price, open_buy["order_no"]
                )
                return 0

            if new_price < old_price:
                return self._amend_buy(
                    db=db,
                    api=api,
                    settings=settings,
                    asset_type=asset_type,
                    asset_code=asset_code,
                    open_buy=open_buy,
                    new_price=new_price,
                    quantity=remaining_qty,
                    band_history_id=band_history_id,
                    logger=logger,
                )

            deposit = api.fetch_deposit_detail()
            orderable_cash = parse_kiwoom_amount(deposit.get("100stk_ord_alow_amt"))
            affordable = (orderable_cash + old_price * remaining_qty) >= (new_price * remaining_qty)

            if affordable:
                return self._amend_buy(
                    db=db,
                    api=api,
                    settings=settings,
                    asset_type=asset_type,
                    asset_code=asset_code,
                    open_buy=open_buy,
                    new_price=new_price,
                    quantity=remaining_qty,
                    band_history_id=band_history_id,
                    logger=logger,
                )

            return self._cancel_and_resubmit(
                db=db,
                api=api,
                settings=settings,
                asset_type=asset_type,
                asset_code=asset_code,
                open_buy=open_buy,
                new_price=new_price,
                band_history_id=band_history_id,
                logger=logger,
            )

    def _cancel_remainder(
        self,
        *,
        db: MySQLClient,
        api: KiwoomApi,
        settings: DagTradingSettings,
        asset_code: str,
        open_buy: dict[str, object],
        logger: object,
    ) -> int:
        if settings.order_mode != "dry_run":
            api.cancel_order(orig_order_no=str(open_buy["order_no"]), asset_code=asset_code, quantity=0)
        conn = db.connection()
        try:
            db.execute(
                format_sql(_SERVICE, "update_s_trading_signal_status"),
                (STradingSignal.STATUS_CANCELLED, _kst_now(settings), open_buy["id"]),
                conn=conn,
            )
            db.commit(conn)
        finally:
            conn.close()
        logger.info(
            "cancelled remaining buy after partial fill asset_code=%s order_no=%s",
            asset_code,
            open_buy["order_no"],
        )
        return 1

    def _cancel_only(
        self,
        *,
        db: MySQLClient,
        api: KiwoomApi,
        settings: DagTradingSettings,
        asset_code: str,
        open_buy: dict[str, object],
        logger: object,
    ) -> int:
        if settings.order_mode != "dry_run":
            api.cancel_order(orig_order_no=str(open_buy["order_no"]), asset_code=asset_code, quantity=0)
        conn = db.connection()
        try:
            db.execute(
                format_sql(_SERVICE, "update_s_trading_signal_status"),
                (STradingSignal.STATUS_CANCELLED, _kst_now(settings), open_buy["id"]),
                conn=conn,
            )
            db.commit(conn)
        finally:
            conn.close()
        logger.info("cancelled buy after 14:30 cutoff asset_code=%s order_no=%s", asset_code, open_buy["order_no"])
        return 1

    def _amend_buy(
        self,
        *,
        db: MySQLClient,
        api: KiwoomApi,
        settings: DagTradingSettings,
        asset_type: str,
        asset_code: str,
        open_buy: dict[str, object],
        new_price: int,
        quantity: int,
        band_history_id: int,
        logger: object,
    ) -> int:
        now = _kst_now(settings)
        entity = STradingSignal(
            account_no=settings.account_no,
            asset_type=asset_type,
            asset_code=asset_code,
            signal_type=STradingSignal.SIGNAL_TYPE_BUY,
            signal_reason=STradingSignal.SIGNAL_REASON_BUY_Q2,
            order_type=STradingSignal.ORDER_TYPE_LIMIT,
            order_price=new_price,
            quantity=quantity,
            status=STradingSignal.STATUS_PENDING,
            orig_order_no=str(open_buy["order_no"]),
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
                        orig_order_no=str(open_buy["order_no"]),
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
                (STradingSignal.STATUS_MODIFIED, submitted_at, open_buy["id"]),
                conn=conn,
            )
            db.commit(conn)
        finally:
            conn.close()

        logger.info(
            "amended Q2 buy asset_code=%s qty=%d new_price=%s new_order_no=%s orig_order_no=%s",
            asset_code,
            quantity,
            new_price,
            new_order_no,
            open_buy["order_no"],
        )
        return 1

    def _requery_orderable_cash(
        self, *, api: KiwoomApi, settings: DagTradingSettings, logger: object
    ) -> float:
        cash = 0.0
        for attempt in range(settings.eod_requery_retries):
            deposit = api.fetch_deposit_detail()
            cash = parse_kiwoom_amount(deposit.get("100stk_ord_alow_amt"))
            if cash > 0:
                return cash
            if attempt < settings.eod_requery_retries - 1:
                time_sleep(settings.eod_requery_interval_sec)
        logger.info(
            "orderable cash still 0 after %d requery attempts — deferred to next run",
            settings.eod_requery_retries,
        )
        return cash

    def _cancel_and_resubmit(
        self,
        *,
        db: MySQLClient,
        api: KiwoomApi,
        settings: DagTradingSettings,
        asset_type: str,
        asset_code: str,
        open_buy: dict[str, object],
        new_price: int,
        band_history_id: int,
        logger: object,
    ) -> int:
        conn = db.connection()
        try:
            if settings.order_mode != "dry_run":
                api.cancel_order(orig_order_no=str(open_buy["order_no"]), asset_code=asset_code, quantity=0)
            db.execute(
                format_sql(_SERVICE, "update_s_trading_signal_status"),
                (STradingSignal.STATUS_CANCELLED, _kst_now(settings), open_buy["id"]),
                conn=conn,
            )
            db.commit(conn)
        finally:
            conn.close()

        orderable_cash = self._requery_orderable_cash(api=api, settings=settings, logger=logger)
        new_quantity = _calc_quantity(orderable_cash, new_price, fee_buffer_rate=settings.fee_buffer_rate)
        new_quantity = _apply_max_order_quantity(
            new_quantity, max_order_quantity=settings.max_order_quantity, logger=logger
        )
        if new_quantity <= 0:
            logger.info(
                "cancelled buy for amendment but not affordable at new_price=%s (orderable_cash=%s) — "
                "no resubmission this run, no open BUY_Q2 signal left so next run goes to ① "
                "(submit_new_buy) and may pick a different asset",
                new_price,
                orderable_cash,
            )
            return 1

        now = _kst_now(settings)
        entity = STradingSignal(
            account_no=settings.account_no,
            asset_type=asset_type,
            asset_code=asset_code,
            signal_type=STradingSignal.SIGNAL_TYPE_BUY,
            signal_reason=STradingSignal.SIGNAL_REASON_BUY_Q2,
            order_type=STradingSignal.ORDER_TYPE_LIMIT,
            order_price=new_price,
            quantity=new_quantity,
            status=STradingSignal.STATUS_PENDING,
            orig_order_no=str(open_buy["order_no"]),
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
                    response = api.submit_buy_order(
                        asset_code,
                        quantity=new_quantity,
                        order_type=STradingSignal.ORDER_TYPE_LIMIT,
                        price=new_price,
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
            "re-submitted buy at higher price asset_code=%s new_qty=%d new_price=%s order_no=%s "
            "orig_order_no=%s",
            asset_code,
            new_quantity,
            new_price,
            order_no,
            open_buy["order_no"],
        )
        return 1
