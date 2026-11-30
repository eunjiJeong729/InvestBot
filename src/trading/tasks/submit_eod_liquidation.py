"""태스크: submit_eod_liquidation — 장 마감 전에 보유 종목을 모두 판다.

15:10 이후 실행된다. 미체결 주문을 모두 취소하고 보유 수량을 시장가로 판다.
청산 주문은 하루 한 번만 내고 실패했거나 남은 수량이 있을 때만 다시 판다.
"""

from __future__ import annotations

import time
from datetime import datetime

from infra.db.rdbms.mysql import MySQLClient
from src.common.entity import STradingAccount, STradingSignal
from src.common.kiwoom_api import KiwoomApi, KiwoomCredentials, generate_dry_run_order_no, parse_kiwoom_int
from src.common.utils.airflow.config import DagTradingSettings, load_dag_trading_settings, load_mysql_config
from src.common.utils.airflow.task_log import log_task_run
from src.common.utils.io.sql_loader import format_sql
from src.trading.tasks import Task

_SERVICE = "trading"


def _kst_now(settings: DagTradingSettings) -> datetime:
    return datetime.now(settings.timezone).replace(tzinfo=None)


class SubmitEodLiquidation(Task):
    def __init__(self) -> None:
        super().__init__("submit_eod_liquidation")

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

    def _submit_market_sell(
        self,
        *,
        db: MySQLClient,
        conn: object,
        api: KiwoomApi,
        account_no: str,
        asset_type: str,
        asset_code: str,
        quantity: int,
        settings: DagTradingSettings,
    ) -> str:
        now = _kst_now(settings)
        entity = STradingSignal(
            account_no=account_no,
            asset_type=asset_type,
            asset_code=asset_code,
            signal_type=STradingSignal.SIGNAL_TYPE_SELL,
            signal_reason=STradingSignal.SIGNAL_REASON_EOD_LIQUIDATION,
            order_type=STradingSignal.ORDER_TYPE_MARKET,
            quantity=quantity,
            status=STradingSignal.STATUS_PENDING,
            created_at=now,
            updated_at=now,
        )
        cursor = db.execute(
            format_sql(_SERVICE, "insert_s_trading_signal"),
            entity.to_insert_row(),
            conn=conn,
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
        return order_no

    def run(self, **context: object) -> int:
        with log_task_run(self.name, service=_SERVICE) as logger:
            settings = load_dag_trading_settings()
            db = MySQLClient(load_mysql_config())
            api = KiwoomApi(KiwoomCredentials.from_env())
            now = _kst_now(settings)
            today = now.date()

            held_rows = db.fetchall(
                format_sql(_SERVICE, "select_s_trading_account_held"),
                (settings.account_no, STradingAccount.CASH_ASSET_TYPE),
            )
            held = held_rows[0] if held_rows else None
            held_qty = int(held["trde_able_qty"]) if held else 0
            asset_type = held["asset_type"] if held else None
            asset_code = held["asset_code"] if held else None

            eod_row = db.fetchone(
                format_sql(_SERVICE, "select_s_trading_signal_eod_today"),
                (STradingSignal.SIGNAL_REASON_EOD_LIQUIDATION, today),
            )

            actions = 0
            conn = db.connection()
            try:
                if eod_row is None:
                    open_rows = db.fetchall(
                        format_sql(_SERVICE, "select_s_trading_signal_open_non_eod"),
                        (
                            STradingSignal.STATUS_PENDING,
                            STradingSignal.STATUS_SUBMITTED,
                            STradingSignal.STATUS_PARTIAL,
                            STradingSignal.SIGNAL_REASON_EOD_LIQUIDATION,
                        ),
                        conn=conn,
                    )
                    for row in open_rows:
                        if settings.order_mode != "dry_run":
                            api.cancel_order(
                                orig_order_no=str(row["order_no"]),
                                asset_code=str(row["asset_code"]),
                                quantity=0,
                            )
                        db.execute(
                            format_sql(_SERVICE, "update_s_trading_signal_status"),
                            (STradingSignal.STATUS_CANCELLED, _kst_now(settings), row["id"]),
                            conn=conn,
                        )
                        db.commit(conn)
                        actions += 1

                    if open_rows and asset_code is not None:
                        held_qty = self._requery_trde_able_qty(
                            api=api, asset_code=asset_code, settings=settings, logger=logger
                        )

                    if held_qty > 0:
                        order_no = self._submit_market_sell(
                            db=db,
                            conn=conn,
                            api=api,
                            account_no=settings.account_no,
                            asset_type=asset_type,
                            asset_code=asset_code,
                            quantity=held_qty,
                            settings=settings,
                        )
                        actions += 1
                        logger.info(
                            "submitted market sell asset_code=%s qty=%d order_no=%s",
                            asset_code,
                            held_qty,
                            order_no,
                        )
                    else:
                        logger.info(
                            "nothing to liquidate (held_qty=0) after cancelling %d pending orders", actions
                        )

                elif eod_row["status"] in (STradingSignal.STATUS_SUBMITTED, STradingSignal.STATUS_PARTIAL):
                    logger.info(
                        "eod liquidation still live (status=%s), waiting order_no=%s",
                        eod_row["status"],
                        eod_row["order_no"],
                    )

                elif eod_row["status"] == STradingSignal.STATUS_FILLED and held_qty == 0:
                    logger.info("eod liquidation already filled, nothing held")

                elif held_qty > 0:
                    order_no = self._submit_market_sell(
                        db=db,
                        conn=conn,
                        api=api,
                        account_no=settings.account_no,
                        asset_type=asset_type,
                        asset_code=asset_code,
                        quantity=held_qty,
                        settings=settings,
                    )
                    actions += 1
                    logger.info(
                        "re-submitted remaining market sell asset_code=%s qty=%d order_no=%s "
                        "(prior eod status=%s)",
                        asset_code,
                        held_qty,
                        order_no,
                        eod_row["status"],
                    )

                else:
                    logger.info(
                        "eod liquidation row status=%s but nothing held, noop", eod_row["status"]
                    )
            finally:
                conn.close()

            return actions
