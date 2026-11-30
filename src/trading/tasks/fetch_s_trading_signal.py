"""태스크: fetch_s_trading_signal — 키움의 체결 결과를 주문 기록에 반영한다.

키움 미체결(ka10075)·체결(ka10076)로 s_trading_signal의 상태와 체결 수량·가격을 갱신한다.
미체결 목록에서 사라진 주문은 일정 시간(reconcile_grace_minutes)이 지나면 CANCELLED로 닫는다.
키움에는 있는데 기록에 없는 주문이 있으면 예외를 내고 멈춘다.
"""

from __future__ import annotations

from datetime import datetime, timedelta

from infra.db.rdbms.mysql import MySQLClient
from src.common.entity import STradingSignal
from src.common.kiwoom_api import KiwoomApi, KiwoomCredentials, parse_kiwoom_amount, parse_kiwoom_int
from src.common.utils.airflow.config import DagTradingSettings, load_dag_trading_settings, load_mysql_config
from src.common.utils.airflow.task_log import log_task_run
from src.common.utils.io.sql_loader import format_sql
from src.trading.tasks import Task

_SERVICE = "trading"


def _kst_now(settings: DagTradingSettings) -> datetime:
    # fetch_s_trading_account.py / setup_sell_order.py / submit_new_buy.py /
    # manage_pending_buy.py / manage_pending_sell.py / submit_eod_liquidation.py 와 동기화 필요
    return datetime.now(settings.timezone).replace(tzinfo=None)


def _sum_fills(filled_rows: list[dict[str, object]]) -> dict[str, tuple[int, float]]:
    """ord_no -> (총 체결수량, 가중평균 체결가). 체결은 여러 행으로 나뉠 수 있다."""
    qty_sum: dict[str, int] = {}
    weighted_sum: dict[str, float] = {}
    for row in filled_rows:
        order_no = str(row.get("ord_no") or "").strip()
        qty = parse_kiwoom_int(row.get("cntr_qty"))
        if not order_no or qty <= 0:
            continue
        price = parse_kiwoom_amount(row.get("cntr_pric"))
        qty_sum[order_no] = qty_sum.get(order_no, 0) + qty
        weighted_sum[order_no] = weighted_sum.get(order_no, 0.0) + qty * price
    return {
        order_no: (total_qty, (weighted_sum[order_no] / total_qty) if total_qty else 0.0)
        for order_no, total_qty in qty_sum.items()
    }


class FetchSTradingSignal(Task):
    def __init__(self) -> None:
        super().__init__("fetch_s_trading_signal")

    def run(self, **context: object) -> int:
        with log_task_run(self.name, service=_SERVICE) as logger:
            settings = load_dag_trading_settings()
            api = KiwoomApi(KiwoomCredentials.from_env())
            db = MySQLClient(load_mysql_config())
            now = _kst_now(settings)
            today = now.date()
            grace = timedelta(minutes=settings.reconcile_grace_minutes)

            unfilled_rows = api.fetch_unfilled_orders()
            filled_rows = api.fetch_filled_orders()

            still_open = {
                str(row.get("ord_no") or "").strip()
                for row in unfilled_rows
                if parse_kiwoom_int(row.get("oso_qty")) > 0
            }
            fills = _sum_fills(filled_rows)

            kiwoom_order_nos = set(still_open) | set(fills.keys())
            kiwoom_order_nos.discard("")

            if kiwoom_order_nos:
                placeholders = ",".join(["%s"] * len(kiwoom_order_nos))
                known_rows = db.fetchall(
                    f"SELECT DISTINCT order_no FROM {STradingSignal.TABLE} WHERE order_no IN ({placeholders})",
                    tuple(kiwoom_order_nos),
                )
                known = {str(r["order_no"]) for r in known_rows}
                unknown = kiwoom_order_nos - known
                if unknown:
                    raise RuntimeError(
                        f"fail-closed: unfilled/filled order_no not found in {STradingSignal.TABLE}: "
                        f"{sorted(unknown)}"
                    )

            updated = 0
            conn = db.connection()
            try:
                open_rows = db.fetchall(
                    format_sql(_SERVICE, "select_s_trading_signal_open"),
                    (
                        STradingSignal.STATUS_PENDING,
                        STradingSignal.STATUS_SUBMITTED,
                        STradingSignal.STATUS_PARTIAL,
                    ),
                    conn=conn,
                )
                for row in open_rows:
                    order_no = str(row["order_no"])
                    total_qty, avg_price = fills.get(order_no, (row["filled_qty"], row["filled_price"] or 0.0))

                    if order_no in still_open:
                        new_status = STradingSignal.STATUS_PARTIAL if total_qty > 0 else row["status"]
                    elif total_qty >= row["quantity"]:
                        new_status = STradingSignal.STATUS_FILLED
                    else:
                        submitted_at = row["submitted_at"]
                        reconciled_enough_time = submitted_at is not None and (now - submitted_at) >= grace
                        new_status = STradingSignal.STATUS_CANCELLED if reconciled_enough_time else row["status"]

                    if new_status == row["status"] and total_qty == row["filled_qty"]:
                        continue

                    filled_at = row["filled_at"]
                    if new_status == STradingSignal.STATUS_FILLED and filled_at is None:
                        filled_at = now

                    db.execute(
                        format_sql(_SERVICE, "update_s_trading_signal_fill"),
                        (new_status, total_qty, avg_price or None, filled_at, now, row["id"]),
                        conn=conn,
                    )
                    updated += 1

                today_closed_rows = db.fetchall(
                    format_sql(_SERVICE, "select_s_trading_signal_modified_cancelled_today"),
                    (STradingSignal.STATUS_MODIFIED, STradingSignal.STATUS_CANCELLED, today),
                    conn=conn,
                )
                for row in today_closed_rows:
                    order_no = str(row["order_no"])
                    if order_no not in fills:
                        continue
                    total_qty, avg_price = fills[order_no]
                    if total_qty == row["filled_qty"]:
                        continue

                    new_status = row["status"]
                    filled_at = row["filled_at"]
                    if row["status"] == STradingSignal.STATUS_CANCELLED and total_qty >= row["quantity"]:
                        new_status = STradingSignal.STATUS_FILLED
                        if filled_at is None:
                            filled_at = now

                    db.execute(
                        format_sql(_SERVICE, "update_s_trading_signal_fill"),
                        (new_status, total_qty, avg_price or None, filled_at, now, row["id"]),
                        conn=conn,
                    )
                    updated += 1

                db.commit(conn)
            except Exception:
                db.rollback(conn)
                raise
            finally:
                conn.close()

            logger.info(
                "reconciled unfilled=%d filled=%d updated_rows=%d",
                len(unfilled_rows),
                len(filled_rows),
                updated,
            )
            return updated
