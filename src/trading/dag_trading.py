"""[서비스 2] 주문 실행 — Airflow DAG."""

from __future__ import annotations

import os
from datetime import date, datetime, time, timedelta

from airflow import DAG, Dataset
from airflow.operators.python import BranchPythonOperator, PythonOperator, ShortCircuitOperator
from airflow.timetables.datasets import DatasetOrTimeSchedule
from airflow.timetables.trigger import CronTriggerTimetable

from infra.db.rdbms.mysql import MySQLClient
from src.common.entity import STradingAccount, STradingSignal
from src.common.utils.airflow.config import init_runtime_config, load_dag_trading_settings, load_mysql_config
from src.common.utils.airflow.date import context_logical_date_in_timezone
from src.common.utils.airflow.task_log import log_gate_decision
from src.common.utils.io.sql_loader import format_sql
from src.trading.tasks.fetch_s_trading_account import FetchSTradingAccount
from src.trading.tasks.fetch_s_trading_signal import FetchSTradingSignal
from src.trading.tasks.manage_pending_buy import ManagePendingBuy
from src.trading.tasks.manage_pending_sell import ManagePendingSell
from src.trading.tasks.setup_sell_order import SetupSellOrder
from src.trading.tasks.submit_eod_liquidation import SubmitEodLiquidation
from src.trading.tasks.submit_new_buy import SubmitNewBuy

_CONFIG_PATH = os.environ.get("INVESTBOT_CONFIG", "").strip()
if not _CONFIG_PATH:
    raise RuntimeError(
        "INVESTBOT_CONFIG is required to load dag_trading "
        "(e.g. export INVESTBOT_CONFIG=configs/dev/debug.json)"
    )
init_runtime_config(_CONFIG_PATH)

_SERVICE = "trading"
_TRADING = load_dag_trading_settings()
_TRADING_TZ = _TRADING.timezone

# dag_market.py의 insert_s_market_ohlcv_history_task outlet(Dataset)이 끝날 때마다, 또는 15:10/15:15 정각에 트리거된다
# dag_market이 실패/skip된 날도 장마감 청산이 보장되도록 함.
_DAG_SCHEDULE = DatasetOrTimeSchedule(
    timetable=CronTriggerTimetable("10,15 15 * * 1-5", timezone=str(_TRADING_TZ)),
    datasets=[Dataset("s_market_ohlcv_history")],
)

_TRADING_WINDOW_START = time(9, 30)
_TRADING_WINDOW_END = time(15, 15)
_NEW_BUY_CUTOFF = time(14, 30)
_LIQUIDATION_START = time(15, 10)

_OPEN_STATUSES = (
    STradingSignal.STATUS_PENDING,
    STradingSignal.STATUS_SUBMITTED,
    STradingSignal.STATUS_PARTIAL,
)

_TASK_EOD_LIQUIDATION = "submit_eod_liquidation"
_TASK_MANAGE_PENDING_BUY = "manage_pending_buy"
_TASK_MANAGE_PENDING_SELL = "manage_pending_sell"
_TASK_SETUP_SELL_ORDER = "setup_sell_order"
_TASK_SUBMIT_NEW_BUY = "submit_new_buy"
_TASK_LOG_NOOP = "log_noop"


def _slot_from_context(context: object) -> tuple[datetime, time] | None:
    base = context_logical_date_in_timezone(context, _TRADING_TZ)
    if base is None:
        return None
    return base, base.time().replace(second=0, microsecond=0)


def _is_market_open(market_date: date) -> bool | None:
    # dag_market.py / dag_dw_migration.py와 동일 — d_market_calendar 조회
    row = MySQLClient(load_mysql_config()).fetchone(
        """
        SELECT is_market_open
        FROM d_market_calendar
        WHERE market_date = %s
        """,
        (market_date,),
    )
    if row is None:
        return None
    return bool(row.get("is_market_open"))


def should_run_trading_day(**context: object) -> bool:
    """gate_trading_day — 거래일에만 dag_trading 실행."""
    slot = _slot_from_context(context)
    if slot is None:
        log_gate_decision(
            "gate_trading_day", allowed=False, reason="missing_schedule_slot", service=_SERVICE
        )
        return False

    slot_kst, _ = slot
    market_date = slot_kst.date()
    is_open = _is_market_open(market_date)
    if is_open is None:
        log_gate_decision(
            "gate_trading_day",
            allowed=False,
            reason="missing_calendar_row",
            service=_SERVICE,
            market_date=str(market_date),
        )
        return False
    if not is_open:
        log_gate_decision(
            "gate_trading_day",
            allowed=False,
            reason="not_a_trading_day",
            service=_SERVICE,
            market_date=str(market_date),
        )
        return False

    log_gate_decision(
        "gate_trading_day", allowed=True, reason="trading_day", service=_SERVICE, market_date=str(market_date)
    )
    return True


def should_run_trading_window(**context: object) -> bool:
    """gate_market_window_trading — 09:30~15:15 KST에만 실행."""
    slot = _slot_from_context(context)
    if slot is None:
        log_gate_decision(
            "gate_market_window_trading", allowed=False, reason="missing_schedule_slot", service=_SERVICE
        )
        return False

    slot_kst, slot_time = slot
    allowed = _TRADING_WINDOW_START <= slot_time <= _TRADING_WINDOW_END
    log_gate_decision(
        "gate_market_window_trading",
        allowed=allowed,
        reason="trading_window" if allowed else "outside_trading_window",
        service=_SERVICE,
        logical_date=str(slot_kst),
        schedule_slot_time=str(slot_time),
    )
    return allowed


def should_pass_kill_switch(**context: object) -> bool:
    """gate_kill_switch — config로 매매 전체(청산 포함)를 끌 수 있다.

    켜져 있으면 이 DAG run 전체가 skip된다. 이 경우 장마감 청산도 직접 처리 필요.
    """
    settings = load_dag_trading_settings()
    allowed = not settings.kill_switch
    log_gate_decision(
        "gate_kill_switch",
        allowed=allowed,
        reason="kill_switch_off" if allowed else "kill_switch_on",
        service=_SERVICE,
    )
    return allowed


def choose_execution_state(**context: object) -> str:
    """분기 함수 — 계좌/미체결 상태와 시각만으로 다음 task_id를 고른다.

    우선순위: ⑤ 장마감 청산 > ② 매수 대기 관리 > ④ 매도 관리 > ③ 매도 설정 > ① 신규 매수 > 아무것도 안 함.

    열린 매도 신호가 있어도 그게 시장가(STOP_LOSS_Q1, EOD_LIQUIDATION)면 manage_pending_sell로
    보내지 않는다 — manage_pending_sell은 Q3 지정가 미체결만 다루므로 시장가 체결을 그냥 기다리도록 noop으로 보낸다.
    """
    slot = _slot_from_context(context)
    slot_time = slot[1] if slot is not None else None

    settings = load_dag_trading_settings()
    db = MySQLClient(load_mysql_config())

    held_rows = db.fetchall(
        format_sql(_SERVICE, "select_s_trading_account_held"),
        (settings.account_no, STradingAccount.CASH_ASSET_TYPE),
    )
    held_qty = int(held_rows[0]["own_quantity"]) if held_rows else 0
    asset_code = str(held_rows[0]["asset_code"]) if held_rows else None

    open_buy = db.fetchone(
        format_sql(_SERVICE, "select_s_trading_signal_open_buy_q2"),
        (STradingSignal.SIGNAL_REASON_BUY_Q2, *_OPEN_STATUSES),
    )
    open_sell = None
    if asset_code is not None:
        open_sell = db.fetchone(
            format_sql(_SERVICE, "select_s_trading_signal_open_latest"),
            (asset_code, STradingSignal.SIGNAL_TYPE_SELL, *_OPEN_STATUSES),
        )
    open_sell_is_limit = (
        open_sell is not None
        and open_sell["signal_reason"] == STradingSignal.SIGNAL_REASON_TAKE_PROFIT_Q3
    )
    waiting_market_sell = open_sell is not None and not open_sell_is_limit

    if slot_time is not None and slot_time >= _LIQUIDATION_START:
        task_id = _TASK_EOD_LIQUIDATION
    elif open_buy is not None:
        task_id = _TASK_MANAGE_PENDING_BUY
    elif held_qty > 0 and open_sell_is_limit:
        task_id = _TASK_MANAGE_PENDING_SELL
    elif held_qty > 0 and waiting_market_sell:
        task_id = _TASK_LOG_NOOP
    elif held_qty > 0:
        task_id = _TASK_SETUP_SELL_ORDER
    elif slot_time is not None and slot_time < _NEW_BUY_CUTOFF:
        task_id = _TASK_SUBMIT_NEW_BUY
    else:
        task_id = _TASK_LOG_NOOP

    log_gate_decision(
        "choose_execution_state",
        allowed=True,
        reason=task_id,
        service=_SERVICE,
        held_qty=held_qty,
        open_buy=bool(open_buy),
        open_sell=bool(open_sell),
        open_sell_reason=str(open_sell["signal_reason"]) if open_sell is not None else None,
        waiting_market_sell=waiting_market_sell,
        schedule_slot_time=str(slot_time),
    )
    return task_id


def log_noop(**context: object) -> bool:
    """보유 0 + 미체결 없음 + 14:30 이후 — 아무것도 하지 않는다. 사유만 로그에 남긴다."""
    log_gate_decision("log_noop", allowed=True, reason="no_action_window", service=_SERVICE)
    return True


default_args = {
    "owner": "trading",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="dag_trading",
    description="계좌 상태 확인 → 밴드 분석 → 매매 주문 집행",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=_DAG_SCHEDULE,
    catchup=False,
    max_active_runs=1,
    tags=["trading"],
) as dag:
    fetch_signal = FetchSTradingSignal()
    fetch_account = FetchSTradingAccount()
    submit_new_buy = SubmitNewBuy()
    manage_pending_buy = ManagePendingBuy()
    manage_pending_sell = ManagePendingSell()
    setup_sell_order = SetupSellOrder()
    submit_eod_liquidation = SubmitEodLiquidation()

    gate_trading_day_task = ShortCircuitOperator(
        task_id="gate_trading_day", python_callable=should_run_trading_day
    )
    gate_market_window_task = ShortCircuitOperator(
        task_id="gate_market_window_trading", python_callable=should_run_trading_window
    )
    gate_kill_switch_task = ShortCircuitOperator(
        task_id="gate_kill_switch", python_callable=should_pass_kill_switch
    )

    fetch_signal_task = PythonOperator(
        task_id="fetch_s_trading_signal", python_callable=fetch_signal.run
    )
    fetch_account_task = PythonOperator(
        task_id="fetch_s_trading_account", python_callable=fetch_account.run
    )

    branch_task = BranchPythonOperator(
        task_id="choose_execution_state", python_callable=choose_execution_state
    )

    submit_eod_liquidation_task = PythonOperator(
        task_id=_TASK_EOD_LIQUIDATION, python_callable=submit_eod_liquidation.run, retries=0
    )
    manage_pending_buy_task = PythonOperator(
        task_id=_TASK_MANAGE_PENDING_BUY, python_callable=manage_pending_buy.run, retries=0
    )
    manage_pending_sell_task = PythonOperator(
        task_id=_TASK_MANAGE_PENDING_SELL, python_callable=manage_pending_sell.run, retries=0
    )
    setup_sell_order_task = PythonOperator(
        task_id=_TASK_SETUP_SELL_ORDER, python_callable=setup_sell_order.run, retries=0
    )
    submit_new_buy_task = PythonOperator(
        task_id=_TASK_SUBMIT_NEW_BUY, python_callable=submit_new_buy.run, retries=0
    )
    log_noop_task = PythonOperator(task_id=_TASK_LOG_NOOP, python_callable=log_noop)

    (
        gate_trading_day_task
        >> gate_market_window_task
        >> gate_kill_switch_task
        >> fetch_signal_task
        >> fetch_account_task
        >> branch_task
    )
    branch_task >> [
        submit_eod_liquidation_task,
        manage_pending_buy_task,
        manage_pending_sell_task,
        setup_sell_order_task,
        submit_new_buy_task,
        log_noop_task,
    ]
