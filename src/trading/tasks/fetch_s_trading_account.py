"""태스크: fetch_s_trading_account — 계좌 잔고·현금 현황 수집.
태스크: fetch_s_trading_account — 계좌의 보유 종목과 현금을 가져온다.

키움 잔고(kt00018)와 예수금(kt00001)으로 s_trading_account를 새로 채운다.
봇이 사지 않은 종목이 있거나 봇 관리 종목이 두 개 이상이면 예외를 내고 멈춘다(봇 전용 계좌 전제).
"""

from __future__ import annotations

from datetime import datetime

from infra.db.rdbms.mysql import MySQLClient
from src.common.entity import STradingAccount
from src.common.kiwoom_api import KiwoomApi, KiwoomCredentials, parse_kiwoom_amount, parse_kiwoom_int
from src.common.utils.airflow.config import DagTradingSettings, load_dag_trading_settings, load_mysql_config
from src.common.utils.airflow.task_log import log_task_run
from src.common.utils.db.db_snapshot import replace_snapshot
from src.common.utils.io.sql_loader import format_sql
from src.trading.tasks import Task

_SERVICE = "trading"

_COLUMNS = (
    "account_no",
    "asset_type",
    "asset_code",
    "own_quantity",
    "trde_able_qty",
    "own_amount",
    "created_at",
)


def _kst_now(settings: DagTradingSettings) -> datetime:
    return datetime.now(settings.timezone).replace(tzinfo=None)


def _bot_managed_asset_codes(db: MySQLClient) -> set[str]:
    """봇이 순매수 상태로 보고 있는 종목코드 집합.
    """
    rows = db.fetchall(format_sql(_SERVICE, "select_s_trading_account_bot_managed_codes"))
    return {str(row["asset_code"]) for row in rows}


class FetchSTradingAccount(Task):
    def __init__(self) -> None:
        super().__init__("fetch_s_trading_account")

    def run(self, **context: object) -> int:
        with log_task_run(self.name, service=_SERVICE) as logger:
            settings = load_dag_trading_settings()
            api = KiwoomApi(KiwoomCredentials.from_env())
            db = MySQLClient(load_mysql_config())
            now = _kst_now(settings)

            balance_rows = api.fetch_account_balance()
            held: list[tuple[str, dict[str, object]]] = []
            for row in balance_rows:
                qty = parse_kiwoom_int(row.get("rmnd_qty"))
                if qty <= 0:
                    continue
                asset_code = str(row.get("stk_cd") or "").removeprefix("A").strip()
                if asset_code:
                    held.append((asset_code, row))

            if len(held) > 1:
                codes = [code for code, _ in held]
                raise RuntimeError(
                    f"fail-closed: account balance holds more than one asset: {codes}"
                )

            entities: list[STradingAccount] = []
            if held:
                asset_code, row = held[0]
                bot_codes = _bot_managed_asset_codes(db)
                if asset_code not in bot_codes:
                    raise RuntimeError(
                        f"fail-closed: account holds asset_code={asset_code} not explained by "
                        f"bot buy history (bot_managed={sorted(bot_codes)})"
                    )
                entities.append(
                    STradingAccount(
                        account_no=settings.account_no,
                        asset_type="STOCK",
                        asset_code=asset_code,
                        own_quantity=parse_kiwoom_int(row.get("rmnd_qty")),
                        trde_able_qty=parse_kiwoom_int(row.get("trde_able_qty")),
                        own_amount=parse_kiwoom_amount(row.get("evlt_amt")),
                        created_at=now,
                    )
                )

            deposit = api.fetch_deposit_detail()
            entities.append(
                STradingAccount(
                    account_no=settings.account_no,
                    asset_type=STradingAccount.CASH_ASSET_TYPE,
                    asset_code=STradingAccount.CASH_ASSET_CODE,
                    own_quantity=0,
                    trde_able_qty=0,
                    own_amount=parse_kiwoom_amount(deposit.get("ord_alow_amt")),
                    created_at=now,
                )
            )

            replace_snapshot(
                db,
                table=STradingAccount.TABLE,
                columns=_COLUMNS,
                rows=[
                    (
                        e.account_no,
                        e.asset_type,
                        e.asset_code,
                        e.own_quantity,
                        e.trde_able_qty,
                        e.own_amount,
                        e.created_at,
                    )
                    for e in entities
                ],
            )
            logger.info(
                "loaded table=%s rows=%d held_asset=%s",
                STradingAccount.TABLE,
                len(entities),
                held[0][0] if held else None,
            )
            return len(entities)
