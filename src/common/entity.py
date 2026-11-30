"""Domain entity dataclasses — d_*, s_*, f_* 테이블과 1:1 매핑."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time
from typing import Any, ClassVar, Literal

EntityType = Literal["account", "asset", "sector", "index", "theme", "ohlcv"]
OrderAction = Literal["long", "short"]


@dataclass
class Account:
    """Dimension: ``d_account``."""

    TABLE: ClassVar[str] = "d_account"

    id: str
    number: str
    source: str
    name: str
    description: str = ""
    created_datetime: datetime | None = None
    opened_datetime: datetime | None = None
    closed_datetime: datetime | None = None


@dataclass
class Asset:
    """Dimension: ``d_asset``."""

    TABLE: ClassVar[str] = "d_asset"

    id: str
    source: str
    name: str
    ticker: str
    type: str
    description: str = ""
    region: str = ""
    created_datetime: datetime | None = None
    listed_datetime: datetime | None = None
    delisted_datetime: datetime | None = None
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class Sector:
    """Dimension: ``d_sector``."""

    TABLE: ClassVar[str] = "d_sector"

    id: str
    name: str
    source: str
    description: str = ""
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class Index:
    """Dimension: ``d_index``."""

    TABLE: ClassVar[str] = "d_index"

    id: str
    name: str
    source: str
    description: str = ""
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class Theme:
    """Dimension: ``d_theme``."""

    TABLE: ClassVar[str] = "d_theme"

    id: str
    name: str
    source: str
    description: str = ""
    details: dict[str, Any] = field(default_factory=dict)


@dataclass
class OHLCV:
    """Fact: ``f_ohlcv`` (자산별 파티션/테이블은 서비스 레이어에서 결정)."""

    TABLE: ClassVar[str] = "f_ohlcv"

    open: float
    high: float
    low: float
    close: float
    volume: float
    datetime: datetime | None = None
    asset_id: str = ""
    modified_datetime: datetime | None = None


@dataclass
class DMarketAssetMaster:
    """Dimension: ``d_market_asset_master``."""

    TABLE: ClassVar[str] = "d_market_asset_master"

    asset_type: str
    asset_code: str
    asset_name: str
    is_tradable: int = 1
    is_target: int = 0
    created_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass
class DMarketCalendar:
    """Dimension: ``d_market_calendar`` (XKRX 거래일 스냅샷)."""

    TABLE: ClassVar[str] = "d_market_calendar"

    market_date: date
    is_market_open: int
    market_open_time: time | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None


@dataclass
class SMarketOhlcv:
    """Stage: ``s_market_ohlcv``."""

    TABLE: ClassVar[str] = "s_market_ohlcv"

    asset_type: str
    asset_code: str
    market_time: datetime
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: int
    created_at: datetime | None = None


@dataclass
class SMarketOhlcvHistory:
    """Stage history: ``s_market_ohlcv_history``."""

    TABLE: ClassVar[str] = "s_market_ohlcv_history"

    asset_type: str
    asset_code: str
    market_time: datetime
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: int
    partition_date: date
    partition_hour: int
    created_at: datetime | None = None


@dataclass
class STradingAccount:
    """Stage: ``s_trading_account`` (Overwrite). CASH 행은 asset_type='CASH', asset_code='KRW'."""

    TABLE: ClassVar[str] = "s_trading_account"
    CASH_ASSET_TYPE: ClassVar[str] = "CASH"
    CASH_ASSET_CODE: ClassVar[str] = "KRW"

    account_no: str
    asset_type: str
    asset_code: str
    own_quantity: int = 0
    trde_able_qty: int = 0
    own_amount: float = 0
    created_at: datetime | None = None


@dataclass
class FTradingAssetBand:
    """Fact: ``f_trading_asset_band`` (Overwrite)."""

    TABLE: ClassVar[str] = "f_trading_asset_band"

    # execution_state — 분기 task와 1:1 (f_trading_asset_band_history도 같은 값을 쓴다)
    EXECUTION_STATE_NEW_BUY: ClassVar[str] = "NEW_BUY"  # ① submit_new_buy
    EXECUTION_STATE_PENDING_BUY: ClassVar[str] = "PENDING_BUY"  # ② manage_pending_buy
    EXECUTION_STATE_SELL_SETUP: ClassVar[str] = "SELL_SETUP"  # ③ setup_sell_order
    EXECUTION_STATE_SELL_MANAGE: ClassVar[str] = "SELL_MANAGE"  # ④ manage_pending_sell

    asset_type: str
    asset_code: str
    band_q1: float
    band_q2: float
    band_q3: float
    start_market_time: datetime
    end_market_time: datetime
    execution_state: str
    created_at: datetime | None = None


@dataclass
class FTradingAssetBandHistory:
    """Fact history: ``f_trading_asset_band_history`` (Insert, append-only)."""

    TABLE: ClassVar[str] = "f_trading_asset_band_history"

    asset_type: str
    asset_code: str
    band_q1: float
    band_q2: float
    band_q3: float
    start_market_time: datetime
    end_market_time: datetime
    execution_state: str
    created_at: datetime | None = None
    id: int | None = None


@dataclass
class STradingSignal:
    """Stage: ``s_trading_signal`` (Insert). 정정 1회 = 새 행."""

    TABLE: ClassVar[str] = "s_trading_signal"

    # status
    STATUS_PENDING: ClassVar[str] = "PENDING"
    STATUS_SUBMITTED: ClassVar[str] = "SUBMITTED"
    STATUS_MODIFIED: ClassVar[str] = "MODIFIED"
    STATUS_FILLED: ClassVar[str] = "FILLED"
    STATUS_PARTIAL: ClassVar[str] = "PARTIAL"
    STATUS_CANCELLED: ClassVar[str] = "CANCELLED"  # filled_qty > 0 이면 부분 체결 후 잔량 취소
    STATUS_FAILED: ClassVar[str] = "FAILED"

    # signal_type
    SIGNAL_TYPE_BUY: ClassVar[str] = "BUY"
    SIGNAL_TYPE_SELL: ClassVar[str] = "SELL"

    # order_type
    ORDER_TYPE_LIMIT: ClassVar[str] = "LIMIT"
    ORDER_TYPE_MARKET: ClassVar[str] = "MARKET"

    # signal_reason
    SIGNAL_REASON_BUY_Q2: ClassVar[str] = "BUY_Q2"
    SIGNAL_REASON_TAKE_PROFIT_Q3: ClassVar[str] = "TAKE_PROFIT_Q3"
    SIGNAL_REASON_STOP_LOSS_Q1: ClassVar[str] = "STOP_LOSS_Q1"
    SIGNAL_REASON_EOD_LIQUIDATION: ClassVar[str] = "EOD_LIQUIDATION"

    account_no: str
    asset_type: str
    asset_code: str
    signal_type: str
    signal_reason: str
    order_type: str
    quantity: int
    status: str
    order_price: float | None = None
    filled_price: float | None = None
    filled_qty: int = 0
    order_no: str | None = None
    orig_order_no: str | None = None
    band_history_id: int | None = None
    created_at: datetime | None = None
    submitted_at: datetime | None = None
    filled_at: datetime | None = None
    updated_at: datetime | None = None
    id: int | None = None

    def to_insert_row(self) -> tuple[object, ...]:
        """``src/trading/sql/insert_s_trading_signal.sql``의 컬럼 순서와 반드시 같아야 한다."""
        return (
            self.account_no,
            self.asset_type,
            self.asset_code,
            self.signal_type,
            self.signal_reason,
            self.order_type,
            self.quantity,
            self.status,
            self.order_price,
            self.filled_price,
            self.filled_qty,
            self.order_no,
            self.orig_order_no,
            self.band_history_id,
            self.created_at,
            self.submitted_at,
            self.filled_at,
            self.updated_at,
        )


# Staging 테이블 접두사 — 서비스별 SQL 모듈에서 ``s_{service}_{entity}`` 형태로 사용
STAGING_PREFIX = "s_"
