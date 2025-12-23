from __future__ import annotations

from datetime import datetime
from typing import Optional
from dataclasses import dataclass


@dataclass
class ETF:
    """ETF实体"""
    symbol: str
    market: str
    name: Optional[str] = None
    last_price: float = 0.0
    open_price: float = 0.0
    high_price: float = 0.0
    low_price: float = 0.0
    pre_close_price: float = 0.0
    volume: int = 0
    amount: float = 0.0
    timestamp: Optional[datetime] = None
    
    # ETF特有属性
    nav: float = 0.0           # 净值
    nav_timestamp: Optional[datetime] = None
    discount_rate: float = 0.0  # 折溢价率
    tracking_error: float = 0.0 # 跟踪误差

    def __post_init__(self):
        if self.timestamp is None:
            self.timestamp = datetime.now()


@dataclass
class ETFBar:
    """ETFK线数据实体"""
    symbol: str
    market: str
    category: str  # 'day', '60m', etc
    time: datetime
    open_price: float
    high_price: float
    low_price: float
    close_price: float
    volume: int
    amount: float


@dataclass
class ETFInfo:
    """ETF基本信息实体"""
    symbol: str
    market: str
    name: Optional[str] = None
    fund_manager: Optional[str] = None
    establishment_date: Optional[datetime] = None
    tracking_index: Optional[str] = None
    management_fee: float = 0.0
    custody_fee: float = 0.0
    tracking_fee: float = 0.0