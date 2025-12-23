from __future__ import annotations

from datetime import datetime
from typing import Literal, Optional, Any, Dict, List

from pydantic import BaseModel, Field

MarketLiteral = Literal["SH", "SZ"]


class Quote(BaseModel):
    symbol: str
    market: MarketLiteral
    name: Optional[str] = None
    last: float = Field(..., description="最新成交价")
    open: float
    high: float
    low: float
    pre_close: float
    volume: int
    amount: float
    timestamp: datetime


class Bar(BaseModel):
    symbol: str
    market: MarketLiteral
    category: str  # 'day', '60m', etc
    time: datetime
    open: float
    high: float
    low: float
    close: float
    volume: int
    amount: float


class BarsResponse(BaseModel):
    symbol: str
    market: MarketLiteral
    category: str
    count: int
    bars: list[Bar]
    name: Optional[str] = None


class StockInfo(BaseModel):
    symbol: str
    market: MarketLiteral
    name: Optional[str] = None
    finance: Dict[str, Any] = {}
    categories: List[Dict[str, Any]] = []

