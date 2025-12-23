from __future__ import annotations

from typing import List, Optional
from app.domains.etf.entities.etf import ETF, ETFBar, ETFInfo
from app.domains.etf.repositories.etf_repository import ETFRepository


class ETFService:
    """ETF应用服务"""

    def __init__(self, repository: ETFRepository):
        self.repository = repository

    async def get_etf_quote(self, symbol: str, market: str) -> Optional[ETF]:
        """获取ETF实时报价"""
        return await self.repository.get_etf_quote(symbol, market)

    async def get_etf_bars(self, symbol: str, market: str, category: str, limit: int) -> List[ETFBar]:
        """获取ETFK线数据"""
        return await self.repository.get_etf_bars(symbol, market, category, limit)

    async def get_etf_info(self, symbol: str, market: str) -> Optional[ETFInfo]:
        """获取ETF基本信息"""
        return await self.repository.get_etf_info(symbol, market)

    async def list_etfs(self, market: str, limit: Optional[int] = None) -> List[ETFInfo]:
        """获取ETF列表"""
        return await self.repository.list_etfs(market, limit)

    async def list_etfs_paged(self, market: str, page: int, size: int) -> List[ETFInfo]:
        """分页获取ETF列表"""
        return await self.repository.list_etfs_paged(market, page, size)