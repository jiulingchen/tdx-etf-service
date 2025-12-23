from __future__ import annotations

from abc import ABC, abstractmethod
from typing import List, Optional
from app.domains.etf.entities.etf import ETF, ETFBar, ETFInfo


class ETFRepository(ABC):
    """ETF仓储接口"""

    @abstractmethod
    async def get_etf_quote(self, symbol: str, market: str) -> Optional[ETF]:
        """获取ETF实时报价"""
        pass

    @abstractmethod
    async def get_etf_bars(self, symbol: str, market: str, category: str, limit: int) -> List[ETFBar]:
        """获取ETFK线数据"""
        pass

    @abstractmethod
    async def get_etf_info(self, symbol: str, market: str) -> Optional[ETFInfo]:
        """获取ETF基本信息"""
        pass

    @abstractmethod
    async def list_etfs(self, market: str, limit: Optional[int] = None) -> List[ETFInfo]:
        """获取ETF列表"""
        pass

    @abstractmethod
    async def list_etfs_paged(self, market: str, page: int, size: int) -> List[ETFInfo]:
        """分页获取ETF列表"""
        pass