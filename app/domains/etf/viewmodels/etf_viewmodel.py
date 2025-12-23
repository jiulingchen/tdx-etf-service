from __future__ import annotations

import json
import logging
from datetime import datetime
from typing import List, Dict, Any, Optional

from app.core.cache.base import CacheBackend
from app.domains.etf.services.etf_service import ETFService
from app.domains.etf.entities.etf import ETF, ETFBar
from app.domains.etf.repositories.impl.tdx_etf_repository import TdxETFRepository

logger = logging.getLogger(__name__)


class ETFViewModel:
    """ETF视图模型，基于DDD架构"""

    def __init__(self, cache: CacheBackend, service: ETFService) -> None:
        self.cache = cache
        self.service = service

    async def get_quote(self, symbol: str, market: str) -> Optional[ETF]:
        """获取ETF实时报价（带缓存）"""
        cache_key = f"etf:quote:{market}:{symbol}"
        
        # 尝试从缓存获取（缓存5秒）
        try:
            cached = await self.cache.get(cache_key)
            if cached:
                import json
                data = json.loads(cached) if isinstance(cached, str) else cached
                return ETF(
                    symbol=data.get("symbol", symbol),
                    market=data.get("market", market),
                    name=data.get("name"),
                    last_price=float(data.get("last_price", 0)),
                    open_price=float(data.get("open_price", 0)),
                    high_price=float(data.get("high_price", 0)),
                    low_price=float(data.get("low_price", 0)),
                    pre_close_price=float(data.get("pre_close_price", 0)),
                    volume=int(data.get("volume", 0)),
                    amount=float(data.get("amount", 0)),
                    timestamp=datetime.fromisoformat(data["timestamp"]) if data.get("timestamp") else None,
                    nav=float(data.get("nav", 0)),
                    discount_rate=float(data.get("discount_rate", 0)),
                )
        except Exception as e:
            logger.debug(f"缓存读取失败: {e}")
        
        # 从服务获取
        etf = await self.service.get_etf_quote(symbol, market)
        
        # 写入缓存（5秒TTL）
        if etf:
            try:
                cache_data = {
                    "symbol": etf.symbol,
                    "market": etf.market,
                    "name": etf.name,
                    "last_price": etf.last_price,
                    "open_price": etf.open_price,
                    "high_price": etf.high_price,
                    "low_price": etf.low_price,
                    "pre_close_price": etf.pre_close_price,
                    "volume": etf.volume,
                    "amount": etf.amount,
                    "timestamp": etf.timestamp.isoformat() if etf.timestamp else None,
                    "nav": etf.nav,
                    "discount_rate": etf.discount_rate,
                }
                import json
                await self.cache.set(cache_key, json.dumps(cache_data), ttl=5)  # 5秒缓存
            except Exception as e:
                logger.debug(f"缓存写入失败: {e}")
        
        return etf

    async def get_bars(self, symbol: str, market: str, category: str, limit: int) -> List[ETFBar]:
        """获取ETFK线数据"""
        return await self.service.get_etf_bars(symbol, market, category, limit)

    async def list_etfs(self, market: str, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """获取ETF列表"""
        try:
            etfs = await self.service.list_etfs(market, limit)
            # ETFInfo doesn't have nav/discount_rate, set defaults
            # These can be fetched separately via the quote endpoint if needed
            return [
                {
                    "symbol": etf_info.symbol,
                    "name": etf_info.name,
                    "market": etf_info.market or market,
                    "nav": 0.0,  # NAV requires quote data, fetch separately if needed
                    "discount_rate": 0.0  # Discount rate requires quote data, fetch separately if needed
                }
                for etf_info in etfs
            ]
        except Exception as e:
            logger.error(f"获取ETF列表失败: {e}", exc_info=True)
            return []

    async def list_etfs_paged(self, market: str, page: int, size: int) -> Dict[str, Any]:
        """分页获取ETF列表"""
        try:
            etfs = await self.service.list_etfs_paged(market, page, size)
            # ETFInfo doesn't have nav/discount_rate, set defaults
            # These can be fetched separately via the quote endpoint if needed
            result_data = [
                {
                    "symbol": etf_info.symbol,
                    "name": etf_info.name,
                    "market": etf_info.market or market,
                    "nav": 0.0,  # NAV requires quote data, fetch separately if needed
                    "discount_rate": 0.0  # Discount rate requires quote data, fetch separately if needed
                }
                for etf_info in etfs
            ]
            
            # Apply pagination
            total = len(result_data)
            start = (page - 1) * size
            end = start + size
            paginated_data = result_data[start:end]
            
            return {
                "data": paginated_data,
                "total": total,
                "page": page,
                "size": size,
                "pages": (total + size - 1) // size if size > 0 else 0
            }
        except Exception as e:
            logger.error(f"分页获取ETF列表失败: {e}", exc_info=True)
            return {
                "data": [],
                "total": 0,
                "page": page,
                "size": size,
                "pages": 0
            }