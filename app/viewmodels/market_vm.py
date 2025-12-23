"""
MarketViewModel 兼容层 - 简化版本，直接使用Provider获取数据
"""
from __future__ import annotations

import asyncio
from datetime import datetime
from typing import Optional, Dict, Any

from app.core.cache.base import CacheBackend
from app.domain.models import BarsResponse, Bar
import logging

logger = logging.getLogger(__name__)


class MarketViewModel:
    def __init__(self, cache: CacheBackend, provider=None, akshare_provider=None) -> None:
        # 保存提供者引用
        self.cache = cache
        self.provider = provider
        self.akshare_provider = akshare_provider

    async def get_quote(self, symbol: str, market: str):
        """获取股票实时报价（带缓存）"""
        if not self.provider:
            return None
        
        # 尝试从缓存获取
        cache_key = f"quote:{market}:{symbol}"
        try:
            cached = await self.cache.get(cache_key)
            if cached:
                import json
                data = json.loads(cached) if isinstance(cached, str) else cached
                return data
        except Exception:
            pass
        
        try:
            # 使用provider的异步方法获取报价
            result = await self.provider.get_quote(symbol, market)
            if result:
                quote = {
                    "symbol": result.get("code") or result.get("symbol", symbol),
                    "market": market,
                    "name": result.get("name", ""),
                    "last": result.get("price", 0),
                    "last_price": result.get("price", 0),
                    "open": result.get("open", 0),
                    "open_price": result.get("open", 0),
                    "high": result.get("high", 0),
                    "high_price": result.get("high", 0),
                    "low": result.get("low", 0),
                    "low_price": result.get("low", 0),
                    "pre_close": result.get("last_close") or result.get("pre_close", 0),
                    "pre_close_price": result.get("last_close") or result.get("pre_close", 0),
                    "volume": result.get("vol") or result.get("volume", 0),
                    "amount": result.get("amount", 0),
                    "timestamp": result.get("time") or result.get("timestamp", "")
                }
                
                # 写入缓存（3秒TTL）
                try:
                    import json
                    await self.cache.set(cache_key, json.dumps(quote), ttl=3)
                except Exception:
                    pass
                
                return quote
            return None
        except Exception as e:
            logger.error(f"获取股票报价失败: symbol={symbol}, market={market}, error={e}", exc_info=True)
            return None

    async def get_quotes_batch(self, pairs):
        """获取批量报价（带缓存）"""
        if not self.provider:
            return []
        
        try:
            # 尝试从缓存获取部分数据
            cached_quotes = {}
            uncached_pairs = []
            
            for mkt, sym in pairs:
                cache_key = f"quote:{mkt}:{sym}"
                try:
                    cached = await self.cache.get(cache_key)
                    if cached:
                        import json
                        data = json.loads(cached) if isinstance(cached, str) else cached
                        cached_quotes[sym] = data
                    else:
                        uncached_pairs.append((mkt, sym))
                except Exception:
                    uncached_pairs.append((mkt, sym))
            
            # 只获取未缓存的数据
            quotes = list(cached_quotes.values())
            
            if uncached_pairs:
                # 使用provider的异步方法获取批量报价（带超时保护）
                try:
                    # 添加超时保护，避免长时间阻塞（2秒超时，快速失败）
                    result = await asyncio.wait_for(
                        self.provider.get_quotes_batch(uncached_pairs),
                        timeout=2.0  # 减少到2秒，更快失败
                    )
                    if result:
                        for item in result:
                            symbol = item.get("symbol") or item.get("code", "")
                            if not symbol:
                                continue
                            
                            quote = {
                                "symbol": symbol,
                                "market": item.get("market", ""),
                                "name": item.get("name", ""),
                                "last": item.get("price") or item.get("last", 0),
                                "open": item.get("open", 0),
                                "high": item.get("high", 0),
                                "low": item.get("low", 0),
                                "pre_close": item.get("last_close") or item.get("pre_close", 0),
                                "volume": item.get("vol") or item.get("volume", 0),
                                "amount": item.get("amount", 0),
                                "timestamp": item.get("time") or item.get("timestamp", "")
                            }
                            quotes.append(quote)
                            
                            # 写入缓存（3秒TTL，批量报价缓存时间稍短）
                            cache_key = f"quote:{quote['market']}:{symbol}"
                            try:
                                import json
                                await self.cache.set(cache_key, json.dumps(quote), ttl=3)
                            except Exception:
                                pass
                except asyncio.TimeoutError:
                    # 超时情况下，返回已缓存的数据（如果有）
                    if quotes:
                        logger.debug(f"获取批量报价超时，返回缓存数据: pairs={uncached_pairs}, cached_count={len(quotes)}")
                    else:
                        logger.warning(f"获取批量报价超时且无缓存数据: pairs={uncached_pairs}")
                    return quotes
                except Exception as e:
                    logger.error(f"使用provider异步方法获取批量报价失败: {e}")
                    # 不尝试同步方法，直接返回已缓存的数据（如果有）
                    return quotes
            
            return quotes
        except Exception as e:
            logger.error(f"获取批量报价失败: {e}", exc_info=True)
            return []

    async def get_bars(self, symbol: str, market: str, category: str, limit: int, adjust: str = "none") -> BarsResponse:
        """获取K线数据，返回BarsResponse对象"""
        if not self.provider:
            return BarsResponse(
                symbol=symbol,
                market=market,
                category=category,
                count=0,
                bars=[],
                name=None
            )
            
        try:
            # 根据category映射到TDX的周期类型
            category_map = {
                "day": 9,      # 日线
                "week": 5,     # 周线
                "month": 6,    # 月线
                "60m": 4,      # 60分钟
                "30m": 3,      # 30分钟
                "15m": 1,      # 15分钟
                "5m": 0,       # 5分钟
            }
            
            period = category_map.get(category, 9)  # 默认日线
            market_code = 1 if market.upper() == "SH" else 0
            
            result = self.provider._api.get_security_bars(period, market_code, symbol, 0, limit)
            
            bars = []
            if result:
                for item in result:
                    # 解析时间字符串
                    time_str = item.get("datetime", "")
                    try:
                        if isinstance(time_str, str):
                            # 尝试解析时间字符串
                            if len(time_str) == 8:  # YYYYMMDD
                                bar_time = datetime.strptime(time_str, "%Y%m%d")
                            elif len(time_str) == 14:  # YYYYMMDDHHMMSS
                                bar_time = datetime.strptime(time_str, "%Y%m%d%H%M%S")
                            else:
                                bar_time = datetime.now()
                        else:
                            bar_time = datetime.now()
                    except Exception:
                        bar_time = datetime.now()
                    
                    bar = Bar(
                        symbol=symbol,
                        market=market,
                        category=category,
                        time=bar_time,
                        open=float(item.get("open", 0)),
                        high=float(item.get("high", 0)),
                        low=float(item.get("low", 0)),
                        close=float(item.get("close", 0)),
                        volume=int(item.get("vol", 0)),
                        amount=float(item.get("amount", 0))
                    )
                    bars.append(bar)
            
            return BarsResponse(
                symbol=symbol,
                market=market,
                category=category,
                count=len(bars),
                bars=bars,
                name=None
            )
        except Exception as e:
            logger.error(f"获取K线数据失败: symbol={symbol}, market={market}, category={category}, error={e}", exc_info=True)
            return BarsResponse(
                symbol=symbol,
                market=market,
                category=category,
                count=0,
                bars=[],
                name=None
            )

    async def get_realtime_bars(self, symbol: str, market: str, category: str, limit: int, adjust: str = "none"):
        """获取实时K线数据（兼容方法）"""
        bars_resp = await self.get_bars(symbol, market, category, limit, adjust)
        return bars_resp.bars

    async def get_stock_info(self, symbol: str, market: str) -> Dict[str, Any]:
        """获取股票基本信息"""
        if not self.provider:
            return {}
        
        try:
            market_code = 1 if market.upper() == "SH" else 0
            result = self.provider._api.get_security_quotes([(market_code, symbol)])
            if result and len(result) > 0:
                item = result[0]
                return {
                    "symbol": item.get("code", symbol),
                    "market": market,
                    "name": item.get("name", ""),
                    "stock_name": item.get("name", ""),
                }
            return {}
        except Exception as e:
            logger.error(f"获取股票信息失败: symbol={symbol}, market={market}, error={e}")
            return {}

