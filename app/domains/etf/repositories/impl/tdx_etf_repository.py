from __future__ import annotations

from typing import List, Optional
from app.domains.etf.entities.etf import ETF, ETFBar, ETFInfo
from app.domains.etf.repositories.etf_repository import ETFRepository
from app.infrastructure.provider_protocols import MarketDataProviderProtocol, AltDataProviderProtocol


class TdxETFRepository(ETFRepository):
    """基于TDX的ETF仓储实现"""

    def __init__(self, provider: MarketDataProviderProtocol, akshare_provider: Optional[AltDataProviderProtocol] = None):
        self.provider = provider
        self.akshare_provider = akshare_provider

    async def get_etf_quote(self, symbol: str, market: str) -> Optional[ETF]:
        """获取ETF实时报价（带超时保护和快速失败）"""
        import asyncio
        import logging
        logger = logging.getLogger(__name__)
        
        try:
            # 添加超时保护，避免provider长时间阻塞
            # 使用较短的超时时间，快速失败
            # provider内部会处理连接，但如果连接很慢，这里会快速超时
            data = await asyncio.wait_for(
                self.provider.get_quote(symbol, market),
                timeout=3.0  # 3秒超时，快速失败（避免用户等待太久）
            )
            if not data or (not data.get("code") and not data.get("price")):
                return None
            
            return ETF(
                symbol=data.get("code", symbol),
                market=market,
                name=data.get("name"),
                last_price=float(data.get("price", 0)),
                open_price=float(data.get("open", 0)),
                high_price=float(data.get("high", 0)),
                low_price=float(data.get("low", 0)),
                pre_close_price=float(data.get("last_close", data.get("pre_close", 0))),
                volume=int(data.get("vol", 0)),
                amount=float(data.get("amount", 0)),
            )
        except asyncio.TimeoutError:
            # 超时异常需要向上传播，让路由层捕获并返回504
            logger.warning(f"Repository层获取ETF报价超时: symbol={symbol}, market={market}")
            raise  # 重新抛出异常，让路由层处理
        except RuntimeError as e:
            # 连接失败，快速返回None（这是真正的数据不可用，不是超时）
            if "Failed to connect" in str(e):
                logger.warning(f"TDX连接失败: symbol={symbol}, market={market}")
            return None
        except Exception as e:
            logger.error(f"获取ETF报价异常: symbol={symbol}, market={market}, error={e}", exc_info=True)
            return None

    async def get_etf_bars(self, symbol: str, market: str, category: str, limit: int) -> List[ETFBar]:
        """获取ETFK线数据"""
        try:
            data = await self.provider.get_k_data(symbol, market, category, limit)
            if not data:
                return []
            
            bars = []
            for item in data:
                bars.append(ETFBar(
                    symbol=symbol,
                    market=market,
                    category=category,
                    time=item.get("datetime"),
                    open_price=float(item.get("open", 0)),
                    high_price=float(item.get("high", 0)),
                    low_price=float(item.get("low", 0)),
                    close_price=float(item.get("close", 0)),
                    volume=int(item.get("vol", 0)),
                    amount=float(item.get("amount", 0)),
                ))
            return bars
        except Exception:
            return []

    async def get_etf_info(self, symbol: str, market: str) -> Optional[ETFInfo]:
        """获取ETF基本信息"""
        try:
            # ETF信息通常从列表中获取，这里简化处理
            return ETFInfo(
                symbol=symbol,
                market=market,
                name=f"ETF {symbol}",
            )
        except Exception:
            return None

    async def list_etfs(self, market: str, limit: Optional[int] = None) -> List[ETFInfo]:
        """获取ETF列表，默认使用akshare数据源，失败时回退到pytdx"""
        import logging
        logger = logging.getLogger(__name__)
        
        # 优先使用akshare数据源
        if self.akshare_provider:
            try:
                logger.info(f"使用akshare获取ETF列表: market={market}")
                data = await self.akshare_provider.get_etf_list(market, limit)
                if data:
                    etfs = []
                    for item in data:
                        symbol = item.get("symbol", "")
                        if not symbol:
                            continue
                        etfs.append(ETFInfo(
                            symbol=symbol,
                            market=item.get("market", market),
                            name=item.get("name"),
                            fund_manager=item.get("fund_manager"),
                            establishment_date=item.get("establishment_date"),
                            tracking_index=item.get("tracking_index"),
                            management_fee=float(item.get("management_fee", 0)),
                            custody_fee=float(item.get("custody_fee", 0)),
                            tracking_fee=float(item.get("tracking_fee", 0)),
                        ))
                    logger.info(f"成功从akshare获取ETF列表: market={market}, count={len(etfs)}")
                    return etfs
                else:
                    logger.warning(f"akshare返回空列表: market={market}，尝试使用pytdx")
            except Exception as e:
                logger.warning(f"akshare获取ETF列表失败: {e}，尝试使用pytdx作为回退", exc_info=True)
        
        # 回退到pytdx数据源
        try:
            logger.info(f"使用pytdx获取ETF列表: market={market}")
            # 注意：list_etfs 可能会很慢，因为它需要扫描所有证券
            data = await self.provider.list_etfs(market, limit)
            if not data:
                logger.warning(f"ETF列表为空: market={market}")
                return []
            
            etfs = []
            for item in data:
                # pytdx_provider 返回的字段是 "symbol" 而不是 "code"
                symbol = item.get("symbol") or item.get("code", "")
                if not symbol:
                    continue
                etfs.append(ETFInfo(
                    symbol=symbol,
                    market=market,
                    name=item.get("name"),
                    fund_manager=item.get("fund_manager"),
                    establishment_date=item.get("establishment_date"),
                    tracking_index=item.get("tracking_index"),
                    management_fee=float(item.get("management_fee", 0)),
                    custody_fee=float(item.get("custody_fee", 0)),
                    tracking_fee=float(item.get("tracking_fee", 0)),
                ))
            logger.info(f"成功从pytdx获取ETF列表: market={market}, count={len(etfs)}")
            return etfs
        except Exception as e:
            logger.error(f"获取ETF列表失败: {e}", exc_info=True)
            return []

    async def list_etfs_paged(self, market: str, page: int, size: int) -> List[ETFInfo]:
        """分页获取ETF列表"""
        try:
            # 简化实现，实际应该支持分页
            return await self.list_etfs(market)
        except Exception:
            return []