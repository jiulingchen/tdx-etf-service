"""
数据发布服务 - 定期获取ETF数据并发布到Redis Pub/Sub

功能：
- 定期从数据源获取ETF报价和K线数据
- 将数据发布到Redis通道
- 支持订阅者列表管理
- 自动调整发布频率（实时性优化）
"""
import asyncio
import logging
from typing import Dict, Set, List, Tuple, Optional
from datetime import datetime, timedelta
from collections import defaultdict

from app.core.pubsub_publisher import PubSubPublisher
from app.infrastructure.provider_protocols import MarketDataProviderProtocol
from app.domains.etf.services.etf_service import ETFService

logger = logging.getLogger(__name__)


class DataPublisherService:
    """
    数据发布服务
    
    功能：
    - 跟踪活跃的订阅者（通过Redis通道订阅数）
    - 只为有订阅者的标的发布数据
    - 动态调整发布频率（实时性优化：0.1-0.3秒）
    - 批量获取和发布数据
    """
    
    def __init__(
        self,
        publisher: PubSubPublisher,
        provider: MarketDataProviderProtocol,
        etf_service: Optional[ETFService] = None,
        base_interval_seconds: float = 0.3,  # 实时性优化：基础间隔0.3秒
        min_interval_seconds: float = 0.1,   # 实时性优化：最小间隔0.1秒
        max_interval_seconds: float = 2.0,   # 最大间隔2秒（无订阅者时）
    ):
        self.publisher = publisher
        self.provider = provider
        self.etf_service = etf_service  # 用于获取K线数据
        self.base_interval = base_interval_seconds
        self.min_interval = min_interval_seconds
        self.max_interval = max_interval_seconds
        
        # 跟踪订阅的标的
        # {channel: (market, symbol, category, last_publish_time)}
        self.subscribed_symbols: Dict[str, Tuple[str, str, Optional[str], datetime]] = {}
        self._lock = asyncio.Lock()
        
        # 运行状态
        self.running = False
        self._publish_task: Optional[asyncio.Task] = None
    
    async def start(self):
        """启动数据发布服务"""
        if self.running:
            logger.warning("[ETF-DataPublisherService] 服务已在运行")
            return
        
        self.running = True
        await self.publisher.connect()
        
        # 启动发布任务
        self._publish_task = asyncio.create_task(self._publish_loop())
        logger.info("[ETF-DataPublisherService] 数据发布服务已启动")
    
    async def stop(self):
        """停止数据发布服务"""
        self.running = False
        
        if self._publish_task:
            self._publish_task.cancel()
            try:
                await self._publish_task
            except asyncio.CancelledError:
                pass
        
        await self.publisher.disconnect()
        logger.info("[ETF-DataPublisherService] 数据发布服务已停止")
    
    async def register_subscription(
        self,
        channel: str,
        market: str,
        symbol: str,
        category: Optional[str] = None,
    ):
        """注册订阅（当有WebSocket连接订阅某个通道时调用）"""
        async with self._lock:
            self.subscribed_symbols[channel] = (
                market,
                symbol,
                category,
                datetime.now(),
            )
            logger.debug(
                f"[ETF-DataPublisherService] 注册订阅: channel={channel}, "
                f"market={market}, symbol={symbol}, category={category}"
            )
    
    async def unregister_subscription(self, channel: str):
        """注销订阅（当WebSocket连接断开时调用）"""
        async with self._lock:
            if channel in self.subscribed_symbols:
                del self.subscribed_symbols[channel]
                logger.debug(f"[ETF-DataPublisherService] 注销订阅: channel={channel}")
    
    async def _publish_loop(self):
        """主发布循环 - 实时性优化版本"""
        while self.running:
            try:
                # 获取当前订阅的标的
                async with self._lock:
                    active_subscriptions = self.subscribed_symbols.copy()
                
                if not active_subscriptions:
                    # 没有订阅者，等待一段时间
                    await asyncio.sleep(self.max_interval)
                    continue
                
                # 按类型分组订阅
                quote_subscriptions: List[Tuple[str, str]] = []
                bars_subscriptions: Dict[Tuple[str, str, str], Set[str]] = defaultdict(set)
                
                for channel, (market, symbol, category, _) in active_subscriptions.items():
                    if category:
                        # K线订阅
                        bars_subscriptions[(market, symbol, category)].add(channel)
                    else:
                        # 报价订阅
                        quote_subscriptions.append((market, symbol))
                
                # 实时性优化：并行发布报价和K线数据，减少总耗时
                try:
                    tasks = []
                    if quote_subscriptions:
                        tasks.append(self._publish_quotes(quote_subscriptions))
                    if bars_subscriptions:
                        tasks.append(self._publish_bars(bars_subscriptions))
                    
                    # 并行执行所有发布任务，设置总超时时间
                    if tasks:
                        await asyncio.wait_for(
                            asyncio.gather(*tasks, return_exceptions=True),
                            timeout=3.0  # 整个发布过程最多3秒（实时性优化）
                        )
                except asyncio.TimeoutError:
                    logger.warning(
                        f"[ETF-DataPublisherService] 发布循环超时: "
                        f"quotes={len(quote_subscriptions)}, bars={len(bars_subscriptions)}, timeout=3s"
                    )
                
                # 动态调整发布间隔（实时性优化：更激进的间隔计算）
                interval = self._calculate_interval(len(active_subscriptions))
                await asyncio.sleep(interval)
                
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error(
                    f"[ETF-DataPublisherService] 发布循环出错: {e}",
                    exc_info=True
                )
                await asyncio.sleep(self.base_interval)
    
    async def _publish_quotes(self, subscriptions: List[Tuple[str, str]]):
        """发布报价数据（实时性优化版本）"""
        if not subscriptions:
            return
        
        try:
            # 去重
            unique_pairs = list(set(subscriptions))
            
            # 实时性优化：使用asyncio.wait_for设置超时，避免阻塞
            # 批量获取报价（超时时间2秒，确保及时返回）
            try:
                quotes = await asyncio.wait_for(
                    self.provider.get_quotes_batch(unique_pairs),
                    timeout=2.0
                )
            except asyncio.TimeoutError:
                logger.warning(
                    f"[ETF-DataPublisherService] 获取报价超时: pairs={len(unique_pairs)}, timeout=2s"
                )
                return
            
            if not quotes:
                return
            
            # 准备发布数据（实时性优化：快速处理）
            publish_data = []
            for quote in quotes:
                market = quote.get("market", "")
                symbol = quote.get("symbol", "") or quote.get("code", "")
                if market and symbol:
                    publish_data.append({
                        "market": market,
                        "symbol": symbol,
                        "data": quote,
                    })
            
            # 批量发布（实时性优化：同步等待，但设置超时）
            if publish_data:
                try:
                    # 设置超时，确保不会无限等待
                    success_count = await asyncio.wait_for(
                        self.publisher.publish_quotes_batch(publish_data),
                        timeout=1.0
                    )
                    logger.debug(
                        f"[ETF-DataPublisherService] 发布报价: pairs={len(unique_pairs)}, "
                        f"quotes={len(quotes)}, success={success_count}"
                    )
                except asyncio.TimeoutError:
                    logger.warning(
                        f"[ETF-DataPublisherService] 发布报价超时: pairs={len(unique_pairs)}, "
                        f"quotes={len(quotes)}, timeout=1s"
                    )
        except Exception as e:
            logger.error(
                f"[ETF-DataPublisherService] 发布报价失败: {e}",
                exc_info=True
            )
    
    async def _publish_bars(
        self,
        subscriptions: Dict[Tuple[str, str, str], Set[str]],
    ):
        """发布K线数据（实时性优化版本）"""
        if not subscriptions:
            return
        
        try:
            # 实时性优化：并行获取所有K线数据，减少总耗时
            async def get_bars_for_symbol(market: str, symbol: str, category: str):
                """获取单个标的的K线数据"""
                try:
                    # 实时性优化：使用asyncio.wait_for设置超时
                    if self.etf_service:
                        bars = await asyncio.wait_for(
                            self.etf_service.get_etf_bars(
                                symbol=symbol,
                                market=market,
                                category=category,
                                limit=100,
                            ),
                            timeout=2.0
                        )
                    else:
                        return None, market, symbol, category
                    return bars, market, symbol, category
                except asyncio.TimeoutError:
                    logger.warning(
                        f"[ETF-DataPublisherService] 获取K线超时: {market}:{symbol}:{category}, timeout=2s"
                    )
                    return None, market, symbol, category
                except Exception as e:
                    logger.error(
                        f"[ETF-DataPublisherService] 获取K线失败: {market}:{symbol}:{category}, error={e}",
                        exc_info=True
                    )
                    return None, market, symbol, category
            
            # 并行获取所有K线数据
            tasks = [
                get_bars_for_symbol(market, symbol, category)
                for (market, symbol, category), _ in subscriptions.items()
            ]
            results = await asyncio.gather(*tasks, return_exceptions=True)
            
            # 处理获取到的K线数据
            for result in results:
                if isinstance(result, Exception):
                    logger.error(f"[ETF-DataPublisherService] 获取K线异常: {result}", exc_info=True)
                    continue
                
                bars, market, symbol, category = result
                if bars is None:
                    continue
                
                channels = subscriptions.get((market, symbol, category), set())
                if not channels:
                    continue
                
                # 转换为字典格式
                bars_data = []
                for bar in bars:
                    bars_data.append({
                        "symbol": getattr(bar, "symbol", symbol),
                        "market": market,
                        "category": category,
                        "time": getattr(bar, "time", datetime.now()).isoformat()
                        if isinstance(getattr(bar, "time", None), datetime)
                        else str(getattr(bar, "time", datetime.now())),
                        "open": float(getattr(bar, "open_price", 0.0)),
                        "high": float(getattr(bar, "high_price", 0.0)),
                        "low": float(getattr(bar, "low_price", 0.0)),
                        "close": float(getattr(bar, "close_price", 0.0)),
                        "volume": int(getattr(bar, "volume", 0)),
                        "amount": float(getattr(bar, "amount", 0.0)),
                    })
                
                # 发布到所有订阅的通道
                for channel in channels:
                    try:
                        await asyncio.wait_for(
                            self.publisher.publish_bars(
                                market=market,
                                symbol=symbol,
                                category=category,
                                bars=bars_data,
                            ),
                            timeout=0.5
                        )
                    except asyncio.TimeoutError:
                        logger.warning(
                            f"[ETF-DataPublisherService] 发布K线超时: {channel}, timeout=0.5s"
                        )
                    except Exception as e:
                        logger.error(
                            f"[ETF-DataPublisherService] 发布K线失败: {channel}, error={e}",
                            exc_info=True
                        )
        except Exception as e:
            logger.error(
                f"[ETF-DataPublisherService] 发布K线失败: {e}",
                exc_info=True
            )
    
    def _calculate_interval(self, subscription_count: int) -> float:
        """
        根据订阅数量动态计算发布间隔（实时性优化）
        
        实时性优化策略：
        - 订阅数越多，间隔越短（最小0.1秒）
        - 订阅数越少，间隔越长（最大2秒）
        """
        if subscription_count == 0:
            return self.max_interval
        
        # 实时性优化：更激进的间隔计算
        # 1个订阅：0.3秒
        # 10个订阅：0.15秒
        # 50个订阅：0.1秒（最小）
        if subscription_count >= 50:
            return self.min_interval
        elif subscription_count >= 10:
            return max(self.min_interval, self.base_interval * (1.0 - subscription_count / 100.0))
        else:
            return max(self.min_interval, self.base_interval * (1.0 - subscription_count / 50.0))
