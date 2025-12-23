from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timedelta
from typing import Optional, Dict, Any, List, Tuple

from fastapi import APIRouter, Depends, HTTPException, Query, status, Request
from fastapi.responses import JSONResponse, StreamingResponse

from app.domains.etf.viewmodels.etf_viewmodel import ETFViewModel
from app.domain.models import MarketLiteral, BarsResponse, Quote

logger = logging.getLogger(__name__)

# Try to import redis, make it optional
try:
    import redis.asyncio as aioredis
    REDIS_AVAILABLE = True
except ImportError:
    REDIS_AVAILABLE = False
    aioredis = None

# 修复路由前缀问题，移除重复的prefix定义
router = APIRouter(tags=["etf"])


def get_vm(request: Request) -> ETFViewModel:
    """获取ETFViewModel实例（使用预创建的单例）"""
    try:
        # 从app.state获取预创建的ViewModel
        if not hasattr(request.app.state, 'etf_viewmodel'):
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="ETF ViewModel not initialized"
            )
        return request.app.state.etf_viewmodel
    except HTTPException:
        raise
    except Exception as e:
        logger.error(f"Failed to get ETFViewModel: {e}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"Service initialization failed: {str(e)}"
    )


@router.get(
    "/quote",
    summary="获取ETF实时报价",
    description="根据 `symbol` 和 `market` 获取ETF最新实时报价。",
)
async def get_quote(
    symbol: str = Query(description="ETF代码，如 `510050`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    vm: ETFViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        # 添加超时保护，避免长时间等待
        # repository层已经有3秒超时，这里设置稍长一点作为总超时
        etf = await asyncio.wait_for(
            vm.get_quote(symbol=symbol, market=market),
            timeout=5.0  # 5秒超时（repository层3秒+缓冲）
        )
        if not etf:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"无法获取 {symbol} 的报价数据"
            )
        
        content = {
            "symbol": etf.symbol,
            "market": market,
            "name": etf.name,
            "last_price": etf.last_price,
            "open": etf.open_price,
            "high": etf.high_price,
            "low": etf.low_price,
            "pre_close": etf.pre_close_price,
            "volume": etf.volume,
            "amount": etf.amount,
            "timestamp": etf.timestamp.isoformat() if etf.timestamp else None,
            "nav": etf.nav,
            "discount_rate": etf.discount_rate
        }
        
        return JSONResponse(content=content)
    except asyncio.TimeoutError:
        logger.warning(f"获取ETF报价超时: symbol={symbol}, market={market}")
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=f"获取 {symbol} 的报价数据超时（3秒），可能是数据源连接较慢，请稍后重试"
        )
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"获取ETF报价失败: symbol={symbol}, market={market}, error={exc}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"获取ETF报价失败: {exc}"
        )


@router.get(
    "/list",
    summary="ETF列表",
    description="按市场返回ETF列表。",
)
async def list_etfs(
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    limit: Optional[int] = Query(None, description="限制数量"),
    vm: ETFViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        # 添加超时保护，避免长时间等待
        data = await asyncio.wait_for(
            vm.list_etfs(market=market, limit=limit),
            timeout=30.0  # 30秒超时
        )
        content = {
            "market": market, 
            "total": len(data), 
            "count": len(data), 
            "items": data,
            "message": "数据获取成功" if data else "无法从数据源获取ETF列表，请检查网络连接或稍后重试"
        }
        return JSONResponse(content=content)
    except asyncio.TimeoutError:
        logger.warning(f"获取ETF列表超时: market={market}, limit={limit}")
        content = {
            "market": market,
            "total": 0,
            "count": 0,
            "items": [],
            "message": "数据获取超时，请稍后重试"
        }
        return JSONResponse(content=content, status_code=status.HTTP_504_GATEWAY_TIMEOUT)
    except Exception as exc:
        logger.error(f"获取ETF列表失败: {exc}", exc_info=True)
        content = {
            "market": market,
            "total": 0,
            "count": 0,
            "items": [],
            "message": f"数据源暂时不可用: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/list-paged",
    summary="分页获取ETF列表",
    description="按市场分页返回ETF列表。",
)
async def list_etfs_paged(
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    page: int = Query(1, ge=1, description="页码，从1开始"),
    size: int = Query(20, ge=1, le=100, description="每页数量"),
    vm: ETFViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        # 添加超时保护，避免长时间等待
        result = await asyncio.wait_for(
            vm.list_etfs_paged(market=market, page=page, size=size),
            timeout=30.0  # 30秒超时
        )
        content = {
            "market": market,
            "data": result.get("data", []),
            "total": result.get("total", 0),
            "page": result.get("page", page),
            "size": result.get("size", size),
            "pages": result.get("pages", 0),
            "message": "数据获取成功"
        }
        return JSONResponse(content=content)
    except asyncio.TimeoutError:
        logger.warning(f"获取ETF列表超时: market={market}, page={page}, size={size}")
        content = {
            "market": market,
            "data": [],
            "total": 0,
            "page": page,
            "size": size,
            "pages": 0,
            "message": "数据获取超时，请稍后重试"
        }
        return JSONResponse(content=content, status_code=status.HTTP_504_GATEWAY_TIMEOUT)
    except Exception as exc:
        logger.error(f"获取ETF列表失败: {exc}", exc_info=True)
        content = {
            "market": market,
            "data": [],
            "total": 0,
            "page": page,
            "size": size,
            "pages": 0,
            "message": f"数据源暂时不可用: {exc}"
        }
        return JSONResponse(content=content, status_code=status.HTTP_503_SERVICE_UNAVAILABLE)


@router.get(
    "/quotes",
    summary="批量获取ETF实时报价",
    description="根据 `symbols` 参数批量获取ETF实时报价。",
)
async def get_quotes(
    symbols: str = Query(..., description="逗号分隔的ETF代码列表，如 `516020,159870`"),
    request: Request = None
) -> JSONResponse:
    """批量获取ETF实时报价"""
    from typing import List, Tuple
    
    # 使用预创建的MarketViewModel实例
    if not hasattr(request.app.state, 'market_viewmodel'):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Market ViewModel not initialized"
        )
    vm = request.app.state.market_viewmodel
    
    # 解析symbols参数
    pairs: List[Tuple[str, str]] = []
    for token in [x.strip() for x in symbols.split(",") if x.strip()]:
        upper = token.upper()
        mkt: str = ""
        sym: str = ""
        if len(upper) >= 8 and upper[:2] in ("SH", "SZ"):
            mkt = upper[:2]
            sym = upper[2:]
        elif len(upper) == 6 and upper.isdigit():
            # 根据代码前缀判断市场
            prefix = upper[:3]
            # 上海ETF：510/511/512/513/515/516/517/518/588开头
            if prefix in ("510", "511", "512", "513", "515", "516", "517", "518", "588"):
                mkt = "SH"
                sym = upper
            # 深圳ETF：159开头
            elif prefix == "159":
                mkt = "SZ"
                sym = upper
            else:
                # 无法识别，跳过
                continue
        if mkt and sym:
            pairs.append((mkt, sym))
    
    if not pairs:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Invalid symbols parameter or unable to identify market"
        )
    
    try:
        # 添加超时保护，避免长时间等待
        # 批量请求使用较短的超时，快速失败
        # MarketViewModel内部已经有2秒超时，这里设置稍长一点作为总超时
        quotes = await asyncio.wait_for(
            vm.get_quotes_batch(pairs),
            timeout=4.0  # 4秒超时（MarketViewModel内部2秒+缓冲）
        )
        
        # 转换为前端期望的格式：对象映射，key为symbol
        quotes_dict = {}
        for quote in quotes:
            symbol = quote.get("symbol", "")
            if symbol:
                quotes_dict[symbol] = {
                    "symbol": symbol,
                    "market": quote.get("market", ""),
                    "name": quote.get("name", ""),
                    "last_price": quote.get("last", 0),
                    "open": quote.get("open", 0),
                    "high": quote.get("high", 0),
                    "low": quote.get("low", 0),
                    "pre_close": quote.get("pre_close", 0),
                    "volume": quote.get("volume", 0),
                    "amount": quote.get("amount", 0),
                    "timestamp": quote.get("timestamp", "")
                }
        
        # 如果返回的数据为空，可能是超时且无缓存数据
        if not quotes_dict:
            logger.warning(f"批量报价返回空结果: symbols={symbols}")
            raise HTTPException(
                status_code=status.HTTP_504_GATEWAY_TIMEOUT,
                detail="获取ETF批量报价超时且无缓存数据，请稍后重试"
            )
        
        return JSONResponse(content=quotes_dict)
    except asyncio.TimeoutError:
        logger.warning(f"获取ETF批量报价超时: symbols={symbols}")
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail=f"获取ETF批量报价超时（4秒），可能是数据源连接较慢，请稍后重试。已返回缓存数据（如果有）"
        )
    except HTTPException:
        # 重新抛出HTTPException，不要转换为503
        raise
    except Exception as exc:
        logger.error(f"获取ETF批量报价失败: symbols={symbols}, error={exc}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"获取ETF批量报价失败: {exc}"
        )


@router.get(
    "/sse/quotes",
    summary="SSE批量实时报价接口（保留作为备选方案）",
    description="通过SSE（Server-Sent Events）实时推送指定ETF的批量报价信息。连接建立后，服务器会立即发送一次当前报价，之后每0.5秒推送一次最新报价。"
                "\n\n注意：此SSE接口应保留作为备选方案，即使已实现WebSocket接口。某些客户端可能不支持WebSocket，SSE可以作为降级方案。",
)
async def sse_quotes(
    symbols: str = Query(..., description="逗号分隔的ETF代码列表，如 `516020,159870`"),
    request: Request = None
):
    """
    SSE批量实时报价接口
    
    通过SSE连接实时推送指定ETF的批量报价信息。
    连接建立后，服务器会立即发送一次当前报价，之后持续推送最新报价。
    """
    # 使用预创建的MarketViewModel实例
    if not hasattr(request.app.state, 'market_viewmodel'):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Market ViewModel not initialized"
        )
    vm = request.app.state.market_viewmodel
    settings = getattr(request.app.state, "settings", None)
    redis_url = getattr(settings, "REDIS_URL", "redis://localhost:6379/0")
    
    # 解析symbols参数（ETF专用逻辑）
    pairs: List[Tuple[str, str]] = []
    for token in [x.strip() for x in symbols.split(",") if x.strip()]:
        upper = token.upper()
        mkt: str = ""
        sym: str = ""
        if len(upper) >= 8 and upper[:2] in ("SH", "SZ"):
            mkt = upper[:2]
            sym = upper[2:]
        elif len(upper) == 6 and upper.isdigit():
            # 根据代码前缀判断市场
            prefix = upper[:3]
            # 上海ETF：510/511/512/513/515/516/517/518/588开头
            if prefix in ("510", "511", "512", "513", "515", "516", "517", "518", "588"):
                mkt = "SH"
                sym = upper
            # 深圳ETF：159开头
            elif prefix == "159":
                mkt = "SZ"
                sym = upper
            else:
                # 无法识别，跳过
                continue
        if mkt and sym:
            pairs.append((mkt, sym))
    
    if not pairs:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY, 
            detail="Invalid symbols parameter or unable to identify market"
        )
    
    async def event_generator():
        redis = None
        pubsub = None
        try:
            # 立即发送一次当前报价（带超时保护）
            try:
                quotes = await asyncio.wait_for(
                    vm.get_quotes_batch(pairs),
                    timeout=4.0  # 4秒超时，与批量报价端点一致
                )
            except asyncio.TimeoutError:
                logger.warning(f"SSE获取批量报价超时: symbols={symbols}")
                quotes = []  # 超时时返回空列表，继续SSE连接
            except Exception as e:
                logger.error(f"SSE获取批量报价失败: {e}")
                quotes = []  # 出错时返回空列表，继续SSE连接
            
            # 转换为前端期望的格式：对象映射，key为symbol
            quotes_dict = {}
            for quote in quotes:
                symbol = quote.get("symbol", "")
                if symbol:
                    quotes_dict[symbol] = {
                        "symbol": symbol,
                        "market": quote.get("market", ""),
                        "name": quote.get("name", ""),
                        "last_price": quote.get("last", 0),
                        "open": quote.get("open", 0),
                        "high": quote.get("high", 0),
                        "low": quote.get("low", 0),
                        "pre_close": quote.get("pre_close", 0),
                        "volume": quote.get("volume", 0),
                        "amount": quote.get("amount", 0),
                        "timestamp": quote.get("timestamp", "")
                    }
            content = {"count": len(quotes_dict), "items": quotes_dict}
            data = json.dumps(content, ensure_ascii=False)
            yield f"data: {data}\n\n"
            
            # 准备 Redis 订阅（每个标的对应一个 channel，例如 quotes:SH516020）
            channels = [f"quotes:{mkt}{sym}" for mkt, sym in pairs]
            if REDIS_AVAILABLE:
                try:
                    redis = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
                    pubsub = redis.pubsub()
                    if channels:
                        await pubsub.subscribe(*channels)
                except Exception as e:
                    logger.error(f"Redis subscribe failed, fallback to HTTP polling: {e}")
                    redis = None
                    pubsub = None
            else:
                redis = None
                pubsub = None

            last_push = datetime.now()
            fallback_interval = timedelta(seconds=2)

            # 定时推送最新报价（优先使用 Redis Pub/Sub，若无消息则短周期 HTTP 轮询作为兜底）
            while True:
                # 检查客户端是否断开连接
                if await request.is_disconnected():
                    break
                
                message_pushed = False

                # Redis 通道消息
                if pubsub:
                    try:
                        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
                        if message and "data" in message:
                            raw = message["data"]
                            try:
                                payload = json.loads(raw) if isinstance(raw, str) else raw
                            except Exception:
                                payload = {"items": raw}

                            # 兼容批量和单条
                            if isinstance(payload, dict) and "items" in payload:
                                content = payload
                            else:
                                content = {"count": 1, "items": [payload]}

                            data = json.dumps(content, ensure_ascii=False)
                            yield f"data: {data}\n\n"
                            last_push = datetime.now()
                            message_pushed = True
                    except Exception as e:
                        logger.error(f"Redis pubsub error, fallback to HTTP: {e}")
                        pubsub = None  # 下轮走 HTTP 兜底

                # HTTP 兜底：若近期无推送，则主动抓取一次（带超时保护）
                if not message_pushed and datetime.now() - last_push > fallback_interval:
                    try:
                        quotes = await asyncio.wait_for(
                            vm.get_quotes_batch(pairs),
                            timeout=2.0  # 2秒超时，快速失败
                        )
                        if await request.is_disconnected():
                            break
                        # 转换为前端期望的格式
                        quotes_dict = {}
                        for quote in quotes:
                            symbol = quote.get("symbol", "")
                            if symbol:
                                quotes_dict[symbol] = {
                                    "symbol": symbol,
                                    "market": quote.get("market", ""),
                                    "name": quote.get("name", ""),
                                    "last_price": quote.get("last", 0),
                                    "open": quote.get("open", 0),
                                    "high": quote.get("high", 0),
                                    "low": quote.get("low", 0),
                                    "pre_close": quote.get("pre_close", 0),
                                    "volume": quote.get("volume", 0),
                                    "amount": quote.get("amount", 0),
                                    "timestamp": quote.get("timestamp", "")
                                }
                        content = {"count": len(quotes_dict), "items": quotes_dict}
                        data = json.dumps(content, ensure_ascii=False)
                        yield f"data: {data}\n\n"
                        last_push = datetime.now()
                    except asyncio.TimeoutError:
                        logger.debug(f"SSE HTTP fallback超时: symbols={symbols}")
                        # 超时时不推送数据，等待下次轮询
                        await asyncio.sleep(0.2)
                    except Exception as e:
                        logger.error(f"Error getting batch quotes (fallback): {e}")
                        await asyncio.sleep(0.2)

                # 微等待以避免 CPU 忙循环
                await asyncio.sleep(0.05)
        except Exception as e:
            logger.error(f"SSE error: {e}")
            error_data = json.dumps({"error": str(e)}, ensure_ascii=False)
            yield f"data: {error_data}\n\n"
        finally:
            try:
                if pubsub:
                    await pubsub.close()
                if redis:
                    await redis.close()
            except Exception:
                pass
    
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        }
    )


@router.get(
    "/bars",
    summary="获取ETFK线数据",
    description="根据 `symbol`、`market` 和 `category` 获取ETF的K线数据。",
)
async def get_bars(
    symbol: str = Query(description="ETF代码，如 `510050`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    category: str = Query("day", description="K线周期：`day`/`week`/`month`/`60m`/`30m`/`15m`/`5m`"),
    limit: int = Query(100, ge=1, le=500, description="返回的K线条数"),
    adjust: str = Query("none", description="复权类型：`none`/`pre`/`post`"),
    vm: ETFViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
        if not bars:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail=f"无法获取 {symbol} 的K线数据"
            )
        
        bars_list = []
        for bar in bars:
            bars_list.append({
                "symbol": bar.symbol,
                "market": bar.market,
                "category": bar.category,
                "time": bar.time.isoformat() if isinstance(bar.time, datetime) else str(bar.time),
                "open": bar.open_price,
                "high": bar.high_price,
                "low": bar.low_price,
                "close": bar.close_price,
                "volume": bar.volume,
                "amount": bar.amount,
            })
        
        content = {
            "symbol": symbol,
            "market": market,
            "category": category,
            "count": len(bars_list),
            "bars": bars_list,
        }
        
        return JSONResponse(content=content)
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"获取ETFK线数据失败: {exc}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"获取ETFK线数据失败: {exc}"
        )


@router.get(
    "/info",
    summary="获取ETF基本信息",
    description="根据 `symbol` 和 `market` 获取ETF的基本信息。",
)
async def get_info(
    symbol: str = Query(description="ETF代码，如 `510050`"),
    market: MarketLiteral = Query(description="市场：`SH` / `SZ`"),
    vm: ETFViewModel = Depends(get_vm)
) -> JSONResponse:
    try:
        # 尝试从service获取ETF信息
        etf_info = await vm.service.get_etf_info(symbol, market)
        if not etf_info:
            # 如果获取不到基本信息，尝试从报价数据中获取
            etf = await vm.get_quote(symbol=symbol, market=market)
            if not etf:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"无法获取 {symbol} 的信息"
                )
            content = {
                "symbol": etf.symbol,
                "market": market,
                "name": etf.name,
            }
        else:
            content = {
                "symbol": etf_info.symbol,
                "market": etf_info.market or market,
                "name": etf_info.name,
                "fund_manager": etf_info.fund_manager,
                "establishment_date": etf_info.establishment_date.isoformat() if etf_info.establishment_date else None,
                "tracking_index": etf_info.tracking_index,
                "management_fee": etf_info.management_fee,
                "custody_fee": etf_info.custody_fee,
                "tracking_fee": etf_info.tracking_fee,
            }
        
        return JSONResponse(content=content)
    except HTTPException:
        raise
    except Exception as exc:
        logger.error(f"获取ETF信息失败: {exc}", exc_info=True)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail=f"获取ETF信息失败: {exc}"
        )


@router.get(
    "/sse/quote",
    summary="SSE实时报价接口（保留作为备选方案）",
    description="通过SSE（Server-Sent Events）实时推送指定ETF的报价信息。连接建立后，服务器会立即发送一次当前报价，之后每1秒推送一次最新报价。"
                "\n\n注意：此SSE接口应保留作为备选方案，即使已实现WebSocket接口。某些客户端可能不支持WebSocket，SSE可以作为降级方案。",
)
async def sse_quote(
    symbol: str = Query(..., description="ETF代码，如 `510050`"),
    market: MarketLiteral = Query(..., description="市场：`SH` / `SZ`"),
    request: Request = None,
    vm: ETFViewModel = Depends(get_vm)
):
    """
    SSE实时报价接口
    
    通过SSE连接实时推送指定ETF的报价信息。
    连接建立后，服务器会立即发送一次当前报价，之后每1秒推送一次最新报价。
    """
    async def event_generator():
        try:
            # 立即发送一次当前报价（带超时保护）
            try:
                etf = await asyncio.wait_for(
                    vm.get_quote(symbol=symbol, market=market),
                    timeout=5.0  # 5秒超时，快速失败
                )
            except asyncio.TimeoutError:
                logger.warning(f"SSE获取ETF报价超时: symbol={symbol}, market={market}")
                etf = None
            if etf:
                content = {
                    "symbol": etf.symbol,
                    "market": market,
                    "name": etf.name,
                    "last_price": etf.last_price,
                    "open": etf.open_price,
                    "high": etf.high_price,
                    "low": etf.low_price,
                    "pre_close": etf.pre_close_price,
                    "volume": etf.volume,
                    "amount": etf.amount,
                    "timestamp": etf.timestamp.isoformat() if etf.timestamp else None,
                    "nav": etf.nav,
                    "discount_rate": etf.discount_rate,
                }
            else:
                content = {"error": "无法获取报价数据"}
            
            data = json.dumps(content, ensure_ascii=False)
            yield f"data: {data}\n\n"
            
            # 定时推送最新报价
            while True:
                # 检查客户端是否断开连接
                if await request.is_disconnected():
                    break
                
                await asyncio.sleep(1)  # 每1秒推送一次
                
                try:
                    # 带超时保护的报价获取
                    etf = await asyncio.wait_for(
                        vm.get_quote(symbol=symbol, market=market),
                        timeout=5.0  # 5秒超时，快速失败
                    )
                    if etf:
                        content = {
                            "symbol": etf.symbol,
                            "market": market,
                            "name": etf.name,
                            "last_price": etf.last_price,
                            "open": etf.open_price,
                            "high": etf.high_price,
                            "low": etf.low_price,
                            "pre_close": etf.pre_close_price,
                            "volume": etf.volume,
                            "amount": etf.amount,
                            "timestamp": etf.timestamp.isoformat() if etf.timestamp else None,
                            "nav": etf.nav,
                            "discount_rate": etf.discount_rate,
                        }
                    else:
                        content = {"error": "无法获取报价数据"}
                    
                    # 再次检查客户端是否断开连接
                    if await request.is_disconnected():
                        break
                    
                    data = json.dumps(content, ensure_ascii=False)
                    yield f"data: {data}\n\n"
                except Exception as e:
                    logger.error(f"获取报价失败: {e}")
                    # 如果获取报价失败，继续下一次循环
                    continue
        except Exception as e:
            logger.error(f"SSE error: {e}")
            error_data = json.dumps({"error": str(e)}, ensure_ascii=False)
            yield f"data: {error_data}\n\n"
    
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        }
    )


@router.get(
    "/sse/realtime-bars",
    summary="SSE实时K线接口（保留作为备选方案）",
    description="通过SSE（Server-Sent Events）实时推送指定ETF的K线数据。连接建立后，服务器会立即发送一次当前K线数据，之后每秒检查并推送更新的K线数据。"
                "\n\n注意：此SSE接口应保留作为备选方案，即使已实现WebSocket接口。某些客户端可能不支持WebSocket，SSE可以作为降级方案。",
)
async def sse_realtime_bars(
    symbol: str = Query(..., description="ETF代码，如 `510050`"),
    market: MarketLiteral = Query(..., description="市场：`SH` / `SZ`"),
    category: str = Query("day", description="K线周期：`day`/`week`/`month`/`60m`/`30m`/`15m`/`5m`"),
    limit: int = Query(100, ge=1, le=200, description="返回的K线条数，建议 1-200"),
    request: Request = None,
    vm: ETFViewModel = Depends(get_vm)
):
    """
    SSE实时K线接口
    
    通过SSE连接实时推送指定ETF的K线数据。
    连接建立后，服务器会立即发送一次当前K线数据，之后持续监控并推送更新的K线数据。
    """
    settings = getattr(request.app.state, "settings", None)
    redis_url = getattr(settings, "REDIS_URL", "redis://localhost:6379/0")
    
    async def event_generator():
        redis = None
        pubsub = None
        try:
            # 立即发送一次当前K线数据
            bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
            bars_list = []
            for bar in bars:
                bars_list.append({
                    "symbol": bar.symbol,
                    "market": bar.market,
                    "category": bar.category,
                    "time": bar.time.isoformat() if isinstance(bar.time, datetime) else str(bar.time),
                    "open": bar.open_price,
                    "high": bar.high_price,
                    "low": bar.low_price,
                    "close": bar.close_price,
                    "volume": bar.volume,
                    "amount": bar.amount,
                })
            
            content = {
                "symbol": symbol,
                "market": market,
                "category": category,
                "count": len(bars_list),
                "bars": bars_list,
            }
            data = json.dumps(content, ensure_ascii=False)
            yield f"data: {data}\n\n"
            
            # 准备 Redis 订阅
            channel = f"bars:ETF{market}{symbol}:{category}"
            if REDIS_AVAILABLE:
                try:
                    redis = aioredis.from_url(redis_url, encoding="utf-8", decode_responses=True)
                    pubsub = redis.pubsub()
                    await pubsub.subscribe(channel)
                except Exception as e:
                    logger.error(f"Redis subscribe failed, fallback to HTTP polling: {e}")
                    redis = None
                    pubsub = None
            else:
                redis = None
                pubsub = None
            
            last_push = datetime.now()
            fallback_interval = timedelta(seconds=2)
            
            # 主循环
            while True:
                # 检查客户端是否断开连接
                if await request.is_disconnected():
                    break
                
                message_pushed = False
                
                # Redis 通道消息
                if pubsub:
                    try:
                        message = await pubsub.get_message(ignore_subscribe_messages=True, timeout=0.5)
                        if message and "data" in message:
                            raw = message["data"]
                            try:
                                payload = json.loads(raw) if isinstance(raw, str) else raw
                            except Exception:
                                payload = raw
                            
                            if isinstance(payload, dict) and "bars" in payload:
                                content = payload
                            elif isinstance(payload, list):
                                content = {
                                    "symbol": symbol,
                                    "market": market,
                                    "category": category,
                                    "count": len(payload),
                                    "bars": payload,
                                }
                            else:
                                content = {
                                    "symbol": symbol,
                                    "market": market,
                                    "category": category,
                                    "count": 0,
                                    "bars": [],
                                }
                            
                            data = json.dumps(content, ensure_ascii=False)
                            yield f"data: {data}\n\n"
                            last_push = datetime.now()
                            message_pushed = True
                    except Exception as e:
                        logger.error(f"Redis pubsub error, fallback to HTTP: {e}")
                        pubsub = None
                
                # HTTP 兜底
                if not message_pushed and datetime.now() - last_push > fallback_interval:
                    try:
                        bars = await vm.get_bars(symbol=symbol, market=market, category=category, limit=limit)
                        if await request.is_disconnected():
                            break
                        
                        bars_list = []
                        for bar in bars:
                            bars_list.append({
                                "symbol": bar.symbol,
                                "market": bar.market,
                                "category": bar.category,
                                "time": bar.time.isoformat() if isinstance(bar.time, datetime) else str(bar.time),
                                "open": bar.open_price,
                                "high": bar.high_price,
                                "low": bar.low_price,
                                "close": bar.close_price,
                                "volume": bar.volume,
                                "amount": bar.amount,
                            })
                        
                        content = {
                            "symbol": symbol,
                            "market": market,
                            "category": category,
                            "count": len(bars_list),
                            "bars": bars_list,
                        }
                        data = json.dumps(content, ensure_ascii=False)
                        yield f"data: {data}\n\n"
                        last_push = datetime.now()
                    except Exception as e:
                        logger.error(f"Error getting bars (fallback): {e}")
                        await asyncio.sleep(0.2)
                
                await asyncio.sleep(0.1)
        except Exception as e:
            logger.error(f"SSE error: {e}")
            error_data = json.dumps({"error": str(e)}, ensure_ascii=False)
            yield f"data: {error_data}\n\n"
        finally:
            try:
                if pubsub:
                    await pubsub.close()
                if redis:
                    await redis.close()
            except Exception:
                pass
    
    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        }
    )