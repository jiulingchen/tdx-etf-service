"""
ETF服务 - 独立启动模块
"""
import sys
import os
from pathlib import Path

# 添加 common-infra 到 Python 路径（必须在所有导入之前）
common_infra_path = Path(__file__).parent.parent / "tdx-common-infra"
common_infra_str = str(common_infra_path.absolute())

# 确保路径存在
if not common_infra_path.exists():
    raise ImportError(f"找不到共享基础设施模块: {common_infra_str}")

# 再将当前服务模块的路径添加到 sys.path（必须在 common-infra 之后插入，这样会在最前面，优先找到 app.domains）
current_service_path = str(Path(__file__).parent.absolute())

# 设置环境变量，确保子进程也能访问（服务模块在前）
combined_path = os.pathsep.join([current_service_path, common_infra_str])
existing_pythonpath = os.environ.get("PYTHONPATH", "")
if existing_pythonpath:
    # 如果已有 PYTHONPATH，确保我们的路径在最前面
    if current_service_path not in existing_pythonpath:
        os.environ["PYTHONPATH"] = combined_path + os.pathsep + existing_pythonpath
    elif common_infra_str not in existing_pythonpath:
        os.environ["PYTHONPATH"] = existing_pythonpath + os.pathsep + common_infra_str
else:
    os.environ["PYTHONPATH"] = combined_path

# 先添加 common-infra 到 Python 路径
if common_infra_str not in sys.path:
    sys.path.insert(0, common_infra_str)

# 再将当前服务模块的路径添加到 sys.path（必须在 common-infra 之后插入，这样会在最前面，优先找到 app.domains）
if current_service_path not in sys.path:
    sys.path.insert(0, current_service_path)

import asyncio
import logging
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import ORJSONResponse

logger = logging.getLogger(__name__)

# 从 common-infra 导入
from app.core.config import get_settings
from app.core.logging import configure_logging
from app.core.service_locator import ServiceLocator

# 导入中间件
from app.middleware import (
    RateLimitMiddleware,
    TimeoutMiddleware,
    RequestLoggingMiddleware,
    ConcurrencyControlMiddleware,
)
from app.middleware.sse_connection_manager import sse_connection_manager

# 导入性能监控
from app.core.performance_monitor import performance_monitor

# 导入ETF路由
from app.domains.etf.routes.etf_router import router as etf_router
# 导入WebSocket二进制协议路由
from app.domains.etf.routes.websocket_router import router as websocket_router
from app.domains.etf.repositories.impl.tdx_etf_repository import TdxETFRepository
from app.domains.etf.services.etf_service import ETFService
from app.domains.etf.viewmodels.etf_viewmodel import ETFViewModel


def create_app() -> FastAPI:
    """创建 FastAPI 应用"""
    settings = get_settings()
    configure_logging(settings.LOG_LEVEL)

    api_description = (
        "# TDX ETF服务 API\n\n"
        "提供ETF基金市场数据服务，包括实时行情、K线数据、净值查询等。\n\n"
    )

    # 创建缓存和提供者（优化连接池配置）
    cache = ServiceLocator.create_cache(
        cache_type=settings.CACHE_BACKEND.lower(),
        redis_url=settings.REDIS_URL,
        key_prefix=settings.REDIS_PREFIX,
        default_ttl_seconds=settings.DEFAULT_CACHE_TTL_SECONDS,
        # Redis 连接池优化配置（增加到100以提高并发性能）
        max_connections=getattr(settings, "REDIS_MAX_CONNECTIONS", 100),
        socket_connect_timeout=getattr(settings, "REDIS_SOCKET_CONNECT_TIMEOUT", 5.0),
        socket_timeout=getattr(settings, "REDIS_SOCKET_TIMEOUT", 5.0),
        retry_on_timeout=getattr(settings, "REDIS_RETRY_ON_TIMEOUT", True),
        health_check_interval=15,
    )

    provider = ServiceLocator.create_market_provider(
        provider_type="pytdx",
        max_workers=settings.PYTDX_MAX_WORKERS,
        timeout_seconds=int(settings.PYTDX_TIMEOUT_SECONDS),
    )
    akshare_provider = ServiceLocator.create_alt_provider(provider_type="akshare")

    app = FastAPI(
        default_response_class=ORJSONResponse,
        title="TDX ETF服务",
        description=api_description,
        version="0.1.0",
        docs_url="/docs",
        redoc_url="/redoc",
    )

    # 附加依赖到 app state
    app.state.settings = settings
    app.state.cache = cache
    app.state.provider = provider
    app.state.akshare_provider = akshare_provider

    # 创建Pub/Sub发布器
    from app.core.pubsub_publisher import PubSubPublisher
    pubsub_publisher = PubSubPublisher(
        redis_url=settings.REDIS_URL,
        max_connections=20,  # 发布服务专用连接池
        reconnect_interval=5.0,
    )
    
    # 预创建ETF仓储、服务和视图模型单例
    etf_repository = TdxETFRepository(provider, akshare_provider=akshare_provider)
    etf_service = ETFService(etf_repository)
    etf_viewmodel = ETFViewModel(cache=cache, service=etf_service)
    
    # 预创建MarketViewModel（用于批量报价）
    from app.viewmodels.market_vm import MarketViewModel
    market_viewmodel = MarketViewModel(
        cache=cache,
        provider=provider,
        akshare_provider=akshare_provider
    )
    
    # 创建数据发布服务（传入etf_service用于获取K线数据）
    # 实时性优化：减少发布间隔，确保数据及时推送
    from app.core.data_publisher_service import DataPublisherService
    data_publisher_service = DataPublisherService(
        publisher=pubsub_publisher,
        provider=provider,
        etf_service=etf_service,  # 用于获取K线数据
        base_interval_seconds=0.3,  # 基础发布间隔0.3秒（实时性优化）
        min_interval_seconds=0.1,   # 最小间隔0.1秒（高并发时保持高频发布）
        max_interval_seconds=2.0,  # 最大间隔2秒（无订阅者时）
    )

    app.state.etf_repository = etf_repository
    app.state.etf_service = etf_service
    app.state.etf_viewmodel = etf_viewmodel
    app.state.market_viewmodel = market_viewmodel
    app.state.pubsub_publisher = pubsub_publisher
    app.state.data_publisher_service = data_publisher_service
    
    # WebSocket管理器
    from app.core.websocket_manager import websocket_manager
    app.state.websocket_manager = websocket_manager

    # 添加高性能中间件（按顺序执行，从外到内）
    # 1. 请求日志中间件（最外层，最先执行）
    app.add_middleware(
        RequestLoggingMiddleware,
        log_slow_requests=True,
        slow_threshold=1.0,  # 超过1秒的请求记录为慢请求
    )
    
    # 2. 超时中间件
    app.add_middleware(
        TimeoutMiddleware,
        timeout_seconds=float(getattr(settings, "TIMEOUT", 60)),  # 使用配置的超时时间
    )
    
    # 3. 并发控制中间件
    max_concurrent = getattr(settings, "MAX_CONCURRENT_REQUESTS", 0)
    if max_concurrent > 0:
        app.add_middleware(
            ConcurrencyControlMiddleware,
            max_concurrent=max_concurrent,
        )
    
    # 4. 限流中间件
    app.add_middleware(
        RateLimitMiddleware,
        requests_per_minute=int(getattr(settings, "RATE_LIMIT_REQUESTS_PER_MINUTE", 100)),
        requests_per_second=int(getattr(settings, "RATE_LIMIT_REQUESTS_PER_SECOND", 10)),
    )
    
    # 5. CORS 中间件（最内层，最后执行）
    app.add_middleware(
        CORSMiddleware,
        allow_origins=[
            "http://127.0.0.1:5173",
            "http://localhost:5173",
            "http://127.0.0.1:3000",
            "http://localhost:3000",
        ],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    
    # 6. 压缩中间件（在CORS之后，确保压缩响应）
    from app.core.compression_middleware import CompressionMiddleware
    app.add_middleware(
        CompressionMiddleware,
        enable_gzip=True,
        enable_zstd=True,
        min_size=1024,  # 只压缩大于1KB的响应
    )

    # 注册路由
    # 注意：WebSocket 路由应该在 HTTP 路由之前注册，确保 WebSocket 握手请求被正确路由
    app.include_router(websocket_router, prefix="/api/etf", tags=["etf-websocket"])
    app.include_router(etf_router, prefix="/api/etf", tags=["etf"])
    
    # 启动预热 + 后台缓存刷新
    @app.on_event("startup")
    async def startup_warmup():
        """应用启动时预热，提高首次请求速度"""
        try:
            logger.info("[etf] 开始应用预热...")

            # 预热缓存连接（如果是 Redis）
            if hasattr(cache, "redis"):
                try:
                    await cache.get("__etf_warmup__")
                    logger.info("[etf] ✅ 缓存连接预热成功")
                except Exception as e:
                    logger.warning(f"[etf] 缓存预热失败: {e}")

            # 预热数据提供者连接
            connect_func = getattr(provider, "_connect", None)
            if callable(connect_func):
                try:
                    connect_func()
                    logger.info("[etf] ✅ 数据提供者连接预热成功")
                except Exception as e:
                    logger.warning(f"[etf] 数据提供者预热失败: {e}")

            logger.info("[etf] 应用预热完成")

            # 启动数据发布服务（Pub/Sub）
            try:
                await data_publisher_service.start()
                logger.info("[etf] ✅ 数据发布服务已启动（Redis Pub/Sub）")
            except Exception as e:
                logger.warning(f"[etf] 数据发布服务启动失败: {e}")

        except Exception as e:
            logger.error(f"[etf] 应用预热过程中出错: {e}", exc_info=True)
            # 不要让预热失败阻止应用启动
    
    @app.on_event("shutdown")
    async def shutdown_cleanup():
        """应用关闭时清理资源"""
        try:
            logger.info("[etf] 开始应用关闭清理...")
            
            # 停止数据发布服务
            try:
                await data_publisher_service.stop()
                logger.info("[etf] 数据发布服务已停止")
            except Exception as e:
                logger.warning(f"[etf] 停止数据发布服务时出错: {e}")
            
            logger.info("[etf] 应用关闭清理完成")
        except Exception as e:
            logger.error(f"[etf] 应用关闭清理过程中出错: {e}", exc_info=True)

    # 健康检查（增强版）
    @app.get("/health", tags=["system"])
    async def health_check():
        """增强的健康检查，检查各个组件的状态"""
        health_status = {
            "status": "healthy",
            "service": "etf-service",
            "version": "0.1.0",
            "checks": {}
        }
        
        # 检查缓存连接
        try:
            if hasattr(cache, "redis"):
                await cache.get("__health_check__")
                health_status["checks"]["cache"] = "ok"
            else:
                health_status["checks"]["cache"] = "ok (memory cache)"
        except Exception as e:
            health_status["checks"]["cache"] = f"error: {str(e)}"
            health_status["status"] = "degraded"
        
        # 检查数据提供者
        try:
            connect_func = getattr(provider, "_connect", None)
            if callable(connect_func):
                connect_func()
                health_status["checks"]["provider"] = "ok"
            else:
                health_status["checks"]["provider"] = "ok (no connect method)"
        except Exception as e:
            health_status["checks"]["provider"] = f"error: {str(e)}"
            health_status["status"] = "degraded"
        
        # 检查SSE连接状态
        try:
            sse_stats = sse_connection_manager.get_stats()
            health_status["checks"]["sse_connections"] = sse_stats
        except Exception as e:
            health_status["checks"]["sse_connections"] = f"error: {str(e)}"
        
        # 检查WebSocket连接状态
        try:
            ws_manager = getattr(app.state, "websocket_manager", None)
            if ws_manager:
                ws_stats = ws_manager.get_stats()
                health_status["checks"]["websocket"] = ws_stats
            else:
                health_status["checks"]["websocket"] = "not_initialized"
        except Exception as e:
            health_status["checks"]["websocket"] = f"error: {str(e)}"
        
        # 检查数据发布服务状态
        try:
            pubsub_publisher = getattr(app.state, "pubsub_publisher", None)
            data_publisher_service = getattr(app.state, "data_publisher_service", None)
            if pubsub_publisher and data_publisher_service:
                pub_stats = pubsub_publisher.get_stats()
                async with data_publisher_service._lock:
                    subscription_count = len(data_publisher_service.subscribed_symbols)
                health_status["checks"]["pubsub_publisher"] = {
                    "stats": pub_stats["stats"],
                    "subscriptions": subscription_count,
                    "running": data_publisher_service.running,
                }
            else:
                health_status["checks"]["pubsub_publisher"] = "not_initialized"
        except Exception as e:
            health_status["checks"]["pubsub_publisher"] = f"error: {str(e)}"
        
        # 性能指标
        try:
            perf_stats = performance_monitor.get_global_stats()
            health_status["performance"] = perf_stats
        except Exception as e:
            logger.warning(f"[HealthCheck] 获取性能指标失败: {e}")
        
        return health_status
    
    @app.get("/websocket/stats", tags=["system"])
    async def websocket_stats():
        """WebSocket连接统计"""
        from app.core.websocket_manager import websocket_manager
        return {
            "websocket": websocket_manager.get_stats(),
        }
    
    # 性能指标端点
    @app.get("/metrics", tags=["system"])
    async def get_metrics():
        """获取性能指标"""
        return performance_monitor.get_all_stats()
    
    # SSE连接统计端点
    @app.get("/sse/stats", tags=["system"])
    async def get_sse_stats():
        """获取SSE连接统计"""
        return sse_connection_manager.get_stats()
    
    # Pub/Sub发布统计端点
    @app.get("/pubsub/stats", tags=["system"])
    async def get_pubsub_stats():
        """获取Pub/Sub发布统计"""
        return {
            "publisher": pubsub_publisher.get_stats(),
            "service": {
                "running": data_publisher_service.running,
                "subscriptions": len(data_publisher_service.subscribed_symbols),
            },
        }

    @app.get("/", tags=["system"])
    async def root():
        return {
            "message": "TDX ETF服务 API",
            "version": "0.1.0",
            "docs": "/docs"
        }

    return app


# 创建应用实例
app = create_app()


if __name__ == "__main__":
    import uvicorn
    settings = get_settings()
    uvicorn.run(
        "main:app",
        host=settings.UVICORN_HOST,
        port=8003,  # ETF服务使用 8003 端口
        reload=settings.APP_ENV == "development",
    )

