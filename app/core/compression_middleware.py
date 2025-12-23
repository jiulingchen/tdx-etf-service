"""
HTTP响应压缩中间件
支持 gzip 和 zstd 压缩算法，自动根据客户端支持情况选择最佳压缩方式
"""
import gzip
import logging
from typing import Callable
from fastapi import Request
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.responses import Response, StreamingResponse
from starlette.types import Message

logger = logging.getLogger(__name__)

# 尝试导入 zstd
HAS_ZSTD = False
zstd = None
try:
    import zstandard as zstd_module  # type: ignore
    zstd = zstd_module
    HAS_ZSTD = True
except ImportError:
    try:
        import zstd as zstd_module  # type: ignore
        zstd = zstd_module
        HAS_ZSTD = True
    except ImportError:
        HAS_ZSTD = False

# 最小压缩大小（小于此大小的响应不压缩）
MIN_COMPRESS_SIZE = 1024  # 1KB

# 支持的压缩类型
COMPRESSIBLE_TYPES = {
    "application/json",
    "application/javascript",
    "text/html",
    "text/css",
    "text/xml",
    "text/plain",
    "application/xml",
    "text/javascript",
}


class CompressionMiddleware(BaseHTTPMiddleware):
    """HTTP响应压缩中间件"""
    
    def __init__(
        self,
        app,
        enable_gzip: bool = True,
        enable_zstd: bool = True,
        min_size: int = MIN_COMPRESS_SIZE,
        compressible_types: set = None,
    ):
        super().__init__(app)
        self.enable_gzip = enable_gzip
        self.enable_zstd = enable_zstd and HAS_ZSTD
        self.min_size = min_size
        self.compressible_types = compressible_types or COMPRESSIBLE_TYPES
    
    def _should_compress(self, response: Response) -> bool:
        """判断是否应该压缩响应"""
        # 检查内容类型
        content_type = response.headers.get("content-type", "").split(";")[0].strip()
        if content_type not in self.compressible_types:
            return False
        
        # 检查内容长度
        content_length = response.headers.get("content-length")
        if content_length:
            try:
                size = int(content_length)
                if size < self.min_size:
                    return False
            except ValueError:
                pass
        
        # 检查是否已经压缩
        if response.headers.get("content-encoding"):
            return False
        
        return True
    
    def _get_preferred_encoding(self, request: Request) -> str:
        """根据客户端支持的编码选择最佳压缩算法"""
        accept_encoding = request.headers.get("accept-encoding", "").lower()
        
        # 优先使用 zstd（压缩率更高）
        if self.enable_zstd and "zstd" in accept_encoding:
            return "zstd"
        
        # 回退到 gzip（兼容性更好）
        if self.enable_gzip and ("gzip" in accept_encoding or "deflate" in accept_encoding):
            return "gzip"
        
        return None
    
    def _compress_data(self, data: bytes, encoding: str) -> bytes:
        """压缩数据"""
        if encoding == "zstd" and HAS_ZSTD:
            try:
                if hasattr(zstd, 'compress'):
                    compressed = zstd.compress(data, level=3)
                elif hasattr(zstd, 'ZstdCompressor'):
                    compressor = zstd.ZstdCompressor(level=3)
                    compressed = compressor.compress(data)
                else:
                    return data
                
                if len(compressed) < len(data):
                    return compressed
            except Exception as e:
                logger.warning(f"Zstd压缩失败: {e}")
        
        elif encoding == "gzip":
            try:
                compressed = gzip.compress(data, compresslevel=6)
                if len(compressed) < len(data):
                    return compressed
            except Exception as e:
                logger.warning(f"Gzip压缩失败: {e}")
        
        return data
    
    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        """处理请求并压缩响应"""
        response = await call_next(request)
        
        # 只压缩成功的响应
        if response.status_code < 200 or response.status_code >= 300:
            return response
        
        # 检查是否应该压缩
        if not self._should_compress(response):
            return response
        
        # 获取客户端支持的编码
        encoding = self._get_preferred_encoding(request)
        if not encoding:
            return response
        
        # 处理 StreamingResponse
        if isinstance(response, StreamingResponse):
            # StreamingResponse 需要特殊处理，这里暂时跳过
            return response
        
        # 读取响应体
        body = b""
        async for chunk in response.body_iterator:
            body += chunk
        
        # 检查实际大小
        if len(body) < self.min_size:
            return Response(
                content=body,
                status_code=response.status_code,
                headers=dict(response.headers),
                media_type=response.media_type,
            )
        
        # 压缩数据
        compressed_body = self._compress_data(body, encoding)
        
        # 如果压缩后没有变小，不压缩
        if len(compressed_body) >= len(body):
            return Response(
                content=body,
                status_code=response.status_code,
                headers=dict(response.headers),
                media_type=response.media_type,
            )
        
        # 设置压缩头
        headers = dict(response.headers)
        headers["content-encoding"] = encoding
        headers["content-length"] = str(len(compressed_body))
        headers["vary"] = "Accept-Encoding"
        
        # 移除原始内容长度（如果存在）
        headers.pop("content-length", None)
        
        return Response(
            content=compressed_body,
            status_code=response.status_code,
            headers=headers,
            media_type=response.media_type,
        )

