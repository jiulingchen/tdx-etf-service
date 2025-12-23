"""
缓存模块代理，从 tdx-common-infra 导入 CacheBackend。
"""
from __future__ import annotations

# 从 base 模块导入（base.py 会从共享仓库加载）
from app.core.cache.base import CacheBackend  # noqa: F401

__all__ = ["CacheBackend"]

