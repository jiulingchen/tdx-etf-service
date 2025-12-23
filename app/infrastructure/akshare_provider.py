"""
本模块是对上级仓库 `tdx-common-infra/app/infrastructure/akshare_provider.py` 的轻量代理。

目的：
- 让导入 `from app.infrastructure.akshare_provider import AkShareProvider` 通过静态检查；
- 运行时仍然使用共享仓库中的统一 AkShareProvider 实现。
"""
from __future__ import annotations

import importlib.util
from pathlib import Path
from types import ModuleType


def _load_shared_akshare_provider_module() -> ModuleType:
    """
    从上级目录的 `tdx-common-infra/app/infrastructure/akshare_provider.py` 动态加载模块。
    """
    shared_path = (
        Path(__file__).resolve()
        .parents[3]  # .../workspace
        / "tdx-common-infra"
        / "app"
        / "infrastructure"
        / "akshare_provider.py"
    )

    if not shared_path.exists():
        raise ImportError(
            f"找不到共享 AkShareProvider 模块文件: {shared_path}，"
            "请确认 `tdx-common-infra` 仓库与本服务同级且目录结构未被修改。"
        )

    spec = importlib.util.spec_from_file_location(
        "tdx_common_infra.app.infrastructure.akshare_provider", shared_path
    )
    if spec is None or spec.loader is None:
        raise ImportError(f"无法为共享 AkShareProvider 模块创建导入 spec: {shared_path}")

    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)  # type: ignore[call-arg]
    return module


_shared_akshare_provider = _load_shared_akshare_provider_module()

# 暴露与共享模块一致的 API
AkShareProvider = _shared_akshare_provider.AkShareProvider  # type: ignore[attr-defined]

__all__ = ["AkShareProvider"]

