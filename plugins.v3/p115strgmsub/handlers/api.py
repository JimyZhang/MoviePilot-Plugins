"""
API 处理模块
负责插件的外部 API 接口

所有接口统一返回 schemas.Response：MoviePilot V3 前端要求插件 API 响应恰好为
success / message / data 三键信封，手写 dict 缺少 data 会被判定为「服务器返回了无效响应」。
"""
from typing import Callable

from app import schemas
from app.core.config import settings
from app.log import logger


class ApiHandler:
    """API 处理器"""

    def __init__(
        self,
        pansou_client,
        p115_manager,
        only_115: bool = True,
        save_path: str = "",
        get_data_func: Callable = None,
        save_data_func: Callable = None
    ):
        """
        初始化 API 处理器

        :param pansou_client: PanSou 客户端实例
        :param p115_manager: 115 客户端管理器
        :param only_115: 是否只搜索115网盘资源
        :param save_path: 默认转存目录
        :param get_data_func: 获取数据的函数
        :param save_data_func: 保存数据的函数
        """
        self._pansou_client = pansou_client
        self._p115_manager = p115_manager
        self._only_115 = only_115
        self._save_path = save_path
        self._get_data = get_data_func
        self._save_data = save_data_func

    def search(self, keyword: str, apikey: str) -> schemas.Response:
        """
        API: 搜索网盘资源

        :param keyword: 搜索关键词
        :param apikey: API 密钥
        :return: 搜索结果
        """
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False, message="API密钥错误")

        if not self._pansou_client:
            return schemas.Response(success=False, message="PanSou 客户端未初始化")

        cloud_types = ["115"] if self._only_115 else None
        result = self._pansou_client.search(keyword=keyword, cloud_types=cloud_types, limit=10)
        if isinstance(result, dict) and result.get("error"):
            return schemas.Response(success=False, message=str(result.get("error")), data=result)
        return schemas.Response(success=True, message="", data=result)

    def transfer(self, share_url: str, save_path: str, apikey: str) -> schemas.Response:
        """
        API: 转存分享链接

        :param share_url: 分享链接
        :param save_path: 转存路径
        :param apikey: API 密钥
        :return: 转存结果
        """
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False, message="API密钥错误")

        if not self._p115_manager:
            return schemas.Response(success=False, message="115 客户端未初始化")

        success = self._p115_manager.transfer_share(share_url, save_path or self._save_path)
        return schemas.Response(success=bool(success),
                                message="" if success else "转存失败",
                                data={"success": bool(success)})

    def clear_history(self, apikey: str) -> schemas.Response:
        """
        API: 清空历史记录

        :param apikey: API 密钥
        :return: 操作结果
        """
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False, message="API密钥错误")

        if self._save_data:
            self._save_data('history', [])
        logger.info("115网盘订阅追更历史记录已清空")
        return schemas.Response(success=True, message="历史记录已清空", data=None)

    def list_directories(self, path: str = "/", apikey: str = "") -> schemas.Response:
        """
        API: 列出115网盘指定路径下的目录

        :param path: 目录路径
        :param apikey: API 密钥
        :return: 目录列表
        """
        if apikey != settings.API_TOKEN:
            return schemas.Response(success=False, message="API密钥错误")

        if not self._p115_manager:
            return schemas.Response(success=False, message="115客户端未初始化")

        try:
            directories = self._p115_manager.list_directories(path)

            # 构建面包屑导航
            breadcrumbs = []
            if path and path != "/":
                parts = [p for p in path.split("/") if p]
                current_path = ""
                breadcrumbs.append({"name": "根目录", "path": "/"})
                for part in parts:
                    current_path = f"{current_path}/{part}"
                    breadcrumbs.append({"name": part, "path": current_path})
            else:
                breadcrumbs.append({"name": "根目录", "path": "/"})

            return schemas.Response(success=True, message="", data={
                "path": path,
                "breadcrumbs": breadcrumbs,
                "directories": directories,
            })
        except Exception as e:
            logger.error(f"列出115目录失败: {e}")
            return schemas.Response(success=False, message=str(e))
