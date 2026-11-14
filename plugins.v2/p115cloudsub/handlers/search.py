"""
搜索处理模块
负责所有搜索相关逻辑：Nullbr、PanSou、TG频道
"""
import os
from typing import Optional, List, Dict

from app.core.config import settings
from app.log import logger
from app.schemas import MediaInfo
from app.schemas.types import MediaType

from ..core.tg_forwarder import TgMessageBuffer
from ..utils import convert_nullbr_to_pansou_format


class SearchHandler:
    """搜索处理器"""

    def __init__(
        self,
        pansou_client,
        nullbr_client,
        pansou_enabled: bool = False,
        nullbr_enabled: bool = False,
        only_115: bool = True,
        pansou_channels: str = "",
        search_source_order: Optional[List[str]] = None,
        tg_bot_token: str = "",
        tg_channel_ids: str = "",
        tg_enabled: bool = False,
        tg_message_buffer: Optional[TgMessageBuffer] = None
    ):
        """
        初始化搜索处理器

        :param pansou_client: PanSou 客户端实例
        :param nullbr_client: Nullbr 客户端实例
        :param pansou_enabled: 是否启用 PanSou
        :param nullbr_enabled: 是否启用 Nullbr
        :param only_115: 是否只搜索115网盘资源
        :param pansou_channels: PanSou 搜索频道
        :param search_source_order: 自定义搜索源优先级列表，如 ["nullbr", "pansou"]；
                                    为空时使用默认优先级 Nullbr > PanSou > TG
        :param tg_bot_token: Telegram Bot Token
        :param tg_channel_ids: Telegram 频道/群 ID 列表，多个用逗号分隔（私密群用 -100 开头的 ID）
        :param tg_enabled: 是否启用 TG 频道搜索
        :param tg_message_buffer: TG 转发线程的共享消息缓冲（与转发线程共用同一实例）
        """
        self._pansou_client = pansou_client
        self._nullbr_client = nullbr_client
        self._pansou_enabled = pansou_enabled
        self._nullbr_enabled = nullbr_enabled
        self._only_115 = only_115
        self._pansou_channels = pansou_channels
        self._search_source_order = search_source_order or []
        self._tg_enabled = tg_enabled
        self._tg_bot_token = tg_bot_token
        # 解析多个 TG 群/频道 ID（逗号分隔）
        if tg_channel_ids:
            self._tg_channel_ids = [
                cid.strip() for cid in tg_channel_ids.split(",") if cid.strip()
            ]
        else:
            self._tg_channel_ids = []
        self._tg_message_buffer = tg_message_buffer
        self._tg_message_cache = None
        self._tg_last_update_id = 0  # 用于 getUpdates offset 追踪，避免重复读取

    def get_enabled_sources(self) -> List[str]:
        """
        获取已启用且可用的搜索源列表，按优先级排序

        优先级规则：
        1. 用户配置了自定义优先级（search_source_order）时按其顺序排列；
           未出现在自定义列表中的已启用源按默认顺序追加在末尾
        2. 未配置时使用默认优先级 Nullbr > PanSou > TG

        :return: 搜索源名称列表
        """
        # 按默认优先级收集已启用且可用的源
        available = []

        # Nullbr
        if self._nullbr_enabled and self._nullbr_client:
            available.append("nullbr")

        # PanSou
        if self._pansou_enabled and self._pansou_client:
            available.append("pansou")

        # TG频道
        if self._tg_enabled and self._tg_bot_token:
            available.append("tg")

        # 应用用户自定义优先级
        if self._search_source_order:
            sources = [s for s in self._search_source_order if s in available]
            sources += [s for s in available if s not in sources]
            return sources

        return available

    def search_resources(
        self,
        mediainfo: MediaInfo,
        media_type: MediaType,
        season: Optional[int] = None
    ) -> List[Dict]:
        """
        统一的资源搜索方法，支持电影和电视剧
        按优先级尝试所有启用的搜索源，第一个有结果的就返回
        搜索优先级: 默认 Nullbr > PanSou > TG，支持通过配置自定义排序

        注意：此方法主要供电影订阅使用。电视剧订阅使用 search_single_source 进行逐源搜索。

        :param mediainfo: 媒体信息
        :param media_type: 媒体类型（MOVIE 或 TV）
        :param season: 季号（电视剧必需）
        :return: 115网盘资源列表
        """
        sources = self.get_enabled_sources()

        for source in sources:
            results = self.search_single_source(source, mediainfo, media_type, season)
            if results:
                return results
            else:
                # 打印回退日志
                remaining = sources[sources.index(source) + 1:]
                if remaining:
                    logger.info(f"{source.capitalize()} 未找到资源，将回退到 {'/'.join([s.capitalize() for s in remaining])} 搜索")

        return []

    def search_single_source(
        self,
        source: str,
        mediainfo: MediaInfo,
        media_type: MediaType,
        season: Optional[int] = None
    ) -> List[Dict]:
        """
        使用指定的单一搜索源查询资源

        :param source: 搜索源名称 ("nullbr", "pansou", "tg")
        :param mediainfo: 媒体信息
        :param media_type: 媒体类型
        :param season: 季号（电视剧时使用）
        :return: 115网盘资源列表
        """
        if source == "nullbr":
            return self._search_nullbr(mediainfo, media_type, season)
        elif source == "pansou":
            if media_type == MediaType.MOVIE:
                return self._search_pansou_movie(mediainfo)
            else:
                return self._search_pansou_tv(mediainfo, season)
        elif source == "tg":
            return self._search_tg(mediainfo, media_type, season)
        else:
            logger.warning(f"未知的搜索源: {source}")
            return []

    def _pansou_search(self, keyword: str) -> List[Dict]:
        """
        PanSou 搜索的通用逻辑

        :param keyword: 搜索关键词
        :return: 115网盘资源列表
        """
        cloud_types = ["115"] if self._only_115 else None

        channels = None
        if self._pansou_channels and self._pansou_channels.strip():
            channels = [ch.strip() for ch in self._pansou_channels.split(',') if ch.strip()]

        search_results = self._pansou_client.search(
            keyword=keyword,
            cloud_types=cloud_types,
            channels=channels,
            limit=20
        )

        results = search_results.get("results", {}) if search_results and not search_results.get("error") else {}
        return results.get("115网盘", [])

    def _search_nullbr(
        self,
        mediainfo: MediaInfo,
        media_type: MediaType,
        season: Optional[int] = None
    ) -> List[Dict]:
        """
        仅使用 Nullbr 搜索资源

        :param mediainfo: 媒体信息
        :param media_type: 媒体类型（MOVIE 或 TV）
        :param season: 季号（电视剧时使用）
        :return: 115网盘资源列表
        """
        if not self._nullbr_client:
            logger.warning(f"Nullbr 客户端未初始化，跳过 Nullbr 查询")
            return []

        if not mediainfo.tmdb_id:
            logger.warning(f"{mediainfo.title} 缺少 TMDB ID，无法使用 Nullbr 查询")
            return []

        if media_type == MediaType.MOVIE:
            logger.info(f"使用 Nullbr 查询电影资源: {mediainfo.title} (TMDB ID: {mediainfo.tmdb_id})")
            nullbr_resources = self._nullbr_client.get_movie_resources(mediainfo.tmdb_id)
        else:  # MediaType.TV
            logger.info(f"使用 Nullbr 查询电视剧资源: {mediainfo.title} S{season} (TMDB ID: {mediainfo.tmdb_id})")
            nullbr_resources = self._nullbr_client.get_tv_resources(mediainfo.tmdb_id, season)

        if nullbr_resources:
            results = convert_nullbr_to_pansou_format(nullbr_resources)
            logger.info(f"Nullbr 找到 {len(results)} 个资源")
            return results

        logger.info(f"Nullbr 未找到资源")
        return []

    def _search_pansou_movie(
        self,
        mediainfo: MediaInfo,
    ) -> List[Dict]:
        """
        仅使用 PanSou 搜索电视剧资源（带降级关键词策略）

        :param mediainfo: 媒体信息
        :param season: 季号
        :return: 115网盘资源列表
        """
        if not self._pansou_client:
            logger.warning(f"PanSou 客户端未初始化，跳过 PanSou 查询")
            return []

        # 电视剧使用降级搜索策略
        search_keywords = [
            f"{mediainfo.title} {mediainfo.year}",
            mediainfo.title
        ]

        for keyword in search_keywords:
            logger.info(f"使用 PanSou 搜索电影资源: {mediainfo.title}，关键词: '{keyword}'")
            results = self._pansou_search(keyword)
            if results:
                logger.info(f"PanSou 关键词 '{keyword}' 搜索到 {len(results)} 个结果")
                return results
            else:
                logger.info(f"PanSou 关键词 '{keyword}' 无结果，尝试下一个降级关键词")

        logger.info(f"PanSou 未找到资源")
        return []

    def _search_pansou_tv(
        self,
        mediainfo: MediaInfo,
        season: int
    ) -> List[Dict]:
        """
        仅使用 PanSou 搜索电视剧资源（带降级关键词策略）

        :param mediainfo: 媒体信息
        :param season: 季号
        :return: 115网盘资源列表
        """
        if not self._pansou_client:
            logger.warning(f"PanSou 客户端未初始化，跳过 PanSou 查询")
            return []

        # 电视剧使用降级搜索策略
        search_keywords = [
            f"{mediainfo.title}{season}",  # 中文季号格式
            mediainfo.title
        ]

        for keyword in search_keywords:
            logger.info(f"使用 PanSou 搜索电视剧资源: {mediainfo.title} S{season}，关键词: '{keyword}'")
            results = self._pansou_search(keyword)
            if results:
                logger.info(f"PanSou 关键词 '{keyword}' 搜索到 {len(results)} 个结果")
                return results
            else:
                logger.info(f"PanSou 关键词 '{keyword}' 无结果，尝试下一个降级关键词")

        logger.info(f"PanSou 未找到资源")
        return []

    @staticmethod
    def _get_tg_cache_path():
        """TG消息持久化缓存文件路径"""
        return os.path.join(os.path.dirname(os.path.dirname(__file__)), 'tg_messages.json')

    def _load_tg_message_cache(self) -> List[Dict]:
        """从文件加载持久化TG消息缓存"""
        import json
        path = self._get_tg_cache_path()
        try:
            if os.path.exists(path):
                with open(path, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                if isinstance(data, list):
                    return data
        except Exception as e:
            logger.error(f"加载TG消息缓存失败: {e}")
        return []

    def _save_tg_message_cache(self, messages: List[Dict]):
        """保存TG消息到持久化缓存文件"""
        import json
        path = self._get_tg_cache_path()
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path, 'w', encoding='utf-8') as f:
                json.dump(messages, f, ensure_ascii=False, indent=2)
        except Exception as e:
            logger.error(f"保存TG消息缓存失败: {e}")

    def reset_tg_cache(self):
        """清除本轮内存缓存，下次sync从文件+API重新拉取"""
        self._tg_message_cache = None

    def _fetch_tg_channel_messages(self) -> List[Dict]:
        """
        拉取TG频道/群最新消息（持久化文件缓存模式）
        每轮sync都从TG API拉取新消息（不传offset，永不消耗队列）
        新旧消息合并去重后保存到文件，重启容器不丢失

        :return: 消息列表，格式: [{"text": "消息文本", "links": [...], "msg_id": 123, "chat_id": -100..., "chat_title": "群名"}]
        """
        if self._tg_message_cache is not None:
            return self._tg_message_cache

        import requests
        import re
        import json

        self._tg_message_cache = []

        # 1. 加载已有的持久化缓存
        cached_messages = self._load_tg_message_cache()
        cached_keys = set()
        for m in cached_messages:
            msg_id = m.get("msg_id") or m.get("message_id")
            chat_id = m.get("chat_id", "")
            if msg_id:
                cached_keys.add(f"{chat_id}:{msg_id}")

        new_messages = []

        # 2. 优先从转发线程的共享缓冲区读取（避免 getUpdates 409 冲突）
        if self._tg_message_buffer is not None:
            buffer_snapshot = self._tg_message_buffer.snapshot()
        else:
            buffer_snapshot = []

        if buffer_snapshot:
            # 从共享缓冲区读取消息，不再调 API
            configured_ids = set(self._tg_channel_ids) if self._tg_channel_ids else set()
            seen_links_in_new = set()
            for entry in buffer_snapshot:
                chat_id = entry.get("chat_id", "")
                msg_id = entry.get("message_id")
                chat_title = entry.get("chat_title", "")

                # Chat ID 过滤
                if configured_ids and chat_id not in configured_ids:
                    continue

                # 与缓存去重
                key = f"{chat_id}:{msg_id}"
                if key in cached_keys:
                    continue

                # 合并文本和 caption
                text = (entry.get("text") or "") + "\n" + (entry.get("caption") or "")
                text = text.strip()
                if not text:
                    continue

                # 提取 115 链接
                links = re.findall(
                    r'https?://(?:115|115cdn|anxia)\.com/s/\w+(?:\?password=[\w*]+)?',
                    text
                )

                # 补提取码
                pwd_match = re.search(r'提取码\s*[:：]\s*(\w+)', text)
                if pwd_match:
                    pwd_val = pwd_match.group(1)
                    for i, link in enumerate(links):
                        if '?password=' not in link and '&password=' not in link:
                            links[i] = link + '?password=' + pwd_val

                # entities text_link 提取
                for entity_key in ('caption_entities', 'entities'):
                    for entity in entry.get(entity_key, []):
                        if entity.get('type') == 'text_link':
                            entity_url = entity.get('url', '')
                            if entity_url and ('115.com/s/' in entity_url or '115cdn.com/s/' in entity_url or 'anxia.com/s/' in entity_url):
                                links.append(entity_url)

                # 去重 URL
                unique_links = []
                for link in links:
                    if link not in seen_links_in_new:
                        seen_links_in_new.add(link)
                        unique_links.append(link)

                if unique_links:
                    new_messages.append({
                        "text": text,
                        "links": unique_links,
                        "msg_id": msg_id,
                        "chat_id": chat_id,
                        "chat_title": chat_title
                    })

        # 3. 合并新旧消息，新消息放前面
        if new_messages:
            all_messages = new_messages + cached_messages
            # 统计并发日志
            chat_stats = {}
            for m in all_messages:
                ct = m["chat_title"]
                chat_stats[ct] = chat_stats.get(ct, 0) + 1
            stats_str = ", ".join(f"{ct}: {n}条" for ct, n in chat_stats.items())
            logger.info(f"TG拉取到 {len(new_messages)} 条新消息，缓存共 {len(all_messages)} 条（{stats_str}）")
            # 保存到文件（持久化！）
            self._save_tg_message_cache(all_messages)
        else:
            stats_str = ""
            if cached_messages:
                chat_stats = {}
                for m in cached_messages:
                    ct = m["chat_title"]
                    chat_stats[ct] = chat_stats.get(ct, 0) + 1
                stats_str = "（" + ", ".join(f"{ct}: {n}条" for ct, n in chat_stats.items()) + "）"
            logger.info(f"TG暂无新消息，使用缓存 {len(cached_messages)} 条{stats_str}")
            all_messages = cached_messages

        self._tg_message_cache = all_messages
        return all_messages

    def _search_tg(
        self,
        mediainfo: MediaInfo,
        media_type: MediaType,
        season: Optional[int] = None
    ) -> List[Dict]:
        """
        TG频道/群搜索——检查群消息是否有匹配当前订阅的115分享链接

        :param mediainfo: 媒体信息
        :param media_type: 媒体类型
        :param season: 季号
        :return: 匹配的 115 网盘资源列表
        """
        if not self._tg_enabled or not self._tg_bot_token:
            return []

        messages = self._fetch_tg_channel_messages()
        if not messages:
            return []

        # 用订阅信息生成搜索关键词（小写化）
        keywords = set()
        if mediainfo.title:
            keywords.add(mediainfo.title.lower())
        if mediainfo.original_title:
            keywords.add(mediainfo.original_title.lower())
        if mediainfo.names:
            for name in mediainfo.names:
                if name:
                    keywords.add(str(name).lower())
        if mediainfo.original_name:
            keywords.add(mediainfo.original_name.lower())
        if mediainfo.en_title:
            keywords.add(mediainfo.en_title.lower())

        if not keywords:
            return []

        logger.info(f"TG频道/群搜索 {mediainfo.title}，关键词: {keywords}")

        # 遍历消息匹配关键词
        matched_links = []
        for msg in messages:
            text_lower = msg["text"].lower()
            if any(kw in text_lower for kw in keywords if kw):
                matched_links.extend(msg["links"])

        if not matched_links:
            logger.info(f"TG频道/群未匹配到 {mediainfo.title}")
            return []

        # 去重
        matched_links = list(set(matched_links))
        logger.info(
            f"TG频道/群为 {mediainfo.title} 匹配到 {len(matched_links)} 个分享链接: "
            f"{[l[:30] + '...' for l in matched_links[:3]]}"
        )

        return [
            {"url": link, "title": mediainfo.title or "", "source": "tg"}
            for link in matched_links
        ]