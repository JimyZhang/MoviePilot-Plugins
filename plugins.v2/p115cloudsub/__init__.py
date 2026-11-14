"""
115网盘云订阅插件（原 p115strgmsub 改名版）
结合MoviePilot订阅功能，自动搜索115网盘资源并转存缺失剧集

v1.8.0：移除已废弃的第三方积分搜索源，模块化拆分（core/handlers），TG 代理可配置，插件改名 + 配置自动迁移
"""
import datetime
import time
import threading
from threading import Lock
from typing import Optional, Any, List, Dict, Tuple

import pytz
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from app.core.config import settings, global_vars
from app.core.event import Event, eventmanager
from app.schemas.event import ResourceDownloadEventData
from app.db import SessionFactory
from app.db.subscribe_oper import SubscribeOper
from app.log import logger
from app.plugins import _PluginBase
from app.chain.subscribe import SubscribeChain
from app.schemas.types import ChainEventType, EventType, MediaType, NotificationType

from .clients import PanSouClient, P115ClientManager, NullbrClient
from .core import (
    SiteBlockManager,
    TgMessageBuffer,
    apply_naming_rules,
    batch_re_score,
    force_re_score,
    get_available_rule_groups,
    parse_category_rules,
    register_filter_rules,
    start_tg_forwarder,
)
from .handlers import SearchHandler, SyncHandler, SubscribeHandler, ApiHandler
from .handlers.common import get_mp_rule_score, read_ep_priority, save_ep_priority
from .ui import UIConfig

lock = Lock()

# 旧插件类名（p115strgmsub 时代），仅用于配置/数据迁移读取
LEGACY_PLUGIN_ID = "P115StrgmSub"


class P115CloudSub(_PluginBase):
    """115网盘订阅追更插件"""

    # 插件名称
    plugin_name = "115网盘订阅追更魔改版"
    # 插件描述
    plugin_desc = "结合MoviePilot订阅功能，自动搜索115网盘资源并转存缺失的电影和剧集。"
    # 插件图标
    plugin_icon = "https://raw.githubusercontent.com/jxxghp/MoviePilot-Plugins/main/icons/cloud.png"
    # 插件版本
    plugin_version = "1.8.0"
    # 插件作者
    plugin_author = "jinyuhao-886"
    # 作者主页
    author_url = "https://github.com/jinyuhao-886"
    # 插件配置项ID前缀
    plugin_config_prefix = "p115cloudsub_"
    plugin_order = 20
    auth_level = 1

    # 私有变量
    _scheduler: Optional[BackgroundScheduler] = None
    _toggle_scheduler: Optional[BackgroundScheduler] = None  # 用于延迟切换/窗口切换

    # 重复通知缓存：{种子标题: 时间戳}，6小时内同种子不重复通知
    _notified_titles: Dict[str, float] = {}

    # 配置属性
    _enabled: bool = False
    _onlyonce: bool = False
    _cron: str = "0 18-23 * * *"
    _notify: bool = False

    _cookies: str = ""
    _pansou_enabled: bool = True
    _pansou_url: str = "https://so.252035.xyz"
    _pansou_username: str = ""
    _pansou_password: str = ""
    _pansou_auth_enabled: bool = False
    _pansou_channels: str = "QukanMovie"

    _save_path: str = "/我的接收/MoviePilot/TV"
    _movie_save_path: str = "/我的接收/MoviePilot/Movie"
    _only_115: bool = True
    # 订阅过滤模式："exclude" 排除模式（处理除勾选外的全部订阅）/ "include" 指定模式（仅处理勾选的订阅）
    _subscribe_filter_mode: str = "exclude"
    _exclude_subscribes: List[int] = []
    _include_subscribes: List[int] = []
    # 搜索源优先级（按列表顺序），为空时默认 Nullbr > PanSou > TG
    _search_source_order: List[str] = []

    _nullbr_enabled: bool = False
    _nullbr_appid: str = ""
    _nullbr_api_key: str = ""

    # TG 频道搜索配置
    _tg_enabled: bool = False
    _tg_bot_token: str = ""
    _tg_channel_ids: str = ""
    # TG 专用代理（空则回退 MoviePilot 全局 PROXY）
    _tg_proxy: str = ""

    # TG 自动转发配置
    _tg_forward_enabled: bool = False
    _tg_forward_target: str = ""
    _tg_forwarder_thread: Optional[threading.Thread] = None
    _tg_forwarder_stop = threading.Event()
    # 共享消息缓冲：转发线程写入 / 搜索线程读取（避免 getUpdates 冲突）
    _tg_message_buffer: TgMessageBuffer = TgMessageBuffer()

    # 是否屏蔽系统订阅（True=已屏蔽系统订阅，False=已恢复系统订阅）
    _block_system_subscribe: bool = False

    _max_transfer_per_sync: int = 50
    _batch_size: int = 20
    _skip_other_season_dirs: bool = True

    # 洗版配置
    _auto_best_version: bool = False
    _upgrade_subscribe_ids: list = []
    _last_scored_ids_hash: str = ""  # 上次评分过的ids hash值，用于保存配置时防重复触发
    _min_upgrade_tiers: int = 2
    _upgrade_threshold: int = 3
    _enable_cloud_upgrade: bool = False
    _enable_pt_upgrade: bool = False
    _self_heal_interval: int = 10
    _last_pt_upgrade_time: float = 0.0  # 上次PT洗版扫描时间戳（TransferComplete事件防抖）
    _upgrade_debounce_seconds: int = 600  # PT洗版防抖间隔（秒），默认10分钟
    _last_cloud_cleanup: float = 0.0  # 上次云盘洗版全量扫描时间戳（86400秒一次）
    _cloud_tv_local_dir: str = ""  # 本地电视剧strm根目录（网盘洗版用）
    _cloud_tv_remote_dir: str = ""  # 115网盘电视剧目录（网盘洗版用）
    _cloud_movie_local_dir: str = ""  # 本地电影strm根目录（网盘洗版用）
    _cloud_movie_remote_dir: str = ""  # 115网盘电影目录（网盘洗版用）
    # MP自定义规则正则（同时用于网盘洗版评分）
    _frame_rate_pattern: str = r"60fps|120fps|60帧|120帧|高帧率"
    _bit_rate_pattern: str = r"10bit|12bit|10-bit|12-bit"
    _vivid_pattern: str = r"HDR[._ ]?[Vv]ivid|菁彩影像|HDRVivid"
    _hq_pattern: str = r"\bHQ\b|高码|高码率|HQB|High.?Bitrate"
    # 自动注册MP过滤规则到系统
    _subscribe_auto_fill: bool = False
    # 新增订阅时自动填充的规则组（内置SubscribeGroup功能）
    # 多行文本格式：category | filter_group | include | exclude
    _subscribe_category_rules: str = ""
    _auto_register_rules: bool = False
    # 优先级规则组预设（none=保留用户现有, no_dovi=非杜比画质优先, dovi=含杜比, custom=自定义）
    _tv_rule_group_preset: str = "none"
    _tv_rule_group_custom: str = ""
    _movie_rule_group_preset: str = "none"
    _movie_rule_group_custom: str = ""
    # 命名规则模板（预设值=当前MP配置，可用系统变量：title/year/tmdbid/videoFormat/edition/audioCodec/videoCodec/releaseGroup/fileExt等）
    _tv_rename_format: str = "{{title}}{% if year %} ({{year}}){% endif %} {tmdbid={{tmdbid}}}/Season {{'%02d'|format(season|int)}}/{{title}}{% if year %} ({{year}}){% endif %} - {{season_episode}} - {% if episode_title %}{{episode_title}}{% else %}第 {{episode}} 集{% endif %} - {{videoFormat}}{% if edition %}.{{edition}}{% endif %}{% if hdr %}.{{hdr}}{% endif %}{% if videoCodec %}.{{videoCodec}}{% endif %}{% if audioCodec %}.{{audioCodec}}{% endif %}{% if releaseGroup %} - {{releaseGroup}}{% endif %}{{fileExt}}"
    _movie_rename_format: str = "{{title}}{% if year %} ({{year}}){% endif %} {tmdbid={{tmdbid}}}/{{title}}{% if year %} ({{year}}){% endif %}{% if videoFormat %} - {{videoFormat}}{% if edition %}.{{edition}}{% endif %}{% if audioCodec %}.{{audioCodec}}{% endif %}{% if videoCodec %}.{{videoCodec}}{% endif %}{% endif %}{% if releaseGroup %} - {{releaseGroup}}{% endif %}{{fileExt}}"
    _auto_apply_naming: bool = False
    # 屏蔽态时间段（block_system_subscribe=OFF 时生效，屏蔽态内保持[-1]不变）
    _block_start_time: str = "18:00"
    _block_end_time: str = "23:59"
    # 开放态时间段（block_system_subscribe=OFF 时生效，开放态内自动恢复用户站点）
    _unblock_start_time: str = "00:00"
    _unblock_end_time: str = "17:30"
    # 全局配置是否已应用（安装成功首次执行时才修改MP系统配置）
    _global_config_applied: bool = False

    # 运行时对象
    _pansou_client: Optional[PanSouClient] = None
    _p115_manager: Optional[P115ClientManager] = None
    _nullbr_client: Optional[NullbrClient] = None
    _site_blocker: Optional[SiteBlockManager] = None

    # 处理器
    _search_handler: Optional[SearchHandler] = None
    _subscribe_handler: Optional[SubscribeHandler] = None
    _sync_handler: Optional[SyncHandler] = None
    _api_handler: Optional[ApiHandler] = None

    @staticmethod
    def _apply_http_patches():
        """自动部署 115 API 重试补丁（WAF 405 + ConnectionReset 指数退避）"""
        try:
            from .patches import p115client_patch
            p115client_patch.apply()
            from .patches import httpcore_405_patch
            httpcore_405_patch.apply()
            from .patches import httpx_405_patch
            httpx_405_patch.apply()
            logger.info("✅ 115 API 重试补丁全部加载成功")
        except Exception as e:
            logger.warning(f"⚠️ 115 API 重试补丁加载失败: {e}")

    # ------------------ cron 合法性校验（轻量版,不卡 8 小时间隔） ------------------

    @staticmethod
    def _cron_is_valid(cron_expr: str) -> bool:
        """仅校验 cron 表达式是否合法,不再强制最小间隔"""
        cron_expr = (cron_expr or "").strip()
        if not cron_expr:
            return False
        try:
            tz = pytz.timezone(settings.TZ)
            CronTrigger.from_crontab(cron_expr, timezone=tz)
            return True
        except Exception:
            return False

    # ------------------ 订阅过滤 ------------------

    def _is_subscribe_excluded(self, subscribe_id: int) -> bool:
        """
        按订阅过滤模式判断订阅是否不归本插件处理

        - exclude 排除模式：勾选的订阅被排除，其余全部处理
        - include 指定模式：仅处理勾选的订阅，其余全部排除
        """
        if self._subscribe_filter_mode == "include":
            return subscribe_id not in set(self._include_subscribes or [])
        return subscribe_id in set(self._exclude_subscribes or [])

    # ------------------ 洗版开关管理 ------------------

    def _apply_best_version_selected(self):
        """
        根据 _upgrade_subscribe_ids 列表，给指定的订阅开启原生洗版（best_version=1），
        取消勾选的订阅则关闭洗版（best_version=0）。
        与 _auto_best_version 独立工作：后者开启时自动管理所有电视剧订阅，不受此方法影响。
        """
        if self._auto_best_version:
            logger.debug("[原生洗版] auto_best_version 已开启，跳过独立洗版订阅管理")
            return

        ids = set(self._upgrade_subscribe_ids or [])
        if not ids:
            logger.info("[原生洗版] 无指定洗版订阅，跳过")
            return

        with SessionFactory() as db:
            oper = SubscribeOper(db=db)
            turned_on = 0
            turned_off = 0

            # 开启：勾选但 best_version 未开启的
            for sid in ids:
                sub = oper.get(sid)
                if not sub:
                    continue
                if sub.type != MediaType.TV.value:
                    continue
                if not bool(getattr(sub, "best_version", False)):
                    oper.update(sid, {"best_version": 1})
                    turned_on += 1

            # 关闭：所有电视剧订阅中 best_version=1 但不在勾选列表里的
            all_subs = oper.list() or []
            for s in all_subs:
                if s.type != MediaType.TV.value:
                    continue
                if s.id in ids:
                    continue
                if bool(getattr(s, "best_version", False)):
                    oper.update(s.id, {"best_version": 0})
                    turned_off += 1

            if turned_on:
                logger.info(f"[原生洗版] 已为 {turned_on} 个指定订阅开启洗版")
            if turned_off:
                logger.info(f"[原生洗版] 已为 {turned_off} 个取消勾选的订阅关闭洗版")

    def _apply_best_version_all(self):
        """根据 _auto_best_version 开关，批量开启/关闭所有电视剧订阅的 best_version"""
        value = 1 if self._auto_best_version else 0
        action = "开启" if value else "关闭"
        updated = 0
        with SessionFactory() as db:
            subscribe_oper = SubscribeOper(db=db)
            subs = subscribe_oper.list() or []
            for s in subs:
                if s.type == MediaType.TV.value:
                    current = bool(getattr(s, "best_version", False))
                    if current != bool(value):
                        subscribe_oper.update(s.id, {"best_version": value})
                        updated += 1
        if updated:
            logger.info(f"[原生洗版] 已{action} {updated} 个电视剧订阅的原始洗版(best_version={value})")
        else:
            logger.info(f"[原生洗版] 所有电视剧订阅 best_version 已是 {value}，无需变更")

    # ------------------ 事件兜底 ------------------

    def _get_subscribe_id_from_event(self, event: Event) -> Optional[int]:
        if not event or not event.event_data:
            return None
        data = event.event_data or {}
        subscribe_id = data.get("subscribe_id") or data.get("id")
        if not subscribe_id and isinstance(data.get("subscribe"), dict):
            subscribe_id = data["subscribe"].get("id")
        try:
            return int(subscribe_id) if subscribe_id is not None else None
        except Exception:
            return None

    @eventmanager.register(EventType.SubscribeAdded)
    def on_subscribe_added(self, event: Event):
        """
        新订阅兜底：
        - 已屏蔽系统订阅时：新订阅必拉回仅115
        - 已恢复系统订阅时：新订阅同步窗口站点（保持一致）
        - 自动填充规则（内置 SubscribeGroup 功能）
        """
        sid = self._get_subscribe_id_from_event(event)
        if not sid:
            return
        if self._is_subscribe_excluded(sid):
            logger.info(f"新增订阅不在本插件处理范围（订阅过滤模式：{self._subscribe_filter_mode}），跳过站点同步（subscribe_id={sid}）")
            return

        # 从事件数据中提取 mediainfo（含 MP 计算好的二级分类）
        event_data = event.event_data or {}
        mediainfo_dict = event_data.get("mediainfo") or {}
        event_category = mediainfo_dict.get("category") or ""

        try:
            self._init_subscribe_handler()

            if not self._site_blocker.is_time_in_unblock():
                # 非取消屏蔽时段：新订阅强制设为仅115
                self._subscribe_handler.set_sites_for_subscribe_only_115(sid)
                logger.info(f"非取消屏蔽时段：新增订阅已拉回仅115（subscribe_id={sid}）")
            else:
                # 取消屏蔽时段：不干预用户选择
                logger.info(f"取消屏蔽时段：新增订阅保持用户原始站点（subscribe_id={sid}）")

            # --- 自动填充规则（内置 SubscribeGroup 功能） ---
            if self._subscribe_auto_fill:
                self._auto_fill_subscribe_rules(sid, event_category, mediainfo_dict)

        except Exception as e:
            logger.error(f"SubscribeAdded 兜底失败：{e}")

    def _auto_fill_subscribe_rules(self, sid: int, event_category: str, mediainfo_dict: Dict[str, Any]) -> None:
        """新订阅自动填充过滤规则组/include/exclude（按二级分类匹配）"""
        try:
            with SessionFactory() as db:
                subscribe = SubscribeOper(db=db).get(sid)
                if not subscribe:
                    return
                update_dict: Dict[str, Any] = {}
                is_tv = subscribe.type == MediaType.TV.value

                # 事件 mediainfo 未带分类时，尝试用 TMDB 重新识别
                category = event_category
                if not category:
                    try:
                        mtype = MediaType.TV if is_tv else MediaType.MOVIE
                        tmdb_id = mediainfo_dict.get("tmdb_id") or subscribe.tmdbid
                        if tmdb_id:
                            media_info = self.chain.recognize_media(mtype=mtype, tmdbid=tmdb_id)
                            if media_info and media_info.category:
                                category = media_info.category
                                logger.info(f"新增订阅 {subscribe.name}：通过 TMDB 识别到二级分类「{category}」")
                    except Exception as e:
                        logger.warning(f"TMDB 识别二级分类失败: {e}")

                # 匹配分类规则：精确分类 > 未分类_TV/未分类_Movie > 未分类
                cat_rules = parse_category_rules(self._subscribe_category_rules)
                matched = None
                matched_source = ""
                if category and category in cat_rules:
                    matched = cat_rules[category]
                    matched_source = category
                if not matched:
                    type_fallback = '未分类_TV' if is_tv else '未分类_Movie'
                    if type_fallback in cat_rules:
                        matched = cat_rules[type_fallback]
                        matched_source = type_fallback
                    elif '未分类' in cat_rules:
                        matched = cat_rules['未分类']
                        matched_source = '未分类'

                if not matched:
                    logger.info(f"新增订阅 {subscribe.name}：无匹配分类规则，可添加「未分类_TV」「未分类_Movie」行到文本域做兜底")
                    return

                logger.info(f"新增订阅 {subscribe.name}：二级分类「{matched_source}」→ 规则组「{matched['filter_group']}」"
                            f"{' + include=' + matched['include'] if matched.get('include') else ''}"
                            f"{' + exclude=' + matched['exclude'] if matched.get('exclude') else ''}")

                if matched.get('filter_group'):
                    update_dict["filter_groups"] = [matched['filter_group']]
                if matched.get('include'):
                    update_dict["include"] = matched['include']
                if matched.get('exclude'):
                    update_dict["exclude"] = matched['exclude']

                if update_dict:
                    SubscribeOper(db=db).update(sid, update_dict)
                    logger.info(f"新订阅规则自动填充完成：{subscribe.name} → {update_dict}")
        except Exception as e:
            logger.error(f"新订阅规则自动填充失败: {e}")

    @eventmanager.register(EventType.SubscribeModified)
    def on_subscribe_modified(self, event: Event):
        """
        禁用：不再对 subscribe.modified 做拉回写入
        目的：用户手动修改订阅站点时，不再被自动拉回仅115
        """
        sid = self._get_subscribe_id_from_event(event)
        if not sid:
            return
        if not self._site_blocker.is_time_in_unblock():
            logger.info(f"非取消屏蔽时段：检测到订阅改动，不自动拉回以避免覆盖用户操作（subscribe_id={sid}）")
        return

    @eventmanager.register(EventType.TransferComplete)
    def on_transfer_complete(self, event: Event):
        """媒体入库事件触发PT洗版扫描（仅开放态时段，带防抖）"""
        if not event or not self._enabled:
            return
        if not self._enable_pt_upgrade:
            return
        # 屏蔽态时不触发
        if self._site_blocker and self._site_blocker.is_blocked:
            return
        if not self._site_blocker.is_time_in_unblock():
            return

        now = time.time()
        elapsed = now - self._last_pt_upgrade_time
        if elapsed < self._upgrade_debounce_seconds:
            remaining = int(self._upgrade_debounce_seconds - elapsed)
            logger.debug(f"PT洗版防抖：距上次扫描仅 {elapsed:.0f}s，还需 {remaining}s，跳过")
            return

        logger.info("媒体入库事件触发PT洗版扫描...")
        self._last_pt_upgrade_time = now
        try:
            if self._sync_handler:
                self._sync_handler.auto_upgrade_scan(source='pt')
                # PT洗版完成后处理到期的延迟删除
                self._sync_handler.process_expired_deletions()
        except Exception as e:
            logger.error(f"PT洗版扫描异常：{e}")

    @eventmanager.register(ChainEventType.ResourceDownload)
    def on_resource_download(self, event: Event):
        """下载前拦截：候选种子评分不如已有 strm 时取消下载"""
        if not event or not self._enabled:
            return
        if not self._sync_handler:
            return

        event_data: ResourceDownloadEventData = event.event_data
        if not event_data:
            return

        # 拦截所有下载（PT/RSS/刷流等），评分不如现有 strm 就取消
        context = event_data.context
        if not context:
            return

        torrent = context.torrent_info
        media = context.media_info
        meta = context.meta_info
        if not torrent or not media or not meta:
            return

        tmdbid = media.tmdb_id
        if not tmdbid:
            return

        season_list = meta.season_list or [1]
        episode_list = event_data.episodes or meta.episode_list or []
        if not episode_list:
            logger.debug(f"[下载前拦截] {torrent.title} 无剧集信息，放行")
            return

        # 查找匹配的订阅
        all_subs = []
        for season in season_list:
            all_subs.extend(SubscribeOper().list_by_tmdbid(tmdbid, season))

        if not all_subs:
            return

        # ── 仅115拦截：仅当该剧所有订阅都是 sites=[-1] 时才拦截 ──
        all_only_115 = True
        for s in all_subs:
            if s.type != MediaType.TV.value:
                continue
            sub_sites = getattr(s, 'sites', None) or []
            if sub_sites != [-1]:
                all_only_115 = False
                break

        if all_only_115:
            # 取第一个订阅的名字做展示
            sub_name = all_subs[0].name if all_subs else "未知"
            event_data.cancel = True
            event_data.source = "P115CloudSub-仅115拦截"
            event_data.reason = f"订阅{sub_name}仅限115网盘，拦截PT下载: {torrent.title}"
            logger.info(
                f"[仅115拦截] ✅ 已拦截 {sub_name} "
                f"({torrent.title}): 所有订阅都是sites=[-1]，拦截PT下载"
            )
            if self._notify:
                self.post_message(
                    mtype=NotificationType.Plugin,
                    title="【仅115拦截】阻止PT下载",
                    text=(
                        f"{sub_name} 的所有订阅都设置为仅115网盘，\n"
                        f"已拦截来自PT的下载：{torrent.title}"
                    )
                )
            return

        # ── 找 best_version=True 的订阅做评分拦截 ──
        subscribe = None
        for s in all_subs:
            if s.type == MediaType.TV.value and bool(getattr(s, 'best_version', False)):
                subscribe = s
                break

        if not subscribe:
            return

        # ── 评分拦截（仅 best_version） ──
        # 读现有 episode_priority
        try:
            existing = read_ep_priority(subscribe)
        except Exception as e:
            logger.warning(f"[下载前拦截] 读取episode_priority失败: {e}")
            return

        # 对候选种子用 MP 规则组打分
        filename = torrent.title or torrent.description or ''
        filesize = torrent.size or 0

        try:
            cand_score = get_mp_rule_score(filename, filesize, subscribe, season_list[0])
        except Exception as e:
            logger.warning(f"[下载前拦截] 评分失败: {e}，放行")
            return

        # 逐集检查（阈值：候选必须高出现有至少 N 分才放行，默认 3 = 差一档才洗版）
        blocked_any = False
        existing_before = dict(existing)  # 保存旧评分，用于通知
        threshold = self._upgrade_threshold
        for ep in episode_list:
            try:
                ep_num = int(ep)
            except (ValueError, TypeError):
                continue
            ep_key = str(ep_num)
            existing_score = existing.get(ep_key, 0)

            if cand_score - existing_score < threshold:
                blocked_any = True
                logger.info(
                    f"[下载前拦截] {subscribe.name} {torrent.title} "
                    f"E{ep_num}: 候选{cand_score}分 提升{cand_score - existing_score} < 阈值{threshold} → 拦截"
                )
            else:
                logger.info(
                    f"[下载前拦截] {subscribe.name} {torrent.title} "
                    f"E{ep_num}: 候选{cand_score}分 提升{cand_score - existing_score} ≥ 阈值{threshold} → 放行"
                )
                blocked_any = False
                break  # 只要有一集达到提升阈值就不拦整个包

        if blocked_any:
            event_data.cancel = True
            event_data.source = "P115CloudSub-下载前拦截"
            event_data.reason = f"候选种子{torrent.title}评分{cand_score}分，不低于现有strm"
            logger.info(
                f"[下载前拦截] ✅ 已拦截 {subscribe.name} "
                f"({torrent.title}): {event_data.reason}"
            )
        else:
            # ── 放行分支：防重写入 + 通知 ──
            # 1) 立即写入 episode_priority，防止同 infohash 被多站重复推送
            updated = False
            for ep in episode_list:
                try:
                    ep_num = int(ep)
                except (ValueError, TypeError):
                    continue
                ep_key = str(ep_num)
                if cand_score > existing.get(ep_key, 0):
                    existing[ep_key] = cand_score
                    updated = True
            if updated:
                try:
                    save_ep_priority(subscribe, existing)
                    logger.info(
                        f"[下载前拦截] 已写入 episode_priority "
                        f"{subscribe.name} S{season_list[0]:02d}: {cand_score}分 "
                        f"共{len(episode_list)}集"
                    )
                except Exception as e:
                    logger.warning(f"[下载前拦截] 写入 episode_priority 失败: {e}")

            # 2) 发送通知（区分新集和升级）
            if self._notify:
                season_str = season_list[0] if season_list else 1
                new_eps = []
                upgrade_eps = []
                for ep in episode_list:
                    try:
                        ep_num = int(ep)
                    except (ValueError, TypeError):
                        continue
                    old_score = existing_before.get(str(ep_num), 0)
                    if old_score > 0:
                        upgrade_eps.append(ep_num)
                    else:
                        new_eps.append(ep_num)

                if upgrade_eps or new_eps:
                    # 短期重复通知缓存：6小时内同种子标题不重复通知
                    now_ts = time.time()
                    last_ts = self._notified_titles.get(torrent.title, 0)
                    if now_ts - last_ts < 21600:
                        logger.info(
                            f"[下载前拦截] 跳过重复通知：{torrent.title} "
                            f"({subscribe.name}) 已在6小时内通知过"
                        )
                        return
                    self._notified_titles[torrent.title] = now_ts

                    parts = []
                    if new_eps:
                        parts.append(f"新集{len(new_eps)}集")
                    if upgrade_eps:
                        parts.append(f"升级{len(upgrade_eps)}集")
                    self.post_message(
                        mtype=NotificationType.Plugin,
                        title=f"【PT下载】{' + '.join(parts)}",
                        text=(
                            f"{subscribe.name} S{season_str:02d}\n"
                            f"种子：{torrent.title}\n"
                            f"评分：{cand_score}分\n"
                            f"已提交PT下载{'，入库后自动清理旧文件' if upgrade_eps else ''}"
                        )
                    )

    # ------------------ 旧版配置迁移（p115strgmsub → p115cloudsub） ------------------

    def _migrate_legacy_config(self) -> None:
        """
        旧插件（P115StrgmSub）配置与数据自动迁移，仅执行一次：
        1. 配置：读旧键 plugin.P115StrgmSub → 剔除已废弃搜索源的配置键与优先级项 → 写入新键
        2. plugindata：迁移 history 与 subscribe_sites_backup 两个关键数据键
        旧键保留不删（回滚保险）
        """
        try:
            legacy_config = self.get_config(plugin_id=LEGACY_PLUGIN_ID)
            if not legacy_config:
                return
            logger.info(f"检测到旧插件 {LEGACY_PLUGIN_ID} 配置，开始迁移到 P115CloudSub ...")

            # 剔除已移除的 HDHive 配置键
            migrated = {k: v for k, v in legacy_config.items() if not str(k).startswith("hdhive_")}
            # 搜索源优先级里过滤已移除的旧搜索源
            raw_order = migrated.get("search_source_order") or []
            if isinstance(raw_order, str):
                raw_order = [x.strip() for x in raw_order.split(",") if x.strip()]
            migrated["search_source_order"] = [x for x in raw_order if x != "hdhive"]

            self.update_config(migrated)
            logger.info(f"旧配置迁移完成（已剔除废弃搜索源键，共 {len(migrated)} 项）")

            # 迁移关键 plugindata（新键下不存在时才迁移）
            for data_key in ("history", "subscribe_sites_backup"):
                if self.get_data(data_key) is None:
                    legacy_data = self.get_data(data_key, plugin_id=LEGACY_PLUGIN_ID)
                    if legacy_data is not None:
                        self.save_data(data_key, legacy_data)
                        logger.info(f"已迁移插件数据：{data_key}")

            logger.info(f"✅ {LEGACY_PLUGIN_ID} → P115CloudSub 迁移完成（旧数据保留，可回滚）")
        except Exception as e:
            logger.error(f"旧插件配置迁移失败（将使用全新配置）: {e}")

    # ------------------ init_plugin ------------------

    def init_plugin(self, config: dict = None):
        self.stop_service()
        self._apply_http_patches()

        # 🛡️ 修复：config 可能为 None/空（新装插件未配置），兜底为空 dict + 关键属性默认值
        config = config or {}

        # 旧版（p115strgmsub）配置自动迁移：新配置为空且旧配置存在时执行一次
        if not config:
            self._migrate_legacy_config()
            config = self.get_config() or {}

        if config is not None:
            self._enabled = config.get("enabled", False)

            self._cron = (config.get("cron", self._cron) or "").strip()
            if self._cron:
                if not self._cron_is_valid(self._cron):
                    logger.warning(f"Cron 表达式无效：{self._cron}，已回退默认 0 18-23 * * *")
                    self._cron = "0 18-23 * * *"

            self._notify = config.get("notify", False)
            self._onlyonce = config.get("onlyonce", False)
            self._cookies = config.get("cookies", "")

            self._pansou_enabled = config.get("pansou_enabled", True)
            self._pansou_url = config.get("pansou_url", "https://so.252035.xyz/")
            self._pansou_username = config.get("pansou_username", "")
            self._pansou_password = config.get("pansou_password", "")
            self._pansou_auth_enabled = config.get("pansou_auth_enabled", False)
            self._pansou_channels = config.get("pansou_channels", "QukanMovie")

            self._save_path = config.get("save_path", "/我的接收/MoviePilot/TV")
            self._movie_save_path = config.get("movie_save_path", "/我的接收/MoviePilot/Movie")
            self._only_115 = config.get("only_115", True)
            self._subscribe_filter_mode = config.get("subscribe_filter_mode", "exclude") or "exclude"
            self._exclude_subscribes = config.get("exclude_subscribes", []) or []
            self._include_subscribes = config.get("include_subscribes", []) or []
            if self._subscribe_filter_mode == "include":
                logger.info(f"订阅过滤模式：指定模式，仅处理 {len(self._include_subscribes)} 个勾选订阅")

            self._nullbr_enabled = config.get("nullbr_enabled", False)
            self._nullbr_appid = config.get("nullbr_appid", "")
            self._nullbr_api_key = config.get("nullbr_api_key", "")

            # TG 频道搜索配置
            self._tg_enabled = config.get("tg_enabled", False)
            self._tg_bot_token = config.get("tg_bot_token", "")
            self._tg_channel_ids = config.get("tg_channel_ids", "")
            self._tg_proxy = str(config.get("tg_proxy", "") or "")

            # TG 自动转发配置
            self._tg_forward_enabled = config.get("tg_forward_enabled", False)
            self._tg_forward_target = config.get("tg_forward_target", "")

            self._max_transfer_per_sync = int(config.get("max_transfer_per_sync", 50) or 50)
            self._batch_size = int(config.get("batch_size", 20) or 20)
            self._skip_other_season_dirs = config.get("skip_other_season_dirs", True)

            # 搜索源优先级（兼容逗号分隔字符串）
            raw_order = config.get("search_source_order", []) or []
            if isinstance(raw_order, str):
                self._search_source_order = [x.strip() for x in raw_order.split(",") if x.strip()]
            else:
                self._search_source_order = list(raw_order)
            if self._search_source_order:
                logger.info(f"搜索源自定义优先级：{' > '.join(self._search_source_order)}")

            # 洗版配置
            self._auto_best_version = bool(config.get("auto_best_version", False))
            self._upgrade_subscribe_ids = config.get("upgrade_subscribe_ids", []) or []
            self._min_upgrade_tiers = int(config.get("min_upgrade_tiers", 2))
            self._upgrade_threshold = int(config.get("upgrade_threshold", 3))
            # 迁移：旧版综合分尺度（25/15等大值）→ pri_order 尺度（默认3）
            if self._upgrade_threshold >= 10:
                self._upgrade_threshold = 3
            self._self_heal_interval = int(config.get("self_heal_interval", 10))
            self._enable_cloud_upgrade = bool(config.get("enable_cloud_upgrade", False))
            self._enable_pt_upgrade = bool(config.get("enable_pt_upgrade", False))
            self._upgrade_debounce_seconds = int(config.get("upgrade_debounce_seconds", 600))
            self._last_pt_upgrade_time = float(config.get("_last_pt_upgrade_time", 0.0))
            self._cloud_tv_local_dir = str(config.get("cloud_tv_local_dir", "") or "")
            self._cloud_tv_remote_dir = str(config.get("cloud_tv_remote_dir", "") or "")
            self._cloud_movie_local_dir = str(config.get("cloud_movie_local_dir", "") or "")
            self._cloud_movie_remote_dir = str(config.get("cloud_movie_remote_dir", "") or "")
            self._subscribe_auto_fill = bool(config.get("subscribe_auto_fill", False))
            raw_cat_rules = config.get("subscribe_category_rules", "")
            if isinstance(raw_cat_rules, list):
                # 兼容旧版 VSelect 格式（升级过渡）
                self._subscribe_category_rules = "\n".join(raw_cat_rules) if raw_cat_rules else ""
            else:
                self._subscribe_category_rules = str(raw_cat_rules or "")
            # 帧率/比特率评分规则
            _fp = config.get("frame_rate_pattern", None)
            if _fp:
                self._frame_rate_pattern = str(_fp)
            _bp = config.get("bit_rate_pattern", None)
            if _bp:
                self._bit_rate_pattern = str(_bp)
            _vp = config.get("vivid_pattern", None)
            if _vp:
                self._vivid_pattern = str(_vp)
            _hqp = config.get("hq_pattern", None)
            if _hqp:
                self._hq_pattern = str(_hqp)
            self._auto_register_rules = bool(config.get("auto_register_rules", False))
            self._tv_rule_group_preset = str(config.get("tv_rule_group_preset", "none") or "none")
            self._tv_rule_group_custom = str(config.get("tv_rule_group_custom", "") or "")
            self._movie_rule_group_preset = str(config.get("movie_rule_group_preset", "none") or "none")
            self._movie_rule_group_custom = str(config.get("movie_rule_group_custom", "") or "")
            # 命名规则
            _trf = config.get("tv_rename_format", None)
            if _trf:
                self._tv_rename_format = str(_trf)
            _mrf = config.get("movie_rename_format", None)
            if _mrf:
                self._movie_rename_format = str(_mrf)
            self._auto_apply_naming = bool(config.get("auto_apply_naming", False))

            # 取消屏蔽时间段配置
            self._block_start_time = str(config.get("block_start_time", self._block_start_time) or self._block_start_time)
            self._block_end_time = str(config.get("block_end_time", self._block_end_time) or self._block_end_time)
            self._unblock_start_time = str(config.get("unblock_start_time", self._unblock_start_time) or self._unblock_start_time)
            self._unblock_end_time = str(config.get("unblock_end_time", self._unblock_end_time) or self._unblock_end_time)

            self._block_system_subscribe = bool(config.get("block_system_subscribe", False))

        # 初始化站点屏蔽管理器（接管态从配置恢复）
        self._init_site_blocker(bool(config.get("is_blocked", False) if config else False))

        # 初始化客户端/handlers
        self._init_clients()
        self._init_handlers()

        # 保存配置时立即为勾选的订阅开启原生洗版（best_version=1）
        self._apply_best_version_selected()

        logger.info(f"插件初始化：屏蔽态={self._block_start_time}~{self._block_end_time}, 开放态={self._unblock_start_time}~{self._unblock_end_time}, 洗版={'开启' if self._auto_best_version else '关闭'}, 当前接管态={self._site_blocker.is_blocked}")

        # 启动 TG 私密群转发后台线程
        self._start_tg_forwarder()

        # 立即运行一次
        if self._enabled or self._onlyonce:
            if self._onlyonce:
                self._scheduler = BackgroundScheduler(timezone=settings.TZ)
                self._scheduler.add_job(
                    func=self.sync_subscribes,
                    trigger='date',
                    run_date=datetime.datetime.now(tz=pytz.timezone(settings.TZ)) + datetime.timedelta(seconds=3)
                )
                if self._scheduler.get_jobs():
                    self._scheduler.start()

            if self._onlyonce:
                self._onlyonce = False
                self.__update_config()

    def _init_site_blocker(self, is_blocked: bool) -> None:
        """构建/重建站点屏蔽管理器（接管状态机）"""
        self._site_blocker = SiteBlockManager(
            block_system_subscribe=self._block_system_subscribe,
            block_start_time=self._block_start_time,
            block_end_time=self._block_end_time,
            unblock_start_time=self._unblock_start_time,
            unblock_end_time=self._unblock_end_time,
            notify=self._notify,
            save_data_func=self.save_data,
            get_data_func=self.get_data,
            del_data_func=self.del_data,
            post_message_func=self.post_message,
            update_config_func=self._on_block_state_changed,
            is_excluded_func=self._is_subscribe_excluded,
            subscribe_handler_factory=self._init_subscribe_handler,
        )
        self._site_blocker.is_blocked = is_blocked

    def _on_block_state_changed(self, is_blocked: bool) -> None:
        """接管态变化后回写配置（供 SiteBlockManager 回调）"""
        config = self.get_config() or {}
        config["is_blocked"] = is_blocked
        self.update_config(config)

    def _start_tg_forwarder(self) -> None:
        """启动 TG 私密群消息转发后台线程（代理可配置，空则回退全局 PROXY）"""
        self._tg_forwarder_thread = start_tg_forwarder(
            enabled=self._enabled,
            forward_enabled=self._tg_forward_enabled,
            forward_target=self._tg_forward_target,
            bot_token=self._tg_bot_token,
            channel_ids=self._tg_channel_ids,
            tg_proxy=self._tg_proxy,
            message_buffer=self._tg_message_buffer,
            stop_event=self._tg_forwarder_stop,
        )

    # ------------------ init clients/handlers ------------------

    def _init_clients(self):
        """初始化客户端"""
        # 🛡️ 修复：条件赋值兜底（config 为空或功能未启用时，保证属性存在）
        self._pansou_client = None
        self._nullbr_client = None
        self._p115_manager = None
        proxy = settings.PROXY
        if proxy:
            logger.info(f"使用 MoviePilot PROXY: {proxy}")

        if self._pansou_enabled and self._pansou_url:
            self._pansou_client = PanSouClient(
                base_url=self._pansou_url,
                username=self._pansou_username,
                password=self._pansou_password,
                auth_enabled=self._pansou_auth_enabled,
                proxy=proxy
            )

        if self._nullbr_enabled:
            if not self._nullbr_appid or not self._nullbr_api_key:
                missing = []
                if not self._nullbr_appid:
                    missing.append("APP ID")
                if not self._nullbr_api_key:
                    missing.append("API Key")
                logger.warning(f"Nullbr 已启用但缺少必要配置：{', '.join(missing)}，将无法使用 Nullbr 查询功能")
                self._nullbr_client = None
            else:
                self._nullbr_client = NullbrClient(app_id=self._nullbr_appid, api_key=self._nullbr_api_key, proxy=proxy)
                logger.info("Nullbr 客户端初始化成功")

        if self._cookies:
            self._p115_manager = P115ClientManager(cookies=self._cookies)

    def _init_subscribe_handler(self):
        self._subscribe_handler = SubscribeHandler(
            exclude_subscribes=self._exclude_subscribes,
            notify=self._notify,
            post_message_func=self.post_message,
            is_excluded_func=self._is_subscribe_excluded
        )

    def _init_handlers(self):
        self._init_subscribe_handler()

        self._search_handler = SearchHandler(
            pansou_client=self._pansou_client,
            nullbr_client=self._nullbr_client,
            pansou_enabled=self._pansou_enabled,
            nullbr_enabled=self._nullbr_enabled,
            only_115=self._only_115,
            pansou_channels=self._pansou_channels,
            search_source_order=self._search_source_order,
            tg_enabled=self._tg_enabled,
            tg_bot_token=self._tg_bot_token,
            tg_channel_ids=self._tg_channel_ids,
            tg_message_buffer=self._tg_message_buffer,
        )

        self._sync_handler = SyncHandler(
            p115_manager=self._p115_manager,
            search_handler=self._search_handler,
            subscribe_handler=self._subscribe_handler,
            chain=self.chain,
            save_path=self._save_path,
            movie_save_path=self._movie_save_path,
            max_transfer_per_sync=self._max_transfer_per_sync,
            batch_size=self._batch_size,
            skip_other_season_dirs=self._skip_other_season_dirs,
            notify=self._notify,
            post_message_func=self.post_message,
            get_data_func=self.get_data,
            save_data_func=self.save_data,
            auto_best_version=self._auto_best_version,
            upgrade_threshold=self._upgrade_threshold,
            cloud_tv_local_dir=self._cloud_tv_local_dir,
            cloud_tv_remote_dir=self._cloud_tv_remote_dir,
            frame_rate_pattern=self._frame_rate_pattern,
            bit_rate_pattern=self._bit_rate_pattern,
            vivid_pattern=self._vivid_pattern,
            hq_pattern=self._hq_pattern,
        )

        # 启动时触发一次兜底清理（保存配置即触发，相当于手动开关）
        if self._enabled and self._sync_handler and self._enable_cloud_upgrade:
            self._last_cloud_cleanup = time.time()
            try:
                self._sync_handler.auto_upgrade_scan(source='cloud')
            except Exception as e:
                logger.error(f"启动兜底清理异常：{e}")

        self._api_handler = ApiHandler(
            pansou_client=self._pansou_client,
            p115_manager=self._p115_manager,
            only_115=self._only_115,
            save_path=self._save_path,
            get_data_func=self.get_data,
            save_data_func=self.save_data
        )

    # ------------------ 配置写回 ------------------

    def __update_config(self):
        self.update_config({
            "enabled": self._enabled,
            "cron": self._cron,
            "notify": self._notify,
            "onlyonce": self._onlyonce,
            "only_115": self._only_115,
            "save_path": self._save_path,
            "movie_save_path": self._movie_save_path,
            "cookies": self._cookies,
            "pansou_enabled": self._pansou_enabled,
            "pansou_url": self._pansou_url,
            "pansou_username": self._pansou_username,
            "pansou_password": self._pansou_password,
            "pansou_auth_enabled": self._pansou_auth_enabled,
            "pansou_channels": self._pansou_channels,
            "nullbr_enabled": self._nullbr_enabled,
            "nullbr_appid": self._nullbr_appid,
            "nullbr_api_key": self._nullbr_api_key,
            # TG 频道搜索/转发配置
            "tg_enabled": self._tg_enabled,
            "tg_bot_token": self._tg_bot_token,
            "tg_channel_ids": self._tg_channel_ids,
            "tg_proxy": self._tg_proxy,
            "tg_forward_enabled": self._tg_forward_enabled,
            "tg_forward_target": self._tg_forward_target,
            # 其他配置
            "search_source_order": self._search_source_order,
            "subscribe_filter_mode": self._subscribe_filter_mode,
            "exclude_subscribes": self._exclude_subscribes,
            "include_subscribes": self._include_subscribes,
            "block_system_subscribe": self._block_system_subscribe,
            "block_start_time": self._block_start_time,
            "block_end_time": self._block_end_time,
            "auto_best_version": self._auto_best_version,
            "upgrade_subscribe_ids": self._upgrade_subscribe_ids,
            "unblock_start_time": self._unblock_start_time,
            "unblock_end_time": self._unblock_end_time,
            "max_transfer_per_sync": self._max_transfer_per_sync,
            "batch_size": self._batch_size,
            "skip_other_season_dirs": self._skip_other_season_dirs,
            "enable_cloud_upgrade": self._enable_cloud_upgrade,
            "enable_pt_upgrade": self._enable_pt_upgrade,
            "upgrade_debounce_seconds": self._upgrade_debounce_seconds,
            "cloud_tv_local_dir": self._cloud_tv_local_dir,
            "cloud_tv_remote_dir": self._cloud_tv_remote_dir,
            "cloud_movie_local_dir": self._cloud_movie_local_dir,
            "cloud_movie_remote_dir": self._cloud_movie_remote_dir,
            "min_upgrade_tiers": self._min_upgrade_tiers,
            "upgrade_threshold": self._upgrade_threshold,
            "self_heal_interval": self._self_heal_interval,
            "frame_rate_pattern": self._frame_rate_pattern,
            "bit_rate_pattern": self._bit_rate_pattern,
            "vivid_pattern": self._vivid_pattern,
            "subscribe_auto_fill": self._subscribe_auto_fill,
            "subscribe_category_rules": self._subscribe_category_rules,
            "is_blocked": self._site_blocker.is_blocked if self._site_blocker else False,
        })

    # ------------------ stop ------------------

    def stop_service(self):
        """停止服务"""
        # 停止 TG 转发线程
        try:
            self._tg_forwarder_stop.set()
            if self._tg_forwarder_thread and self._tg_forwarder_thread.is_alive():
                self._tg_forwarder_thread.join(timeout=5)
                logger.info("TG转发线程已停止")
        except Exception:
            pass
        self._tg_forwarder_thread = None

        try:
            if self._scheduler:
                self._scheduler.remove_all_jobs()
                if self._scheduler.running:
                    self._scheduler.shutdown()
                self._scheduler = None
        except Exception:
            pass

        try:
            if self._toggle_scheduler:
                self._toggle_scheduler.remove_all_jobs()
                if self._toggle_scheduler.running:
                    self._toggle_scheduler.shutdown()
                self._toggle_scheduler = None
        except Exception:
            pass

    # ======================================================================
    # 必备：get_state / get_form / get_page / get_api / get_command / get_service
    # ======================================================================

    def get_state(self) -> bool:
        return self._enabled

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        return UIConfig.get_form(
            available_rule_groups=get_available_rule_groups()
        )

    def get_page(self) -> Optional[List[dict]]:
        history = self.get_data('history') or []
        return UIConfig.get_page(history)

    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {
                "path": "/sync_subscribes",
                "endpoint": self.sync_subscribes,
                "methods": ["GET"],
                "summary": "执行同步订阅追更"
            },
            {
                "path": "/clear_history",
                "endpoint": self.api_clear_history,
                "methods": ["POST"],
                "summary": "清空历史记录"
            },
            {
                "path": "/apply_filter_rules",
                "endpoint": self.api_apply_filter_rules,
                "methods": ["POST"],
                "summary": "手动应用MP过滤规则（自定义规则+优先级规则组预设）"
            },
            {
                "path": "/batch_re_score",
                "endpoint": self.api_batch_re_score,
                "methods": ["POST"],
                "summary": "整理记录评分：对已选订阅已有strm批量评分写入episode_priority"
            },
            {
                "path": "/force_re_score",
                "endpoint": self.api_force_re_score,
                "methods": ["POST"],
                "summary": "强制重评分：清空episode_priority缓存，重新扫描磁盘strm文件评分（覆盖旧评分）"
            }
        ]

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        """定义远程控制命令（沿用原命令，避免破坏用户习惯）"""
        return [
            {
                "cmd": "/p115_sub_action",
                "event": EventType.PluginAction,
                "desc": "115网盘订阅追更",
                "category": "订阅",
                "data": {
                    "action": "p115_sub_action"
                }
            },
            {
                "cmd": "/pt_sub_search",
                "event": EventType.PluginAction,
                "desc": "手动执行PT订阅",
                "category": "订阅",
                "data": {
                    "action": "pt_sub_search"
                }
            }
        ]

    def get_service(self) -> List[Dict[str, Any]]:
        if not self._enabled:
            return []

        services = []

        if self._cron and self._cron_is_valid(self._cron):
            try:
                services.append({
                    "id": "P115CloudSub",
                    "name": "115网盘订阅追更服务",
                    "trigger": CronTrigger.from_crontab(self._cron),
                    "func": self.sync_subscribes,
                    "kwargs": {}
                })
            except Exception as e:
                logger.warning(f"Cron 表达式无效：{self._cron}，将回退默认 0 18-23 * * *。错误：{e}")
                services.append({
                    "id": "P115CloudSub",
                    "name": "115网盘订阅追更服务",
                    "trigger": CronTrigger.from_crontab("0 18-23 * * *"),
                    "func": self.sync_subscribes,
                    "kwargs": {}
                })
        else:
            services.append({
                "id": "P115CloudSub",
                "name": "115网盘订阅追更服务",
                "trigger": CronTrigger.from_crontab("0 18-23 * * *"),
                "func": self.sync_subscribes,
                "kwargs": {}
            })

        # 5分钟定时检查：自动处理开放态/屏蔽态切换
        services.append({
            "id": "P115CloudSub_BlockCheck",
            "name": "115网盘接管定时检查（5分钟）",
            "trigger": IntervalTrigger(seconds=300),
            "func": self._site_blocker.apply_block_by_time,
            "kwargs": {}
        })

        return services

    # ======================================================================
    # 同步主流程
    # ======================================================================

    def _do_sync(self) -> bool:
        # 至少启用一个搜索源
        if not self._pansou_enabled and not self._nullbr_enabled and not self._tg_enabled:
            logger.error("搜索源均未启用（Nullbr/PanSou/TG），无法执行")
            if self._notify:
                self.post_message(
                    mtype=NotificationType.Plugin,
                    title="【115网盘订阅追更】配置错误",
                    text="Nullbr、PanSou、TG 均未启用，请至少启用一个搜索源。"
                )
            return False

        # 115 客户端检查
        if not self._p115_manager:
            logger.error("115 客户端未初始化，请检查 Cookie 配置")
            return False

        if not self._p115_manager.check_login():
            logger.error("115 登录失败，Cookie 可能已过期")
            if self._notify:
                self.post_message(
                    mtype=NotificationType.Manual,
                    title="【115网盘订阅追更】登录失败",
                    text="115 Cookie 可能已过期，请更新后重试。"
                )
            return False

        logger.info("开始执行 115 网盘订阅同步...")
        if self._notify:
            self.post_message(
                mtype=NotificationType.Plugin,
                title="【115网盘订阅追更】开始执行",
                text="正在扫描订阅列表并同步缺失内容..."
            )

        # reset api counters
        try:
            self._p115_manager.reset_api_call_count()
        except Exception:
            pass
        try:
            if self._pansou_client:
                self._pansou_client.reset_api_call_count()
        except Exception:
            pass
        try:
            if self._nullbr_client:
                self._nullbr_client.reset_api_call_count()
        except Exception:
            pass
        try:
            if self._search_handler:
                self._search_handler.reset_tg_cache()
        except Exception:
            pass

        # 获取订阅
        with SessionFactory() as db:
            subscribes = SubscribeOper(db=db).list("N,R")

        if not subscribes:
            logger.info("无订阅数据")
            if self._notify:
                self.post_message(
                    mtype=NotificationType.Plugin,
                    title="【115网盘订阅追更】执行完成",
                    text="当前无订阅数据。"
                )
            return True

        tv_subscribes = [s for s in subscribes if s.type == MediaType.TV.value]
        movie_subscribes = [s for s in subscribes if s.type == MediaType.MOVIE.value]

        if not tv_subscribes and not movie_subscribes:
            logger.info("无电影/剧集订阅")
            return True

        history: List[dict] = self.get_data('history') or []
        transfer_details: List[Dict[str, Any]] = []
        transferred_count = 0

        skipped_count = 0

        # 处理电影
        for subscribe in movie_subscribes:
            if global_vars.is_system_stopped:
                break
            if self._is_subscribe_excluded(subscribe.id):
                skipped_count += 1
                continue
            transferred_count = self._sync_handler.process_movie_subscribe(
                subscribe=subscribe,
                history=history,
                transfer_details=transfer_details,
                transferred_count=transferred_count
            )

        # 处理剧集
        for subscribe in tv_subscribes:
            if global_vars.is_system_stopped:
                break
            if self._is_subscribe_excluded(subscribe.id):
                skipped_count += 1
                continue
            transferred_count = self._sync_handler.process_tv_subscribe(
                subscribe=subscribe,
                history=history,
                transfer_details=transfer_details,
                transferred_count=transferred_count,
                exclude_ids=set(self._exclude_subscribes or [])
            )

        if skipped_count:
            mode_label = "指定模式" if self._subscribe_filter_mode == "include" else "排除模式"
            logger.info(f"订阅过滤（{mode_label}）：本次跳过 {skipped_count} 个不在处理范围的订阅")

        self.save_data('history', history)

        # ⭐ 集数守护：扫描媒体库 strm 文件，同步订阅进度 / 完结通知
        try:
            with SessionFactory() as db:
                all_subs = SubscribeOper(db=db).list() or []
            completed = self._sync_handler.guardian_check(all_subs)
            if completed > 0:
                logger.info(f"[集数守护] 本次完成 {completed} 个订阅")
        except Exception as e:
            import traceback
            logger.error(f"[集数守护] 执行异常: {e}\n{traceback.format_exc()}")

        logger.info(f"115 网盘订阅同步完成，共转存 {transferred_count} 个文件")

        if self._notify:
            if transferred_count > 0:
                self._sync_handler.send_transfer_notification(transfer_details, transferred_count)
            else:
                self.post_message(
                    mtype=NotificationType.Plugin,
                    title="【115网盘订阅追更】执行完成",
                    text="本次同步未发现需要转存的新资源。"
                )

        return True

    # ------------------ API包装（用于 get_api） ------------------

    def api_clear_history(self, apikey: str) -> dict:
        return self._api_handler.clear_history(apikey)

    def api_apply_filter_rules(self) -> dict:
        """API: 手动应用MP过滤规则，返回日志摘要"""
        from io import StringIO
        import logging
        log_capture = StringIO()
        handler = logging.StreamHandler(log_capture)
        handler.setFormatter(logging.Formatter('%(message)s'))
        logger.logger.addHandler(handler)
        try:
            register_filter_rules(
                auto_register=self._auto_register_rules,
                vivid_pattern=self._vivid_pattern,
                bit_rate_pattern=self._bit_rate_pattern,
                frame_rate_pattern=self._frame_rate_pattern,
                hq_pattern=self._hq_pattern,
            )
            logger.info("✅ 手动应用过滤规则完成")
        finally:
            logger.logger.removeHandler(handler)
        return {
            "success": True,
            "message": log_capture.getvalue()
        }

    def api_batch_re_score(self) -> dict:
        """API: 整理记录评分（委托 core.rescore）"""
        return batch_re_score(self._upgrade_subscribe_ids)

    def api_force_re_score(self) -> dict:
        """API: 强制重评分（委托 core.rescore）"""
        return force_re_score(self._upgrade_subscribe_ids)

    def _apply_global_config_once(self):
        """安装确认后首次执行时，应用一次系统级配置。
        放在 sync_subscribes() 开头调用，确保插件加载成功（PIP 依赖已安装）后才修改 MP 系统配置。
        """
        if self._global_config_applied:
            return
        try:
            register_filter_rules(
                auto_register=self._auto_register_rules,
                vivid_pattern=self._vivid_pattern,
                bit_rate_pattern=self._bit_rate_pattern,
                frame_rate_pattern=self._frame_rate_pattern,
                hq_pattern=self._hq_pattern,
            )
            apply_naming_rules(
                auto_apply=self._auto_apply_naming,
                tv_rename_format=self._tv_rename_format,
                movie_rename_format=self._movie_rename_format,
            )
            self._site_blocker.apply_block_by_time()
            self._apply_best_version_all()
            self._apply_best_version_selected()
            # 批量评分（已选独立洗版订阅且ids有变化时自动触发）
            if self._upgrade_subscribe_ids:
                current_hash = str(sorted(str(i) for i in self._upgrade_subscribe_ids))
                if current_hash != self._last_scored_ids_hash:
                    logger.info("检测到独立洗版订阅列表有变化，自动触发整理记录评分")
                    batch_re_score(self._upgrade_subscribe_ids)
                    self._last_scored_ids_hash = current_hash
            self._global_config_applied = True
            logger.info("✓ 插件全局配置已应用（过滤规则 / 命名模板 / 接管态 / 洗版）")
        except Exception as e:
            logger.error(f"插件全局配置应用失败（下次首次执行重试）: {e}")

    def sync_subscribes(self):
        # 首次成功运行时才应用系统级配置（避免安装失败却污染MP配置）
        self._apply_global_config_once()
        with lock:
            success = False
            try:
                success = self._do_sync()
            except Exception as e:
                logger.error(f"同步任务异常：{e}")
                success = False
            finally:
                if self._sync_handler:
                    # 云盘洗版全量扫描（每 86400 秒兜底一次）
                    if self._enable_cloud_upgrade:
                        now = time.time()
                        if now - self._last_cloud_cleanup > 86400:
                            self._last_cloud_cleanup = now
                            self._sync_handler.auto_upgrade_scan(source='cloud')
                    # 进度自愈：每次同步独立执行（不受 86400 限制）
                    self._sync_handler.self_heal_cleanup()
                    # 处理到期延迟删除
                    self._sync_handler.process_expired_deletions()
                # 同步完成后检查接管时段
                self._site_blocker.apply_block_by_time()

    # ------------------ 业务 API（保留） ------------------

    def api_search(self, keyword: str, apikey: str) -> dict:
        return self._api_handler.search(keyword, apikey)

    def api_transfer(self, share_url: str, save_path: str, apikey: str) -> dict:
        return self._api_handler.transfer(share_url, save_path, apikey)

    def api_list_directories(self, path: str = "/", apikey: str = "") -> dict:
        return self._api_handler.list_directories(path, apikey)

    @eventmanager.register(EventType.PluginAction)
    def remote_sync(self, event: Event):
        if not event:
            return
        event_data = event.event_data
        if not event_data or event_data.get("action") != "p115_sub_action":
            return

        logger.info("收到命令，开始执行追更任务")
        self.post_message(
            mtype=NotificationType.Plugin,
            channel=event_data.get("channel"),
            title="【115网盘订阅追更】开始执行",
            text="已收到远程命令，正在执行追更任务...",
            userid=event_data.get("user")
        )

        self.sync_subscribes()

        self.post_message(
            mtype=NotificationType.Plugin,
            channel=event_data.get("channel"),
            title="【115网盘订阅追更】执行完成",
            text="远程触发的追更任务已完成。",
            userid=event_data.get("user")
        )

    @eventmanager.register(EventType.PluginAction)
    def remote_pt_search(self, event: Event):
        if not event:
            return
        event_data = event.event_data
        if not event_data or event_data.get("action") != "pt_sub_search":
            return

        logger.info("收到命令，开始执行PT订阅搜索")
        self.post_message(
            mtype=NotificationType.Plugin,
            channel=event_data.get("channel"),
            title="【PT订阅搜索】开始执行",
            text="已收到远程命令，正在搜索PT订阅...",
            userid=event_data.get("user")
        )

        # 屏蔽态时临时恢复站点（守护5分钟内自动回锁到[-1]）
        backup = self._site_blocker.get_backup() if self._site_blocker else {}
        if backup:
            logger.info("当前处于屏蔽态，临时恢复订阅站点以执行PT搜索（守护自动回锁）")
            self._init_subscribe_handler()
            with SessionFactory() as db:
                oper = SubscribeOper(db=db)
                for sid_str, site_ids in backup.items():
                    oper.update(int(sid_str), {"sites": site_ids})
                for s in oper.list() or []:
                    if str(s.id) not in backup and not self._is_subscribe_excluded(s.id):
                        if str(getattr(s, "sites", "[]")) == "[-1]":
                            oper.update(s.id, {"sites": None})
            logger.info(f"已恢复 {len(backup)} 个订阅的原始站点")

        try:
            SubscribeChain().search(state="R")
        except Exception as e:
            logger.error(f"PT订阅搜索失败: {e}")
            self.post_message(
                mtype=NotificationType.Plugin,
                channel=event_data.get("channel"),
                title="【PT订阅搜索】执行失败",
                text=f"搜索出错：{str(e)}",
                userid=event_data.get("user")
            )
            return

        self.post_message(
            mtype=NotificationType.Plugin,
            channel=event_data.get("channel"),
            title="【PT订阅搜索】执行完成",
            text="PT订阅搜索已完成。",
            userid=event_data.get("user")
        )
