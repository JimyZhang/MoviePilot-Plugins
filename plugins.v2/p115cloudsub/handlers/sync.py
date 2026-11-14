"""
同步处理模块（门面）

职责：
1. 电影订阅普通转存：搜索 115 资源 → 匹配 → 转存 → 完结订阅
2. 电视剧订阅普通转存：按源迭代搜索缺失集数 → 批量转存 → 更新订阅状态
3. 洗版转存/扫描/延迟删除（UpgradeHandler）与集数守护（GuardianHandler）的委托入口

洗版与普通转存的相互回退通过 UpgradeHandler 构造注入的回调解耦，避免循环依赖。
"""
import datetime
from typing import Any, Callable, Dict, List, Optional, Set

from app.chain.download import DownloadChain
from app.core.metainfo import MetaInfo
from app.db.downloadhistory_oper import DownloadHistoryOper
from app.db.subscribe_oper import SubscribeOper
from app.log import logger
from app.schemas import MediaInfo
from app.schemas.types import MediaType
from app.utils.string import StringUtils

from ..utils import FileMatcher
from .common import build_subscribe_filter, normalize_patterns
from .guardian import GuardianHandler
from .search import SearchHandler
from .subscribe import SubscribeHandler
from .upgrade import UpgradeHandler


class SyncHandler:
    """同步处理器"""

    def __init__(
        self,
        p115_manager,
        search_handler: SearchHandler,
        subscribe_handler: SubscribeHandler,
        chain,
        save_path: str,
        movie_save_path: str,
        max_transfer_per_sync: int,
        batch_size: int,
        skip_other_season_dirs: bool,
        notify: bool,
        post_message_func: Optional[Callable],
        get_data_func: Optional[Callable],
        save_data_func: Optional[Callable],
        auto_best_version: bool,
        upgrade_threshold: int,
        cloud_tv_local_dir: str,
        cloud_tv_remote_dir: str,
        frame_rate_pattern: str,
        bit_rate_pattern: str,
        vivid_pattern: str,
        hq_pattern: str,
    ):
        """
        初始化同步处理器

        :param p115_manager: 115 客户端管理器
        :param search_handler: 搜索处理器
        :param subscribe_handler: 订阅处理器
        :param chain: MediaChain 实例
        :param save_path: 电视剧转存目录
        :param movie_save_path: 电影转存目录
        :param max_transfer_per_sync: 单次同步最大转存数量
        :param batch_size: 批量转存每批文件数
        :param skip_other_season_dirs: 跳过其他季目录
        :param notify: 是否发送通知
        :param post_message_func: 发送消息的函数
        :param get_data_func: 读取插件数据的函数（延迟删除队列清理）
        :param save_data_func: 保存插件数据的函数（延迟删除队列清理）
        :param auto_best_version: 自动开启原生洗版
        :param upgrade_threshold: 洗版升级最小分差
        :param cloud_tv_local_dir: 本地电视剧strm根目录（洗版删除映射用）
        :param cloud_tv_remote_dir: 115网盘电视剧目录
        :param frame_rate_pattern: 帧率正则，匹配加 100 分
        :param bit_rate_pattern: 比特深度正则，匹配加 100 分
        :param vivid_pattern: HDR Vivid 加分正则
        :param hq_pattern: 高码率加分正则
        """
        self._p115_manager = p115_manager
        self._search_handler = search_handler
        self._subscribe_handler = subscribe_handler
        self._chain = chain
        self._save_path = save_path
        self._movie_save_path = movie_save_path
        self._max_transfer_per_sync = max_transfer_per_sync
        self._batch_size = batch_size
        self._skip_other_season_dirs = skip_other_season_dirs
        self._notify = notify
        self._post_message = post_message_func

        # 评分正则空值兜底
        patterns = normalize_patterns(frame_rate_pattern, bit_rate_pattern, vivid_pattern, hq_pattern)
        self._frame_rate_pattern = patterns["frame_rate"]
        self._bit_depth_pattern = patterns["bit_depth"]
        self._vivid_pattern = patterns["vivid"]
        self._hq_pattern = patterns["hq"]

        # 洗版处理器：本地无 strm 时回退普通转存（注入回调解耦双向调用）
        self._upgrade_handler = UpgradeHandler(
            p115_manager=p115_manager,
            search_handler=search_handler,
            chain=chain,
            save_path=save_path,
            max_transfer_per_sync=max_transfer_per_sync,
            batch_size=batch_size,
            skip_other_season_dirs=skip_other_season_dirs,
            notify=notify,
            post_message_func=post_message_func,
            get_data_func=get_data_func,
            save_data_func=save_data_func,
            auto_best_version=auto_best_version,
            upgrade_threshold=upgrade_threshold,
            cloud_tv_local_dir=cloud_tv_local_dir,
            cloud_tv_remote_dir=cloud_tv_remote_dir,
            frame_rate_pattern=self._frame_rate_pattern,
            bit_depth_pattern=self._bit_depth_pattern,
            vivid_pattern=self._vivid_pattern,
            hq_pattern=self._hq_pattern,
            normal_process_func=self.process_tv_subscribe,
        )

        # 集数守护处理器
        self._guardian_handler = GuardianHandler(
            chain=chain,
            subscribe_handler=subscribe_handler,
            save_path=save_path,
            post_message_func=post_message_func,
        )

    def process_movie_subscribe(
        self,
        subscribe,
        history: List[dict],
        transfer_details: List[Dict[str, Any]],
        transferred_count: int
    ) -> int:
        """
        处理单个电影订阅

        :param subscribe: 订阅对象
        :param history: 历史记录列表
        :param transfer_details: 转存详情列表
        :param transferred_count: 当前已转存数量
        :return: 更新后的转存数量
        """
        try:
            logger.info(f"处理电影订阅：{subscribe.name} ({subscribe.year})")

            # 检查历史记录是否已成功转存
            movie_history_score = -1  # -1 表示未转存过
            movie_perfect_match = False
            for h in history:
                if (h.get("title") == subscribe.name
                        and h.get("type") == "电影"
                        and h.get("status") == "成功"):
                    score = h.get("filter_score", 0)
                    perfect = h.get("perfect_match", False)
                    if score > movie_history_score:
                        movie_history_score = score
                        movie_perfect_match = perfect

            # best_version=1 表示开启洗版（非严格模式）
            is_best_version = bool(subscribe.best_version)

            if movie_history_score >= 0:
                if not is_best_version or movie_perfect_match:
                    logger.info(f"电影 {subscribe.name} 已在历史记录中(洗版:{is_best_version}, 完美匹配:{movie_perfect_match})，跳过")
                    return transferred_count
                else:
                    logger.info(f"电影 {subscribe.name} 洗版中，历史分数 {movie_history_score}，尝试寻找更优资源")

            # 生成元数据
            meta = MetaInfo(subscribe.name)
            meta.year = subscribe.year
            meta.type = MediaType.MOVIE

            # 识别媒体信息
            mediainfo: MediaInfo = self._chain.recognize_media(
                meta=meta,
                mtype=MediaType.MOVIE,
                tmdbid=subscribe.tmdbid,
                doubanid=subscribe.doubanid,
                cache=True
            )
            if not mediainfo:
                logger.warn(f"无法识别媒体信息：{subscribe.name}")
                return transferred_count

            # 搜索网盘资源
            p115_results = self._search_handler.search_resources(
                mediainfo=mediainfo,
                media_type=MediaType.MOVIE
            )

            if not p115_results:
                logger.info(f"未找到电影 {mediainfo.title} 的 115 网盘资源")
                return transferred_count

            logger.info(f"找到 {len(p115_results)} 个 115 网盘资源")

            # 创建订阅过滤条件（exclude/filter 是硬拒绝：命中即丢弃）
            subscribe_filter = build_subscribe_filter(
                subscribe,
                self._frame_rate_pattern,
                self._bit_depth_pattern,
                self._vivid_pattern,
                self._hq_pattern,
                strict=not is_best_version,
            )
            if subscribe_filter.has_filters():
                mode_text = "洗版模式" if is_best_version else "严格模式"
                logger.info(f"电影 {subscribe.name} 过滤条件({mode_text}) - 质量: {subscribe.quality}, 分辨率: {subscribe.resolution}, 特效: {subscribe.effect}")

            # 遍历搜索结果，尝试找到并转存电影
            movie_transferred = False
            for resource in p115_results:
                if movie_transferred:
                    break

                share_url = resource.get("url", "")
                resource_title = resource.get("title", "")

                if not share_url:
                    continue

                logger.info(f"检查分享：{resource_title} - {share_url}")

                try:
                    # 先检查分享链接是否有效
                    share_status = self._p115_manager.check_share_status(share_url)
                    if not share_status.is_valid:
                        logger.warning(f"分享链接无效：{share_url}，原因：{share_status.status_text}")
                        continue

                    share_files = self._p115_manager.list_share_files(share_url)
                    if not share_files:
                        logger.info(f"分享链接无内容：{share_url}")
                        continue

                    # 匹配电影文件
                    matched_file = FileMatcher.match_movie_file(
                        share_files, mediainfo.title,
                        subscribe_filter=subscribe_filter
                    )

                    if matched_file:
                        file_name = matched_file.get('name', '')
                        logger.info(f"找到匹配文件：{file_name}")

                        # 计算当前文件的过滤分数和是否完美匹配
                        _, current_score = subscribe_filter.match(file_name) if subscribe_filter.has_filters() else (True, 0)
                        is_perfect = subscribe_filter.is_perfect_match(file_name) if subscribe_filter.has_filters() else True

                        # 洗版模式下检查是否需要升级资源
                        if is_best_version and movie_history_score >= 0:
                            if current_score <= movie_history_score:
                                logger.info(f"电影 {mediainfo.title} 已有分数 {movie_history_score}，当前 {current_score}，跳过")
                                continue
                            else:
                                logger.info(f"电影 {mediainfo.title} 洗版：旧分数 {movie_history_score} -> 新分数 {current_score}")

                        # 构建转存路径
                        save_dir = f"{self._movie_save_path}/{mediainfo.title} ({mediainfo.year})" if mediainfo.year else f"{self._movie_save_path}/{mediainfo.title}"
                        logger.info(f"转存目标路径: {save_dir}")

                        # 执行转存
                        success = self._p115_manager.transfer_file(
                            share_url=share_url,
                            file_id=matched_file.get("id"),
                            save_path=save_dir
                        )

                        # 记录历史
                        history_item = {
                            "title": mediainfo.title,
                            "year": mediainfo.year,
                            "type": "电影",
                            "status": "成功" if success else "失败",
                            "share_url": share_url,
                            "file_name": file_name,
                            "filter_score": current_score,
                            "perfect_match": is_perfect,
                            "time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                        }
                        history.append(history_item)

                        if success:
                            transferred_count += 1
                            movie_transferred = True
                            movie_history_score = current_score
                            score_info = f"(分数:{current_score}, 完美匹配:{is_perfect})" if subscribe_filter.has_filters() else ""
                            logger.info(f"成功转存电影：{mediainfo.title} {score_info}")

                            # 收集转存详情用于通知
                            transfer_details.append({
                                "type": "电影",
                                "title": mediainfo.title,
                                "year": mediainfo.year,
                                "image": mediainfo.get_poster_image(),
                                "file_name": file_name
                            })

                            # 添加下载历史记录
                            try:
                                DownloadHistoryOper().add(
                                    path=save_dir,
                                    type=mediainfo.type.value,
                                    title=mediainfo.title,
                                    year=mediainfo.year,
                                    tmdbid=mediainfo.tmdb_id,
                                    imdbid=mediainfo.imdb_id,
                                    tvdbid=mediainfo.tvdb_id,
                                    doubanid=mediainfo.douban_id,
                                    image=mediainfo.get_poster_image(),
                                    downloader="115网盘",
                                    download_hash=matched_file.get("id"),
                                    torrent_name=resource_title,
                                    torrent_description=file_name,
                                    torrent_site="115网盘",
                                    username="P115CloudSub",
                                    date=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                                    note={"source": f"Subscribe|{subscribe.name}", "share_url": share_url}
                                )
                                logger.debug(f"已记录电影 {mediainfo.title} 下载历史")
                            except Exception as e:
                                logger.warning(f"记录下载历史失败：{e}")

                            # 电影转存成功后完成订阅
                            self._subscribe_handler.check_and_finish_subscribe(
                                subscribe=subscribe,
                                mediainfo=mediainfo,
                                success_episodes=[1]
                            )
                        else:
                            logger.error(f"转存失败：{mediainfo.title}")

                except Exception as e:
                    logger.error(f"处理分享链接出错：{share_url}, 错误：{str(e)}")
                    continue

        except Exception as e:
            logger.error(f"处理电影订阅 {subscribe.name} 出错：{str(e)}")

        return transferred_count

    def process_tv_subscribe(
        self,
        subscribe,
        history: List[dict],
        transfer_details: List[Dict[str, Any]],
        transferred_count: int,
        exclude_ids: Set[int]
    ) -> int:
        """
        处理单个电视剧订阅

        :param subscribe: 订阅对象
        :param history: 历史记录列表
        :param transfer_details: 转存详情列表
        :param transferred_count: 当前已转存数量
        :param exclude_ids: 排除的订阅ID集合
        :return: 更新后的转存数量
        """
        try:
            # 洗版模式派发到独立转存逻辑
            if bool(subscribe.best_version):
                return self._upgrade_handler.process_tv_subscribe_upgrade(
                    subscribe=subscribe,
                    history=history,
                    transfer_details=transfer_details,
                    transferred_count=transferred_count,
                    exclude_ids=exclude_ids
                )

            logger.info(f"订阅信息：{subscribe.name}，开始集数：{subscribe.start_episode}, 总集数：{subscribe.total_episode}, 缺失集数：{subscribe.lack_episode}")
            logger.info(f"处理订阅：{subscribe.name} (S{subscribe.season or 1})")

            # 早期检查：如果订阅显示没有缺失集数，跳过处理
            if subscribe.lack_episode == 0:
                logger.info(f"{subscribe.name} S{subscribe.season or 1} 订阅显示媒体库已完整(lack_episode=0)，跳过")
                return transferred_count

            # 生成元数据
            meta = MetaInfo(subscribe.name)
            meta.year = subscribe.year
            meta.begin_season = subscribe.season or 1
            meta.type = MediaType.TV

            # 识别媒体信息
            mediainfo: MediaInfo = self._chain.recognize_media(
                meta=meta,
                mtype=MediaType.TV,
                tmdbid=subscribe.tmdbid,
                doubanid=subscribe.doubanid,
                cache=True
            )

            if not mediainfo:
                logger.warn(f"无法识别媒体信息：{subscribe.name}")
                return transferred_count

            # 构造总集数信息
            totals = {}
            if subscribe.season and subscribe.total_episode:
                totals = {subscribe.season: subscribe.total_episode}

            # 获取缺失剧集
            downloadchain = DownloadChain()
            exist_flag, no_exists = downloadchain.get_no_exists_info(
                meta=meta,
                mediainfo=mediainfo,
                totals=totals
            )

            if exist_flag:
                logger.info(f"{mediainfo.title_year} S{meta.begin_season} 媒体库中已完整存在")
                # 媒体库已完整，调用完成订阅逻辑
                total_ep = subscribe.total_episode or 0
                start_ep = subscribe.start_episode or 1
                if total_ep > 0:
                    all_episodes = list(range(start_ep, total_ep + 1))
                    self._subscribe_handler.check_and_finish_subscribe(
                        subscribe=subscribe,
                        mediainfo=mediainfo,
                        success_episodes=all_episodes
                    )
                elif subscribe.lack_episode != 0:
                    SubscribeOper().update(subscribe.id, {"lack_episode": 0})
                return transferred_count

            # 获取缺失的集数列表
            season = meta.begin_season or 1
            missing_episodes = []
            mediakey = mediainfo.tmdb_id or mediainfo.douban_id

            if no_exists and mediakey:
                season_info = no_exists.get(mediakey, {})
                not_exist_info = season_info.get(season)
                if not_exist_info:
                    missing_episodes = not_exist_info.episodes or []
                    if not missing_episodes and not_exist_info.total_episode:
                        start_ep = not_exist_info.start_episode or 1
                        missing_episodes = list(range(start_ep, not_exist_info.total_episode + 1))

            if not missing_episodes:
                logger.info(f"{mediainfo.title_year} S{season} 没有缺失剧集信息")
                return transferred_count

            # 过滤掉小于开始集数的剧集
            if subscribe.start_episode:
                original_count = len(missing_episodes)
                missing_episodes = [ep for ep in missing_episodes if ep >= subscribe.start_episode]
                if len(missing_episodes) < original_count:
                    logger.info(f"根据订阅设置，过滤掉小于 {subscribe.start_episode} 的剧集")

            # 普通追更（非洗版）：从历史记录中排除已成功转存的集数
            transferred_episodes = set()
            for h in history:
                if (h.get("title") == mediainfo.title
                        and h.get("season") == season
                        and h.get("status") == "成功"):
                    transferred_episodes.add(h.get("episode"))

            # 构建转存路径（标题 + 年份，格式如 "权力的游戏 (2011)"）
            show_folder = f"{mediainfo.title} ({mediainfo.year})" if mediainfo.year else mediainfo.title
            save_dir = f"{self._save_path}/{show_folder}/Season {season}"

            # 检查网盘目录中已存在的剧集
            existing_episodes_in_cloud = FileMatcher.check_existing_episodes(
                self._p115_manager, mediainfo, season, save_dir
            )

            # 合并已存在的集数
            all_existing = transferred_episodes | existing_episodes_in_cloud

            if all_existing:
                missing_episodes = [ep for ep in missing_episodes if ep not in all_existing]
                logger.info(
                    f"{mediainfo.title_year} S{season} 跳过已存在的 {len(all_existing)} 集 "
                    f"(历史记录:{len(transferred_episodes)}, 网盘:{len(existing_episodes_in_cloud)})"
                )

            if not missing_episodes:
                logger.info(f"{mediainfo.title_year} S{season} 所有缺失剧集已存在于网盘")
                # 网盘中已存在所有缺失集数，更新订阅状态
                if existing_episodes_in_cloud:
                    self._subscribe_handler.check_and_finish_subscribe(
                        subscribe=subscribe,
                        mediainfo=mediainfo,
                        success_episodes=list(existing_episodes_in_cloud)
                    )
                return transferred_count

            # 过滤掉尚未播出的剧集，避免浪费搜索资源
            if mediainfo.tmdb_id:
                try:
                    from app.chain.tmdb import TmdbChain
                    tmdb_episodes = TmdbChain().tmdb_episodes(
                        tmdbid=mediainfo.tmdb_id, season=season
                    )
                    if tmdb_episodes:
                        today = datetime.date.today().isoformat()
                        aired_episodes = set()
                        for ep in tmdb_episodes:
                            if ep.air_date and ep.air_date <= today and ep.episode_number:
                                aired_episodes.add(ep.episode_number)
                        if aired_episodes:
                            not_aired = [ep for ep in missing_episodes if ep not in aired_episodes]
                            if not_aired:
                                missing_episodes = [ep for ep in missing_episodes if ep in aired_episodes]
                                logger.info(
                                    f"{mediainfo.title_year} S{season} 跳过 {len(not_aired)} 集未播出剧集：{not_aired}"
                                )
                                if not missing_episodes:
                                    logger.info(f"{mediainfo.title_year} S{season} 所有缺失剧集均未播出，跳过")
                                    return transferred_count
                        else:
                            logger.info(f"{mediainfo.title_year} S{season} TMDB剧集播出日期数据为空，跳过播出过滤")
                    else:
                        logger.info(f"{mediainfo.title_year} S{season} TMDB未返回剧集信息，跳过播出过滤")
                except Exception as e:
                    logger.warning(f"{mediainfo.title_year} S{season} 查询TMDB剧集播出日期失败：{e}，将继续处理所有缺失剧集")

            logger.info(f"{mediainfo.title_year} S{season} 待转存剧集：{missing_episodes}")

            # 创建订阅过滤条件（exclude/filter 是硬拒绝：命中即丢弃）
            subscribe_filter = build_subscribe_filter(
                subscribe,
                self._frame_rate_pattern,
                self._bit_depth_pattern,
                self._vivid_pattern,
                self._hq_pattern,
                strict=True,
            )
            if subscribe_filter.has_filters():
                logger.info(f"{mediainfo.title} S{season} 过滤条件(严格模式) - 质量: {subscribe.quality}, 分辨率: {subscribe.resolution}, 特效: {subscribe.effect}")

            # 成功转存的集数列表
            success_episodes = []

            # 智能回退搜索：按源迭代
            enabled_sources = self._search_handler.get_enabled_sources()

            if not enabled_sources:
                logger.warning(f"没有可用的搜索源，跳过 {mediainfo.title} S{season} 的搜索")
                return transferred_count

            for source_index, source in enumerate(enabled_sources):
                if not missing_episodes:
                    logger.info(f"{mediainfo.title_year} S{season} 所有缺失剧集已转存完成，不再查询后续源")
                    break

                if transferred_count >= self._max_transfer_per_sync:
                    logger.info(f"已达单次同步上限 {self._max_transfer_per_sync}，剩余 {len(missing_episodes)} 集将在下次同步处理")
                    break

                logger.info(f"[{source.upper()}] 开始搜索 {mediainfo.title} S{season}（当前缺失: {len(missing_episodes)} 集）")

                # 搜索当前源
                p115_results = self._search_handler.search_single_source(
                    source=source,
                    mediainfo=mediainfo,
                    media_type=MediaType.TV,
                    season=season
                )

                if not p115_results:
                    remaining_sources = enabled_sources[source_index + 1:]
                    if remaining_sources:
                        logger.info(f"[{source.upper()}] 未找到资源，将尝试下一个源: {remaining_sources[0].upper()}")
                    else:
                        logger.info(f"[{source.upper()}] 未找到资源，已无更多可用源")
                    continue

                logger.info(f"[{source.upper()}] 找到 {len(p115_results)} 个 115 网盘资源")

                # 遍历搜索结果
                for resource in p115_results:
                    if transferred_count >= self._max_transfer_per_sync:
                        logger.info(f"已达单次同步上限 {self._max_transfer_per_sync}，剩余 {len(missing_episodes)} 集将在下次同步处理")
                        break

                    share_url = resource.get("url", "")
                    resource_title = resource.get("title", "")

                    if not share_url:
                        continue

                    logger.info(f"检查分享：{resource_title} - {share_url}")

                    try:
                        # 检查分享链接是否有效
                        share_status = self._p115_manager.check_share_status(share_url)
                        if not share_status.is_valid:
                            logger.warning(f"分享链接无效：{share_url}，原因：{share_status.status_text}")
                            continue

                        # 列出分享内容
                        share_files = self._p115_manager.list_share_files(
                            share_url,
                            target_season=(season if self._skip_other_season_dirs else None)
                        )
                        if not share_files:
                            logger.info(f"分享链接无内容：{share_url}")
                            continue

                        logger.info(f"分享包含 {len(share_files)} 个文件/目录")

                        # 收集该分享中所有匹配的文件
                        matched_items = []

                        for episode in missing_episodes[:]:
                            matched_file = FileMatcher.match_episode_file(
                                share_files,
                                mediainfo.title,
                                season,
                                episode,
                                subscribe_filter=subscribe_filter
                            )

                            if matched_file:
                                file_name = matched_file.get('name', '')
                                logger.info(f"找到匹配文件：{file_name} -> E{episode:02d}")

                                _, current_score = subscribe_filter.match(file_name) if subscribe_filter.has_filters() else (True, 0)
                                is_perfect = subscribe_filter.is_perfect_match(file_name) if subscribe_filter.has_filters() else True

                                matched_items.append({
                                    "file": matched_file,
                                    "episode": episode,
                                    "score": current_score,
                                    "is_perfect": is_perfect
                                })

                        if not matched_items:
                            logger.info(f"该分享未匹配到 S{season} 的任何缺失剧集，可能是季数不匹配或文件名无法识别")
                            continue

                        # 检查转存配额限制
                        remaining_quota = self._max_transfer_per_sync - transferred_count
                        if len(matched_items) > remaining_quota:
                            logger.info(f"匹配 {len(matched_items)} 集，但受配额限制仅转存 {remaining_quota} 集")
                            matched_items = matched_items[:remaining_quota]

                        # 批量转存
                        file_ids = [item["file"]["id"] for item in matched_items]
                        logger.info(f"准备批量转存 {len(file_ids)} 个文件到: {save_dir}")

                        success_ids, failed_ids = self._p115_manager.transfer_files_batch(
                            share_url=share_url,
                            file_ids=file_ids,
                            save_path=save_dir,
                            batch_size=self._batch_size
                        )

                        success_id_set = set(success_ids)
                        batch_success_episodes = []

                        # 处理结果
                        for item in matched_items:
                            file_id = item["file"]["id"]
                            episode = item["episode"]
                            file_name = item["file"]["name"]
                            current_score = item["score"]
                            is_perfect = item["is_perfect"]
                            success = file_id in success_id_set

                            history_item = {
                                "title": mediainfo.title,
                                "season": season,
                                "episode": episode,
                                "type": "电视剧",
                                "status": "成功" if success else "失败",
                                "share_url": share_url,
                                "file_name": file_name,
                                "filter_score": current_score,
                                "perfect_match": is_perfect,
                                "time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                            }
                            history.append(history_item)

                            if success:
                                transferred_count += 1

                                if episode in missing_episodes:
                                    missing_episodes.remove(episode)

                                success_episodes.append(episode)

                                score_info = f"(分数:{current_score}, 完美匹配:{is_perfect})" if subscribe_filter.has_filters() else ""
                                logger.info(f"成功转存：{mediainfo.title} S{season:02d}E{episode:02d} {score_info}")

                                # 收集转存详情
                                existing_detail = next(
                                    (d for d in transfer_details
                                     if d.get("title") == mediainfo.title and d.get("season") == season),
                                    None
                                )
                                if existing_detail:
                                    existing_detail["episodes"].append(episode)
                                else:
                                    transfer_details.append({
                                        "type": "电视剧",
                                        "title": mediainfo.title,
                                        "year": mediainfo.year,
                                        "season": season,
                                        "episodes": [episode],
                                        "image": mediainfo.get_poster_image()
                                    })

                                batch_success_episodes.append(episode)
                            else:
                                logger.error(f"转存失败：{mediainfo.title} S{season:02d}E{episode:02d}")

                        # 记录下载历史
                        if batch_success_episodes:
                            try:
                                episodes_str = StringUtils.format_ep(batch_success_episodes)
                                DownloadHistoryOper().add(
                                    path=save_dir,
                                    type=mediainfo.type.value,
                                    title=mediainfo.title,
                                    year=mediainfo.year,
                                    tmdbid=mediainfo.tmdb_id,
                                    imdbid=mediainfo.imdb_id,
                                    tvdbid=mediainfo.tvdb_id,
                                    doubanid=mediainfo.douban_id,
                                    seasons=f"S{season:02d}",
                                    episodes=episodes_str,
                                    image=mediainfo.get_poster_image(),
                                    downloader="115网盘",
                                    download_hash=share_url,
                                    torrent_name=resource_title,
                                    torrent_site="115网盘",
                                    username="P115CloudSub",
                                    date=datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                                    note={"source": f"Subscribe|{subscribe.name}", "share_url": share_url}
                                )
                                logger.debug(f"已记录 {mediainfo.title} S{season:02d} {episodes_str} 下载历史")
                            except Exception as e:
                                logger.warning(f"记录下载历史失败：{e}")

                        if not missing_episodes:
                            break

                    except Exception as e:
                        logger.error(f"处理分享链接出错：{share_url}, 错误：{str(e)}")
                        continue

                # 当前源处理完成
                if missing_episodes:
                    remaining_sources = enabled_sources[source_index + 1:]
                    if remaining_sources:
                        logger.info(f"[{source.upper()}] 处理完成，仍有 {len(missing_episodes)} 集缺失，继续查询下一个源: {remaining_sources[0].upper()}")
                    else:
                        logger.info(f"[{source.upper()}] 处理完成，仍有 {len(missing_episodes)} 集缺失，已无更多可用源")

            # 更新订阅状态
            # 将网盘已存在的集数和本次成功转存的集数合并
            all_success_episodes = list(set(success_episodes) | existing_episodes_in_cloud)
            if all_success_episodes:
                self._subscribe_handler.check_and_finish_subscribe(
                    subscribe=subscribe,
                    mediainfo=mediainfo,
                    success_episodes=all_success_episodes
                )

        except Exception as e:
            logger.error(f"处理订阅 {subscribe.name} 出错：{str(e)}")

        return transferred_count

    # ==================== 委托方法（洗版 / 守护） ====================

    def auto_upgrade_scan(self, source: str) -> None:
        """自动洗版扫描（委托 UpgradeHandler）"""
        self._upgrade_handler.auto_upgrade_scan(source)

    def process_expired_deletions(self) -> None:
        """处理到期的延迟删除任务（委托 UpgradeHandler）"""
        self._upgrade_handler.process_expired_deletions()

    def self_heal_cleanup(self) -> None:
        """episode_priority 自愈清理（委托 UpgradeHandler）"""
        self._upgrade_handler.self_heal_cleanup()

    def guardian_check(self, all_subs) -> int:
        """集数守护 & 日历修复（委托 GuardianHandler）"""
        return self._guardian_handler.guardian_check(all_subs)

    def send_transfer_notification(self, transfer_details: List[Dict[str, Any]], total_count: int) -> None:
        """发送转存完成通知（委托 GuardianHandler）"""
        self._guardian_handler.send_transfer_notification(transfer_details, total_count)
