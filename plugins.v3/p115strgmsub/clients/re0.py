"""
RE0 OpenAPI 客户端
基于官方 OpenAPI 文档适配：应用 Secret (X-API-Key) + OAuth 用户 Access Token (Bearer) 双层认证

RE0（re0.me）与 HDHive 属同一套 HDHive 内核，接口路径、认证头、错误码完全一致，
差异只有三处（均已在本模块处理）：
  1. 站点域名 https://re0.me
  2. 授权页的 state 参数为必填（缺失时返回 STATE_REQUIRED）
  3. 限流返回 429 时必须按 Retry-After 退避

注意：解锁接口返回的 full_url 使用 ?pwd= 作为提取码参数，而 p115client 的
share_extract_payload 只识别 ?password=，直接透传会丢失提取码导致分享被判定为空，
因此统一由 build_share_url 用响应中分开给出的 url + access_code 重新拼装链接。
"""
import json
import re
import secrets
import time
import urllib.parse
from typing import Any, Callable, Dict, Optional

import requests

from app.log import logger


class RE0OpenAPIError(Exception):
    """RE0 OpenAPI 错误"""

    def __init__(self, code: str, message: str, description: str = "", status: int = 0,
                 retry_after: int = 0):
        super().__init__(description or message or code)
        self.code = code
        self.message = message
        self.description = description
        self.status = status
        # 仅限流（429）时非零：服务端建议的等待秒数，调用方据此跳过本轮
        self.retry_after = retry_after


class RE0OpenAPIClient:
    """
    RE0 OpenAPI 客户端

    认证模型:
    - 应用 Secret: 所有 /api/open/* 和 OAuth 接口都放在 X-API-Key 请求头
    - 用户 Access Token: 业务接口（资源查询/解锁/签到等）附加 Authorization: Bearer
    - Access Token 过期时自动用 Refresh Token 刷新，并通过回调持久化新 Token
    """

    DEFAULT_BASE_URL = "https://re0.me"
    DEFAULT_SCOPE = "query unlock"

    # 115 分享链接中的分享码，兼容 115.com / 115cdn.com / share.115.com 三种域名
    _SHARE_CODE_RE = re.compile(
        r"https?://(?:share\.)?115(?:cdn)?\.com/(?:s/)?([A-Za-z0-9]+)",
        re.IGNORECASE,
    )

    def __init__(
        self,
        app_secret: str,
        client_id: str = "",
        access_token: str = "",
        refresh_token: str = "",
        token_expires_at: float = 0,
        base_url: str = DEFAULT_BASE_URL,
        proxy: Any = None,
        timeout: int = 30,
        on_token_update: Optional[Callable[[Dict[str, Any]], None]] = None,
    ):
        """
        :param app_secret: OpenAPI 应用 Secret（X-API-Key）
        :param client_id: 应用公开 Client ID（用于生成授权链接）
        :param access_token: 用户 Access Token
        :param refresh_token: 用户 Refresh Token
        :param token_expires_at: Access Token 过期时间戳（秒），0 表示未知
        :param base_url: RE0 站点地址
        :param proxy: 代理配置（字符串或 requests 格式字典）
        :param timeout: 请求超时秒数
        :param on_token_update: Token 刷新后的持久化回调，参数为
                                {"access_token", "refresh_token", "token_expires_at"}
        """
        self.app_secret = (app_secret or "").strip()
        self.client_id = (client_id or "").strip()
        self.access_token = (access_token or "").strip()
        self.refresh_token = (refresh_token or "").strip()
        self.token_expires_at = float(token_expires_at or 0)
        self.base_url = (base_url or self.DEFAULT_BASE_URL).rstrip("/")
        self.timeout = timeout
        self.on_token_update = on_token_update
        if isinstance(proxy, dict):
            self._proxies = proxy
        elif proxy:
            self._proxies = {"http": proxy, "https": proxy}
        else:
            self._proxies = None

    # ------------------ 状态 ------------------

    @property
    def is_ready(self) -> bool:
        """应用 Secret 和用户 Token 均已配置，可调用业务接口"""
        return bool(self.app_secret and self.access_token)

    # ------------------ OAuth ------------------

    def build_authorize_url(self, redirect_uri: str, scope: str = "", state: str = "") -> str:
        """
        生成用户授权页 URL

        RE0 的授权页要求 state 必填（缺失会阻止授权并返回 STATE_REQUIRED），
        因此调用方未提供时总是生成随机 state。
        """
        params = {
            "client_id": self.client_id,
            "redirect_uri": redirect_uri,
            "scope": scope or self.DEFAULT_SCOPE,
            "state": (state or "").strip() or secrets.token_hex(16),
        }
        return f"{self.base_url}/openapi/authorize?{urllib.parse.urlencode(params)}"

    def exchange_code(self, code: str, redirect_uri: str) -> Dict[str, Any]:
        """
        授权码换取用户 Token
        :param code: 一次性授权码
        :param redirect_uri: 必须与发起授权时的回调地址完全一致
        :return: Token 数据（access_token/refresh_token/expires_in 等）
        """
        data = self._request_public(
            "POST",
            "/api/public/openapi/oauth/token",
            {
                "grant_type": "authorization_code",
                "code": (code or "").strip(),
                "redirect_uri": (redirect_uri or "").strip(),
            },
        )
        self._apply_token_set(data)
        return data

    def refresh_access_token(self) -> Dict[str, Any]:
        """
        使用 Refresh Token 刷新用户 Token
        刷新失败返回 OPENAPI_REAUTH_REQUIRED 时需要重新发起授权
        """
        if not self.refresh_token:
            raise RE0OpenAPIError("OPENAPI_REAUTH_REQUIRED", "缺少 Refresh Token，请重新授权")
        data = self._request_public(
            "POST",
            "/api/public/openapi/oauth/refresh",
            {"refresh_token": self.refresh_token},
        )
        self._apply_token_set(data)
        logger.info("RE0 OpenAPI: 用户 Access Token 刷新成功")
        return data

    def _apply_token_set(self, data: Dict[str, Any]):
        """保存 Token 并触发持久化回调"""
        if not isinstance(data, dict):
            return
        self.access_token = str(data.get("access_token", "")).strip()
        self.refresh_token = str(data.get("refresh_token", "")).strip()
        expires_in = int(data.get("expires_in", 0) or 0)
        self.token_expires_at = time.time() + expires_in if expires_in else 0
        if self.on_token_update:
            try:
                self.on_token_update({
                    "access_token": self.access_token,
                    "refresh_token": self.refresh_token,
                    "token_expires_at": self.token_expires_at,
                })
            except Exception as e:
                logger.error(f"RE0 OpenAPI: Token 持久化回调失败: {e}")

    # ------------------ 业务接口 ------------------

    def ping(self) -> Dict[str, Any]:
        """验证应用 Secret（仅需 X-API-Key）"""
        return self._request("GET", "/api/open/ping", with_user_token=False)

    def get_me(self) -> Dict[str, Any]:
        """获取当前授权用户基础信息（用户名/等级/积分/今日是否已签到）"""
        return self._request("GET", "/api/open/me")

    def query_resources(self, media_type: str, tmdb_id: Any) -> Dict[str, Any]:
        """
        根据 TMDB ID 查询资源列表
        :param media_type: movie 或 tv
        """
        path = "/api/open/resources/{}/{}".format(
            urllib.parse.quote(str(media_type), safe=""),
            urllib.parse.quote(str(tmdb_id), safe=""),
        )
        return self._request("GET", path)

    def unlock_resource(self, slug: str) -> Dict[str, Any]:
        """
        解锁单个资源并获取分享链接

        :return: 成功时返回 data 部分，并额外附带规范化后的 "share_url" 键；
                 其余情况返回空字典
        """
        data = self._request("POST", "/api/open/resources/unlock", body={"slug": slug})
        if not isinstance(data, dict) or not data.get("success"):
            logger.error(f"RE0 OpenAPI: 解锁失败，返回数据异常或非成功: {data}")
            return {}
        payload = data.get("data") or {}
        if not isinstance(payload, dict):
            return {}
        payload["share_url"] = self.build_share_url(payload.get("url", ""), payload.get("access_code", ""))
        return payload

    def checkin(self, is_gambler: bool = False) -> Dict[str, Any]:
        """
        每日签到（需要 write scope）

        :param is_gambler: True 走「赌狗签到」（高波动积分），False 走普通签到
        :return: {"checked_in": bool, "message": str, "points": int}
                 当天已签到时 checked_in=False 且 points=0
        """
        data = self._request("POST", "/api/open/checkin", body={"is_gambler": bool(is_gambler)})
        return data.get("data") if isinstance(data, dict) and isinstance(data.get("data"), dict) else {}

    # ------------------ 分享链接规范化 ------------------

    @classmethod
    def build_share_url(cls, url: str, access_code: str = "") -> str:
        """
        把站点给出的 115 分享链接规范成插件通用的 https://115.com/s/{code}?password={pwd}

        站点 full_url 用 ?pwd= 携带提取码，p115client 只识别 ?password=，透传会丢提取码。
        非 115 链接无法规范化，原样返回交由上层处理。
        """
        if not url:
            return ""
        match = cls._SHARE_CODE_RE.search(url)
        if not match:
            return url
        share_code = match.group(1)
        code = (access_code or "").strip()
        if code:
            return f"https://115.com/s/{share_code}?password={urllib.parse.quote(code)}"
        return f"https://115.com/s/{share_code}"

    # ------------------ 请求 ------------------

    def _request_public(self, method: str, path: str, body: Optional[Dict] = None) -> Dict[str, Any]:
        """调用 OAuth 公共接口（仅应用 Secret，不带用户 Token），返回 data 部分"""
        headers = {
            "X-API-Key": self.app_secret,
            "Accept": "application/json",
        }
        data = self._do_request(method, path, headers, body)
        if isinstance(data, dict) and "data" in data:
            return data.get("data") or {}
        return data

    def _request(
        self,
        method: str,
        path: str,
        body: Optional[Dict] = None,
        with_user_token: bool = True,
        _retry: bool = True,
    ) -> Dict[str, Any]:
        """
        调用业务接口，返回完整响应 JSON（含 success/data/message）
        Access Token 过期时自动刷新并重试一次
        """
        if not self.app_secret:
            raise RE0OpenAPIError("MISSING_API_KEY", "未配置应用 Secret")

        if with_user_token:
            if not self.access_token:
                raise RE0OpenAPIError("OPENAPI_USER_REQUIRED", "未完成用户授权，缺少 Access Token")
            # 已知过期时间则提前刷新，避免无谓的 401 往返
            if self.refresh_token and self.token_expires_at and time.time() > self.token_expires_at - 60:
                try:
                    self.refresh_access_token()
                except RE0OpenAPIError as e:
                    logger.warning(f"RE0 OpenAPI: 预刷新 Token 失败（{e.code}），继续尝试当前 Token")

        headers = {
            "X-API-Key": self.app_secret,
            "Accept": "application/json",
        }
        if with_user_token:
            headers["Authorization"] = f"Bearer {self.access_token}"

        try:
            return self._do_request(method, path, headers, body)
        except RE0OpenAPIError as exc:
            if _retry and with_user_token and exc.code == "OPENAPI_REFRESH_REQUIRED" and self.refresh_token:
                self.refresh_access_token()
                return self._request(method, path, body, with_user_token, _retry=False)
            raise

    def _do_request(self, method: str, path: str, headers: Dict, body: Optional[Dict]) -> Dict[str, Any]:
        url = self.base_url + path
        resp = requests.request(
            method=method,
            url=url,
            headers=headers,
            json=body if body is not None else None,
            proxies=self._proxies,
            timeout=self.timeout,
        )
        try:
            data = resp.json()
        except (json.JSONDecodeError, ValueError):
            self._raise_for_status(resp, None)
            raise RE0OpenAPIError(str(resp.status_code), f"响应解析失败 (HTTP {resp.status_code})",
                                     resp.text[:200], resp.status_code)
        self._raise_for_status(resp, data)
        return data

    @staticmethod
    def _raise_for_status(resp: requests.Response, data: Any) -> None:
        """HTTP >= 400 时抛出对应的 RE0OpenAPIError，429 额外带上建议等待秒数"""
        if resp.status_code < 400:
            return
        body = data if isinstance(data, dict) else {}
        retry_after = 0
        if resp.status_code == 429:
            raw = resp.headers.get("Retry-After") or body.get("retry_after_seconds") or 0
            try:
                retry_after = max(0, int(raw))
            except (TypeError, ValueError):
                # Retry-After 也可能是 HTTP 日期字符串，解析不了就按未知处理
                retry_after = 0
        raise RE0OpenAPIError(
            str(body.get("code", resp.status_code)),
            str(body.get("message", "")),
            str(body.get("description", "")),
            resp.status_code,
            retry_after,
        )
