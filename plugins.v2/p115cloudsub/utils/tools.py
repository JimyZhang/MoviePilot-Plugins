"""
工具函数模块
包含不涉及业务逻辑的通用工具函数
"""
import base64
import datetime
import json
from typing import Optional, List, Dict


def decode_jwt_payload(token: str) -> Optional[dict]:
    """
    解码 JWT token 的 payload 部分（不验证签名）

    :param token: JWT token
    :return: payload 字典，解码失败返回 None
    """
    if not token:
        return None

    from app.log import logger
    try:
        # JWT 格式: header.payload.signature
        parts = token.split('.')
        if len(parts) != 3:
            return None

        # 解码 payload（第二部分）
        payload = parts[1]
        # 补齐 base64 padding
        padding = 4 - len(payload) % 4
        if padding != 4:
            payload += '=' * padding

        decoded = base64.urlsafe_b64decode(payload)
        return json.loads(decoded)
    except Exception as e:
        logger.debug(f"解码 JWT 失败: {e}")
        return None


def get_jwt_token_info(token: str) -> Optional[dict]:
    """
    获取 JWT token 的信息（过期时间等）

    :param token: JWT token 字符串
    :return: token 信息字典，包含 exp, exp_time, time_left, is_expired, user_id
    """
    decoded = decode_jwt_payload(token)
    if not decoded:
        return None

    exp = decoded.get('exp')
    if not exp:
        return None

    exp_time = datetime.datetime.fromtimestamp(exp)
    now = datetime.datetime.now()
    time_left = (exp_time - now).total_seconds()

    return {
        'exp': exp,
        'exp_time': exp_time,
        'time_left': time_left,
        'is_expired': time_left <= 0,
        'user_id': decoded.get('sub')
    }


def convert_nullbr_to_pansou_format(nullbr_resources: List[Dict]) -> List[Dict]:
    """
    将 Nullbr 资源格式转换为统一的资源格式

    Nullbr 格式: {"title": "...", "share_link": "...", "size": "...", "resolution": "...", "season_list": [...]}
    统一格式: {"url": "...", "title": "...", "update_time": ""}

    :param nullbr_resources: Nullbr 返回的资源列表
    :return: 统一格式的资源列表
    """
    converted = []
    for resource in nullbr_resources:
        converted.append({
            "url": resource.get("share_link", ""),
            "title": resource.get("title", ""),
            "update_time": ""  # Nullbr 没有更新时间字段
        })
    return converted
