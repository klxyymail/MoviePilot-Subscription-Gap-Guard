"""插件自动更新核心：从 GitHub 仓库读取最新版本号，必要时调用宿主 API 自更新。

本模块只使用标准库，不依赖 MoviePilot 运行时，便于单元测试。设计要点：

* 版本来源为插件仓库的 package.v3.json，键为插件 ID；
* 版本比较使用三段式数字，忽略前导 v 与非数字后缀；
* 动作通过 MoviePilot 宿主自带的 ``/api/v1/plugin/install/<id>`` 端点完成，
  该端点会强制从仓库重新安装插件；
* 本模块不保存任何站点地址、令牌或密钥，宿主地址与令牌由调用方在运行时传入。
"""

from __future__ import annotations

import re
from typing import Any, Dict, Optional, Tuple

DEFAULT_REPO_URL = "https://github.com/klxyymail/MoviePilot-plugin"
VERSION_RE = re.compile(r"^v?(\d+)\.(\d+)(?:\.(\d+))?")


def parse_version(value: Any) -> Tuple[int, int, int]:
    """把版本文本解析为数字三元组，无法解析时返回 (0, 0, 0)。"""
    match = VERSION_RE.match(str(value or "").strip())
    if not match:
        return (0, 0, 0)
    return (
        int(match.group(1) or 0),
        int(match.group(2) or 0),
        int(match.group(3) or 0),
    )


def is_newer(remote: Any, local: Any) -> bool:
    """判断远端版本是否高于本地版本。"""
    return parse_version(remote) > parse_version(local)


def _repo_to_raw(repo_url: str) -> str:
    """把 GitHub 仓库地址转换为 package.v3.json 的 raw 地址。"""
    url = str(repo_url or DEFAULT_REPO_URL).strip().rstrip("/")
    if "github.com/" not in url:
        return url
    path = url.split("github.com/", 1)[1].strip("/")
    parts = path.split("/")
    if len(parts) < 2:
        return url
    owner, repo = parts[0], parts[1]
    return f"https://raw.githubusercontent.com/{owner}/{repo}/main/package.v3.json"


def _http_get(url: str, headers: Optional[Dict[str, str]] = None, timeout: int = 20) -> str:
    """发起 GET 请求并返回文本。"""
    from urllib.request import Request, urlopen

    request = Request(url, headers=headers or {"User-Agent": "MoviePilot-AutoUpdate"})
    with urlopen(request, timeout=timeout) as response:
        return response.read().decode("utf-8", errors="replace")


def fetch_remote_version(plugin_id: str, repo_url: str, timeout: int = 20) -> Tuple[Optional[str], str]:
    """读取仓库索引中指定插件的最新版本号。

    :return: (版本号, 错误信息)；成功时错误信息为空
    """
    try:
        text = _http_get(_repo_to_raw(repo_url), timeout=timeout)
    except Exception as error:  # noqa: BLE001
        return None, f"读取仓库索引失败：{error}"
    try:
        import json

        data = json.loads(text)
    except Exception as error:  # noqa: BLE001
        return None, f"解析仓库索引失败：{error}"
    if not isinstance(data, dict):
        return None, "仓库索引格式不正确"
    entry = data.get(plugin_id)
    if not isinstance(entry, dict):
        return None, f"仓库索引中未找到插件 {plugin_id}"
    version = str(entry.get("version") or "").strip()
    if not version:
        return None, f"插件 {plugin_id} 未声明版本"
    return version, ""


def trigger_install(
    plugin_id: str,
    repo_url: str,
    mp_domain: str,
    api_token: str,
    timeout: int = 120,
) -> Tuple[bool, str]:
    """调用宿主插件安装端点，强制从仓库重装指定插件。"""
    from urllib.parse import quote, urljoin

    base = str(mp_domain or "").strip().rstrip("/")
    if not base:
        return False, "宿主地址为空，无法执行更新"
    path = f"/api/v1/plugin/install/{quote(plugin_id)}?repo_url={quote(repo_url, safe='')}&force=true"
    url = urljoin(base + "/", path.lstrip("/"))
    try:
        text = _http_get(
            url,
            headers={"X-API-Key": api_token, "User-Agent": "MoviePilot-AutoUpdate"},
            timeout=timeout,
        )
    except Exception as error:  # noqa: BLE001
        return False, f"调用宿主更新接口失败：{error}"
    try:
        import json

        data = json.loads(text)
    except Exception:  # noqa: BLE001
        return False, f"宿主更新接口返回异常：{text[:200]}"
    if isinstance(data, dict):
        if data.get("success"):
            return True, str(data.get("message") or "更新成功")
        return False, str(data.get("message") or "宿主返回更新失败")
    return False, "宿主更新接口返回格式不正确"


def check_and_update(
    plugin_id: str,
    current_version: str,
    repo_url: str,
    mp_domain: str,
    api_token: str,
    logger: Any,
    tag: str = "[自动更新] ",
) -> Dict[str, Any]:
    """执行一次自动更新检查；仅在远端版本更高时触发安装。"""
    result: Dict[str, Any] = {
        "checked": True,
        "remote": "",
        "local": str(current_version),
        "updated": False,
        "message": "",
    }
    remote, error = fetch_remote_version(plugin_id, repo_url)
    if error:
        result["message"] = error
        logger.warning(f"{tag}{error}")
        return result
    result["remote"] = str(remote)
    if not is_newer(remote, current_version):
        result["message"] = "已是最新版本"
        logger.info(f"{tag}当前 {current_version}，仓库 {remote}，无需更新")
        return result
    ok, message = trigger_install(plugin_id, repo_url, mp_domain, api_token)
    result["updated"] = bool(ok)
    result["message"] = message
    if ok:
        logger.info(f"{tag}已从 {current_version} 触发更新至 {remote}：{message}")
    else:
        logger.error(f"{tag}更新失败：{message}")
    return result
