"""
Emby 标签清理（EmbyTagCleaner）

一键清除 Emby 所有媒体项目的 Tags 标签。

安全设计：
- 必须启用插件；
- 必须在设置中打开「允许清除」才会执行真正的清除；
- 详情页支持先预览、再确认清除；
- 清除按「读取完整 item → 仅把 Tags / TagItems 置空 → POST 回写 → 回读校验」执行；
- 默认不刷新 Emby 项目，避免 Emby 从 NFO 重新写回标签（需要时可在设置打开）。

说明：本插件只清除媒体项目上的 Tags，不删除 Emby 的标签字典，也不修改媒体文件。
"""
import threading
import time
from typing import Any, Dict, List, Optional, Tuple

import requests

from app.sdk.logging import logger

try:  # V3 稳定入口
    from app.sdk.services import MediaServerHelper
except ImportError:  # 兼容缺失该入口的宿主
    MediaServerHelper = None  # type: ignore

try:  # 新版宿主
    from app.sdk.plugin.base import _PluginBase
except ImportError:
    try:
        from app.sdk.plugin import _PluginBase
    except ImportError:  # 兼容旧版宿主
        from app.sdk.plugin.base import _PluginBase  # type: ignore

__all__ = ["EmbyTagCleaner"]

LOG_TAG = "Emby标签清理"
PAGE_SIZE = 500
MAX_HISTORY = 50
TIMEOUT = (5, 30)


class EmbyTagCleaner(_PluginBase):
    # 插件元信息必须写成字面量：宿主会静态解析类属性做加载校验
    plugin_name = "Emby 标签清理"
    plugin_desc = "一键清除 Emby 所有媒体项目的 Tags 标签，支持先预览再确认清除；只改 Emby 项目 Tags，不动其他元数据和媒体文件。"
    plugin_icon = "Moviepilot_A.png"
    plugin_version = "1.0.2"
    plugin_author = "gldl137"
    plugin_author_url = "https://github.com/gldl137/MoviePilot-Plugins"
    plugin_config_prefix = "embytagcleaner_"
    plugin_order = 29
    auth_level = 1

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._config: Dict[str, Any] = {}
        self._enabled = False
        self._server_name = ""
        self._user_id = ""
        self._item_types = ""
        self._allow_clear = False
        self._refresh_after_clear = False
        self._history: List[dict] = []
        self._last_result = "未执行"
        self._running = False
        self._lock = threading.Lock()

    # ---------------- 生命周期 ----------------
    def init_plugin(self, config: dict = None):
        cfg = config or {}
        self._config = dict(cfg)
        self._enabled = bool(cfg.get("enabled", False))
        self._server_name = str(cfg.get("server_name", "") or "").strip()
        self._user_id = str(cfg.get("user_id", "") or "").strip()
        self._item_types = str(cfg.get("item_types", "") or "").strip()
        self._allow_clear = bool(cfg.get("allow_clear", False))
        self._refresh_after_clear = bool(cfg.get("refresh_after_clear", False))
        try:
            hist = self.get_data("history")
            self._history = hist if isinstance(hist, list) else []
        except Exception:
            self._history = []
        self._last_result = "就绪" if self._enabled else "插件未启用"
        logger.info(
            f"{LOG_TAG}：v{self.plugin_version} 已加载"
            f"（允许清除={'开' if self._allow_clear else '关'}，自动刷新={'开' if self._refresh_after_clear else '关'}）"
        )

    def stop_service(self):
        """无后台线程；保留幂等实现供宿主调用。"""
        return None

    def get_state(self) -> bool:
        return bool(self._enabled)

    def get_command(self) -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        return []

    # ---------------- 配置表单 ----------------
    def _emby_configs(self) -> List[Dict[str, str]]:
        """列出系统已配置的 Emby 服务，供下拉选择。"""
        if MediaServerHelper is None:
            return []
        try:
            configs = MediaServerHelper().get_configs() or {}
            items: List[Dict[str, str]] = []
            for name, conf in configs.items():
                if str(getattr(conf, "type", "")).lower() != "emby":
                    continue
                value = str(name)
                items.append({"title": str(getattr(conf, "name", "") or value), "value": value})
            return items
        except Exception as err:
            logger.warning(f"{LOG_TAG}：读取 Emby 服务列表失败：{err}")
            return []

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [
                                {"component": "VSwitch", "props": {
                                    "model": "enabled", "label": "启用插件"}}
                            ]},
                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [
                                {"component": "VSelect", "props": {
                                    "model": "server_name",
                                    "label": "Emby 服务器",
                                    "hint": "留空则自动使用第一个可用的 Emby 服务。",
                                    "clearable": True,
                                    "items": self._emby_configs(),
                                }}
                            ]},
                            {"component": "VCol", "props": {"cols": 12, "md": 4}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "user_id",
                                    "label": "Emby 用户 ID（可选）",
                                    "hint": "留空自动选择第一个管理员；填写后只按该用户的可见范围处理。",
                                }}
                            ]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                                {"component": "VTextField", "props": {
                                    "model": "item_types",
                                    "label": "媒体类型过滤（可选，逗号分隔）",
                                    "hint": "如 Movie,Series,Season,Episode；留空表示处理所有类型。",
                                }}
                            ]},
                            {"component": "VCol", "props": {"cols": 12, "md": 6}, "content": [
                                {"component": "VSwitch", "props": {
                                    "model": "refresh_after_clear",
                                    "label": "清除后刷新 Emby 项目",
                                    "hint": "默认关闭。打开后可能触发 Emby 从 NFO 重新读回标签，导致标签再次出现。",
                                }}
                            ]},
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {"component": "VCol", "props": {"cols": 12}, "content": [
                                {"component": "VSwitch", "props": {
                                    "model": "allow_clear",
                                    "label": "我已了解：允许清除标签（默认关闭）",
                                    "hint": "这是不可逆操作。必须打开此开关，详情页的「确认清除全部标签」才会真正执行。",
                                }}
                            ]},
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "server_name": "",
            "user_id": "",
            "item_types": "",
            "allow_clear": False,
            "refresh_after_clear": False,
        }

    # ---------------- 详情页 ----------------
    def get_page(self) -> Optional[List[dict]]:
        rows: List[dict] = []
        for item in self._history[:30]:
            ok = bool(item.get("success", True))
            rows.append({
                "component": "tr",
                "content": [
                    {"component": "td", "props": {"width": "170px", "class": "text-no-wrap"},
                     "text": str(item.get("time", ""))},
                    {"component": "td", "text": str(item.get("server", ""))},
                    {"component": "td", "props": {"width": "80px"}, "text": str(item.get("tagged", ""))},
                    {"component": "td", "props": {"width": "80px"}, "text": str(item.get("success_count", ""))},
                    {"component": "td", "props": {"width": "80px"}, "text": str(item.get("failed", ""))},
                    {"component": "td", "content": [
                        {"component": "VChip", "props": {
                            "color": "success" if ok else "error", "size": "small"},
                         "text": "成功" if ok else "有失败"}
                    ]},
                    {"component": "td", "text": str(item.get("message", ""))},
                ],
            })
        if not rows:
            rows = [{
                "component": "tr",
                "content": [{"component": "td", "props": {"colspan": 7, "class": "text-center"},
                             "text": "暂无执行记录"}],
            }]

        return [
            {"component": "VCard", "props": {"variant": "outlined"}, "content": [
                {"component": "VCardTitle", "props": {"class": "text-subtitle-1"},
                 "text": "Emby 标签清理"},
                {"component": "VCardText",
                 "text": f"状态：{self._last_result}。当前服务器：{self._server_name or '自动选择'}；"
                         f"允许清除：{'是' if self._allow_clear else '否（需先在设置里打开）'}。"},
                {"component": "VCardText", "props": {"class": "text-caption"},
                 "text": "只清除媒体项目上的 Tags，不删除 Emby 标签字典，也不修改媒体文件。清除不可逆，建议先预览。"},
                {"component": "VCardActions", "content": [
                    {"component": "VBtn", "props": {"color": "primary", "variant": "tonal"},
                     "text": "预览带标签项目",
                     "events": {"click": {
                         "api": "plugin/EmbyTagCleaner/preview", "method": "post"}}},
                    {"component": "VBtn", "props": {"color": "error", "variant": "flat", "class": "ml-2"},
                     "text": "确认清除全部标签",
                     "events": {"click": {
                         "api": "plugin/EmbyTagCleaner/clear", "method": "post"}}},
                    {"component": "VBtn", "props": {"variant": "text", "class": "ml-2"},
                     "text": "清空执行记录",
                     "events": {"click": {
                         "api": "plugin/EmbyTagCleaner/clear_history", "method": "post"}}},
                ]},
            ]},
            {"component": "VCard", "props": {"variant": "outlined", "class": "mt-4"}, "content": [
                {"component": "VCardTitle", "props": {"class": "text-subtitle-1"}, "text": "执行记录"},
                {"component": "VCardText", "content": [{
                    "component": "VTable",
                    "props": {"density": "compact", "hover": True, "height": "500px"},
                    "content": [
                        {"component": "thead", "content": [
                            {"component": "tr", "content": [
                                {"component": "th", "text": "时间"},
                                {"component": "th", "text": "服务器"},
                                {"component": "th", "text": "带标签"},
                                {"component": "th", "text": "成功"},
                                {"component": "th", "text": "失败"},
                                {"component": "th", "text": "结果"},
                                {"component": "th", "text": "说明"},
                            ]}
                        ]},
                        {"component": "tbody", "content": rows},
                    ],
                }]},
            ]},
        ]

    # ---------------- 插件 API ----------------
    def get_api(self) -> List[Dict[str, Any]]:
        return [
            {"path": "/status", "endpoint": self.api_status, "methods": ["GET"],
             "auth": "bear", "summary": "查询运行状态"},
            {"path": "/preview", "endpoint": self.api_preview, "methods": ["POST"],
             "auth": "bear", "summary": "预览带标签的媒体项，不修改"},
            {"path": "/clear", "endpoint": self.api_clear, "methods": ["POST"],
             "auth": "bear", "summary": "清除所有媒体项 Tags"},
            {"path": "/clear_history", "endpoint": self.api_clear_history, "methods": ["POST"],
             "auth": "bear", "summary": "清空执行记录"},
        ]

    @staticmethod
    def _result(success: bool, message: str, **extra: Any) -> Dict[str, Any]:
        return {"success": success, "message": message, **extra}

    def api_status(self) -> Dict[str, Any]:
        return self._result(
            True, self._last_result,
            enabled=self._enabled,
            running=self._running,
            allow_clear=self._allow_clear,
            server=self._server_name,
            history=self._history[:30],
        )

    def api_clear_history(self) -> Dict[str, Any]:
        self._history = []
        try:
            self.save_data("history", [])
        except Exception as err:
            return self._result(False, f"清空记录失败：{err}")
        return self._result(True, "执行记录已清空")

    def api_preview(self) -> Dict[str, Any]:
        """只扫描和统计，不写 Emby。"""
        client, error = self._resolve_client()
        if not client:
            return self._result(False, error)
        user_id, error = self._resolve_user_id(client)
        if not user_id:
            return self._result(False, error)
        try:
            tagged, scanned, total, _ = self._collect_tagged_items(client, user_id)
        except Exception as err:
            logger.error(f"{LOG_TAG}：预览失败：{err}")
            return self._result(False, f"预览失败：{err}")
        sample = [
            {"id": it["Id"], "name": it["Name"], "type": it["Type"], "tags": it["Tags"]}
            for it in tagged[:20]
        ]
        message = f"扫描 {scanned}/{total} 个媒体项，发现 {len(tagged)} 个带标签（Tags/TagItems）的项目（未修改）"
        self._last_result = message
        return self._result(True, message, scanned=scanned, total=total,
                            tagged=len(tagged), sample=sample)

    def api_clear(self) -> Dict[str, Any]:
        if not self._enabled:
            return self._result(False, "插件未启用，请先在设置里启用插件")
        if not self._allow_clear:
            return self._result(False, "请先在插件设置里打开「我已了解：允许清除标签」")
        with self._lock:
            if self._running:
                return self._result(False, "已有清除任务正在执行，请稍候")
            self._running = True
        try:
            return self._clear_all_tags()
        finally:
            with self._lock:
                self._running = False

    # ---------------- Emby 客户端 ----------------
    def _resolve_client(self) -> Tuple[Optional[Dict[str, str]], str]:
        if MediaServerHelper is None:
            return None, "当前宿主未提供 app.sdk.services.MediaServerHelper"
        try:
            services = MediaServerHelper().get_services() or {}
        except Exception as err:
            return None, f"获取 Emby 服务失败：{err}"

        candidates: List[Tuple[str, Any]] = []
        for name, info in services.items():
            if str(getattr(info, "type", "")).lower() != "emby":
                continue
            instance = getattr(info, "instance", None)
            if instance is None:
                continue
            try:
                if bool(instance.is_inactive()):
                    continue
            except Exception:
                pass
            candidates.append((str(name), instance))

        if not candidates:
            return None, "没有可用的 Emby 服务，请检查系统媒体服务器配置"

        target = self._server_name.strip()
        if target:
            for name, instance in candidates:
                if name == target:
                    return self._make_client(name, instance)
            return None, f"配置的 Emby 服务「{target}」当前不可用"

        return self._make_client(candidates[0][0], candidates[0][1])

    @staticmethod
    def _make_client(name: str, instance: Any) -> Tuple[Optional[Dict[str, str]], str]:
        host = str(getattr(instance, "_host", "") or "").strip()
        api_key = str(getattr(instance, "_apikey", "") or "").strip()
        if not host or not api_key:
            return None, f"Emby 服务「{name}」缺少地址或 API Key"
        if not host.lower().startswith(("http://", "https://")):
            host = "http://" + host
        return {"name": name, "host": host.rstrip("/"), "api_key": api_key}, ""

    @staticmethod
    def _headers(client: Dict[str, str]) -> Dict[str, str]:
        return {
            "X-Emby-Token": client["api_key"],
            "Accept": "application/json",
            "Content-Type": "application/json",
        }

    def _request(self, client: Dict[str, str], method: str, path: str,
                 params: Optional[Dict[str, Any]] = None,
                 payload: Optional[Any] = None) -> Any:
        url = f"{client['host']}{path}"
        response = requests.request(
            method, url, headers=self._headers(client), params=params,
            json=payload, timeout=TIMEOUT
        )
        if response.status_code < 200 or response.status_code >= 300:
            raise RuntimeError(f"HTTP {response.status_code}: {response.text[:200]}")
        if not response.content:
            return None
        try:
            return response.json()
        except ValueError as err:
            raise RuntimeError(f"响应不是 JSON：{response.text[:200]}") from err

    def _resolve_user_id(self, client: Dict[str, str]) -> Tuple[Optional[str], str]:
        configured = self._user_id.strip()
        users = self._request(client, "GET", "/emby/Users")
        if not isinstance(users, list) or not users:
            return None, "Emby 未返回可用用户"

        if configured:
            for user in users:
                if str(user.get("Id") or "") == configured:
                    return configured, ""
            return None, f"配置的用户 ID「{configured}」不存在"

        for user in users:
            policy = user.get("Policy") or {}
            if isinstance(policy, dict) and bool(policy.get("IsAdministrator")):
                user_id = str(user.get("Id") or "")
                if user_id:
                    return user_id, ""

        user_id = str(users[0].get("Id") or "")
        if not user_id:
            return None, "Emby 返回的用户缺少 Id"
        return user_id, ""

    # ---------------- 扫描与清除 ----------------
    @staticmethod
    def _item_tag_pairs(item: dict) -> List[Dict[str, str]]:
        """提取 Emby Tags/Delete 接口需要的 NameIdPair 列表。"""
        result: List[Dict[str, str]] = []
        seen = set()

        raw_tags = item.get("Tags") or []
        if isinstance(raw_tags, list):
            for value in raw_tags:
                name = str(value).strip()
                if name and name not in seen:
                    seen.add(name)
                    result.append({"Name": name, "Id": ""})

        raw_tag_items = item.get("TagItems") or []
        if isinstance(raw_tag_items, list):
            for value in raw_tag_items:
                if isinstance(value, dict):
                    name = str(value.get("Name") or "").strip()
                    tag_id = str(value.get("Id") or "").strip()
                else:
                    name = str(value).strip()
                    tag_id = ""
                if name and name not in seen:
                    seen.add(name)
                    result.append({"Name": name, "Id": tag_id})

        return result

    @staticmethod
    def _item_tags(item: dict) -> List[str]:
        """兼容 Emby 新版：列表接口把标签放在 TagItems，Tags 可能始终为空。"""
        return [pair["Name"] for pair in EmbyTagCleaner._item_tag_pairs(item)]

    def _collect_tagged_items(self, client: Dict[str, str], user_id: str) -> Tuple[List[dict], int, int, str]:
        """分页拉取用户可见媒体项，返回带 Tags / TagItems 的项目。"""
        tagged: List[dict] = []
        seen = set()
        scanned = 0
        total = 0
        start = 0

        item_types = [t.strip() for t in self._item_types.split(",") if t.strip()]

        while True:
            params: Dict[str, Any] = {
                "Recursive": "true",
                "Fields": "Id,Name,Type,Tags",
                "StartIndex": str(start),
                "Limit": str(PAGE_SIZE),
            }
            if item_types:
                params["IncludeItemTypes"] = ",".join(item_types)

            data = self._request(client, "GET", f"/emby/Users/{user_id}/Items", params=params)
            batch = (data or {}).get("Items") or [] if isinstance(data, dict) else []
            if isinstance(data, dict):
                try:
                    total = int(data.get("TotalRecordCount") or total)
                except (TypeError, ValueError):
                    pass
            if not batch:
                break

            scanned += len(batch)
            for item in batch:
                if not isinstance(item, dict):
                    continue
                item_id = str(item.get("Id") or "")
                tags = self._item_tags(item)
                if item_id and tags and item_id not in seen:
                    seen.add(item_id)
                    tagged.append({
                        "Id": item_id,
                        "Name": str(item.get("Name") or ""),
                        "Type": str(item.get("Type") or ""),
                        "Tags": list(tags),
                    })

            start += len(batch)
            if len(batch) < PAGE_SIZE or (total and start >= total):
                break

        return tagged, scanned, total, ""

    def _finish_clear(self, client: Dict[str, str], item_id: str, detail: str) -> Tuple[bool, str]:
        """清除成功后的可选刷新；默认不刷新，避免 NFO 把标签写回。"""
        if self._refresh_after_clear:
            try:
                self._request(client, "POST", f"/emby/Items/{item_id}/Refresh",
                              params={"Recursive": "true"})
            except Exception as err:  # noqa: BLE001
                suffix = f"标签已清除，但刷新失败：{err}"
                return True, f"{detail}；{suffix}" if detail else suffix
        return True, detail

    def _clear_one_item(self, client: Dict[str, str], user_id: str, item_id: str,
                        tag_names: Optional[List[str]] = None) -> Tuple[bool, str]:
        """优先用 Emby 官方 Tags/Delete 删除标签，失败再整项回写兜底。"""
        full = self._request(client, "GET", f"/emby/Users/{user_id}/Items/{item_id}")
        if not isinstance(full, dict):
            return False, "读取 item 失败"

        pairs = self._item_tag_pairs(full)
        if not pairs and tag_names:
            pairs = [{"Name": str(name).strip(), "Id": ""}
                     for name in tag_names if str(name).strip()]

        errors: List[str] = []
        if pairs:
            try:
                self._request(client, "POST", f"/emby/Items/{item_id}/Tags/Delete",
                              payload={"Tags": pairs})
                check = self._request(client, "GET", f"/emby/Users/{user_id}/Items/{item_id}")
                if not (isinstance(check, dict) and self._item_tags(check)):
                    return self._finish_clear(client, item_id, "")
                errors.append("Tags/Delete 后回读仍有标签")
            except Exception as err:  # noqa: BLE001
                errors.append(f"Tags/Delete 失败：{err}")

        payload = dict(full)
        payload["Tags"] = []
        payload["TagItems"] = []
        try:
            self._request(client, "POST", f"/emby/Items/{item_id}", payload=payload)
        except Exception as err:  # noqa: BLE001
            errors.append(f"整项回写失败：{err}")
            try:
                self._request(client, "POST", f"/emby/Items/{item_id}",
                              payload={"Id": item_id, "Tags": [], "TagItems": []})
            except Exception as fallback_err:  # noqa: BLE001
                errors.append(f"最小字段回退也失败：{fallback_err}")
                return False, "；".join(errors)

        check = self._request(client, "GET", f"/emby/Users/{user_id}/Items/{item_id}")
        if isinstance(check, dict) and self._item_tags(check):
            errors.append("回读仍存在 Tags / TagItems")
            return False, "；".join(errors)
        return self._finish_clear(client, item_id, "；".join(errors))

    def _clear_all_tags(self) -> Dict[str, Any]:
        client, error = self._resolve_client()
        if not client:
            return self._result(False, error)
        user_id, error = self._resolve_user_id(client)
        if not user_id:
            return self._result(False, error)

        try:
            tagged, scanned, total, _ = self._collect_tagged_items(client, user_id)
        except Exception as err:  # noqa: BLE001
            logger.error(f"{LOG_TAG}：扫描失败：{err}")
            return self._result(False, f"扫描失败：{err}")

        if not tagged:
            message = f"扫描 {scanned}/{total} 个媒体项，没有发现带标签（Tags/TagItems）的项目"
            self._last_result = message
            self._record(True, client["name"], scanned, total, 0, 0, 0, message)
            return self._result(True, message, server=client["name"],
                                scanned=scanned, total=total, tagged=0,
                                success_count=0, failed=0)

        success_count = 0
        failures: List[dict] = []
        for item in tagged:
            ok, detail = self._clear_one_item(client, user_id, item["Id"], item["Tags"])
            if ok:
                success_count += 1
            else:
                failures.append({
                    "id": item["Id"],
                    "name": item["Name"],
                    "type": item["Type"],
                    "error": detail,
                })
                logger.warning(f"{LOG_TAG}：清除失败 {item['Name']}：{detail}")
            time.sleep(0.05)

        failed = len(failures)
        message = (f"清除完成：扫描 {scanned}/{total} 个媒体项，带标签 {len(tagged)} 个，"
                   f"成功 {success_count} 个，失败 {failed} 个")
        self._last_result = message
        self._record(failed == 0, client["name"], scanned, total, len(tagged),
                     success_count, failed, message)
        return self._result(
            failed == 0, message,
            server=client["name"], scanned=scanned, total=total,
            tagged=len(tagged), success_count=success_count, failed=failed,
            failures=failures[:20],
        )

    def _record(self, success: bool, server: str, scanned: int, total: int,
                tagged: int, success_count: int, failed: int, message: str) -> None:
        record = {
            "time": time.strftime("%Y-%m-%d %H:%M:%S"),
            "success": bool(success),
            "server": server,
            "scanned": scanned,
            "total": total,
            "tagged": tagged,
            "success_count": success_count,
            "failed": failed,
            "message": message,
        }
        try:
            history = self.get_data("history")
            if not isinstance(history, list):
                history = []
        except Exception:
            history = []
        history.insert(0, record)
        self._history = history[:MAX_HISTORY]
        try:
            self.save_data("history", self._history)
        except Exception as err:
            logger.warning(f"{LOG_TAG}：保存执行记录失败：{err}")
