"""
CAS扩展名文件整理（CasFileExtender）

让 MoviePilot 把 .cas 当作视频文件识别：
1. 把 .cas 注入 settings.RMT_MEDIAEXT（影响实时读取扩展名的各处，如扫描、下载判断等）；
2. 刷新 TransferChain 单例缓存的 _media_exts / _allowed_exts（整理链按此缓存判定媒体类型）；
3. 刷新 Monitor 单例的 dispatcher.all_exts（目录监控按此过滤并触发整理）；
4. 修复 CAS 秒传消费 .cas 后的上传/核对误报：上传 .cas 后，主动查询 OpenList 目标目录里
   CAS 实际产出的视频文件（如 2160p.mkv）作为唯一成功判据与大小来源；查到才继续整理，
   并用实际文件的 size 让归档显示真实大小；查不到则不伪造、保留原生失败（数据安全）。
   全程不读取 .cas 内容，只以网盘上真实存在的文件为准。

关键点：TransferChain 与 Monitor 的扩展名都是在实例 __init__ 时一次性算好并缓存的，
并不会实时读 settings，所以仅修改 settings.RMT_MEDIAEXT 或在类上打补丁都不够，
必须直接刷新这些已实例化对象的缓存列表。
"""
import logging
import re
import sys
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from app.sdk.logging import logger

try:  # 事件系统（整理重命名 Hook）
    from app.sdk.events import eventmanager, Event
    from app.schemas.types import ChainEventType
    _EVENT_OK = True
except ImportError:  # 兼容旧版宿主
    eventmanager = None  # type: ignore
    Event = None  # type: ignore
    ChainEventType = None  # type: ignore
    _EVENT_OK = False

try:  # 新版宿主
    from app.sdk.plugin.base import _PluginBase
except ImportError:
    try:
        from app.sdk.plugin import _PluginBase
    except ImportError:  # 兼容旧版宿主
        from app.sdk.plugin.base import _PluginBase  # type: ignore

__all__ = ["CasFileExtender"]

DEFAULT_EXT = "cas"

# ---------------- 来源目录白名单 ----------------
# 只有列在这里的本地来源目录（资源目录）下的 .cas 才参与 CAS 识别/整理/秒传兜底。
# 每行一个完整目录路径；留空表示没有任何目录被授权，所有 .cas 都不参与 CAS 整理。
_source_dirs: List[str] = []
_cas_filter_active: bool = False  # 插件启用时才按白名单过滤；禁用时不干扰宿主


def _set_source_dirs(raw: Any, active: bool = False) -> None:
    """载入来源目录白名单：统一成 POSIX 风格、去掉尾部斜杠、去重。"""
    global _source_dirs, _cas_filter_active
    dirs: List[str] = []
    for line in str(raw or "").splitlines():
        item = line.strip()
        if not item or item.startswith("#"):
            continue
        item = item.replace("\\", "/").rstrip("/")
        if item and item not in dirs:
            dirs.append(item)
    _source_dirs = dirs
    _cas_filter_active = bool(active)
    if not active:
        logger.info("CAS扩展名文件整理：插件未启用，来源目录过滤不生效")
    elif dirs:
        logger.info(f"CAS扩展名文件整理：来源目录白名单已载入 {len(dirs)} 个：{', '.join(dirs)}")
    else:
        logger.info("CAS扩展名文件整理：来源目录白名单为空，所有目录的 .cas 都不参与 CAS 整理")


def _path_in_source_dirs(path: Any) -> bool:
    """路径是否位于白名单目录内：完整目录本身或其任意子目录。"""
    value = str(path or "").replace("\\", "/")
    for directory in _source_dirs:
        # 按路径边界匹配，避免 /downloads/cas2 误命中 /downloads/cas
        if value == directory or value.startswith(directory + "/"):
            return True
    return False


def _is_cas_source_allowed(path: Any) -> bool:
    """非 .cas 文件恒放行；.cas 文件在插件启用时必须在白名单目录内。"""
    if not _cas_filter_active:
        return True
    if not str(path or "").lower().endswith(f".{DEFAULT_EXT}"):
        return True
    return _path_in_source_dirs(path)


# 已知内层视频扩展名（白名单优先匹配）：.cas 前若带这些扩展名，整理重命名时保留。
# 同时 _cas_inner_video_ext 允许任意「纯字母」内层扩展名自动保留，以兼容未列出的格式。
INNER_VIDEO_EXTS = {
    ".mkv", ".mk3d", ".mp4", ".m4v", ".avi", ".divx", ".xvid", ".mov", ".qt",
    ".wmv", ".asf", ".mpg", ".mpeg", ".m2v", ".m1v", ".ts", ".m2ts", ".mts",
    ".tp", ".trp", ".vob", ".ifo", ".ogv", ".ogg", ".webm", ".flv", ".f4v",
    ".f4p", ".3gp", ".3g2", ".rm", ".rmvb", ".iso", ".img", ".nrg", ".dav",
    ".264", ".265", ".h264", ".h265", ".hevc", ".avc", ".drc", ".wtv",
    ".dvr-ms", ".amv", ".nsv", ".svi", ".gvi", ".dat", ".bdmv", ".evo",
    ".mxf", ".webm",
}


def _load_settings():
    """兼容不同宿主版本的 settings 导入路径（旧版 app.sdk.config / 新版 app.runtime.config）。"""
    for module in ("app.sdk.config", "app.runtime.config"):
        try:
            import importlib
            return importlib.import_module(module).settings
        except Exception:
            continue
    return None


def _inject_media_ext() -> bool:
    """
    把带点的 .cas 注入 settings.RMT_MEDIAEXT。

    白名单默认值为带点格式（.mp4/.mkv 等），且整理链 _is_media_file 判定使用
    f".{extension}" 拼点匹配，因此必须注入带点的 ".cas"。
    """
    settings = _load_settings()
    if settings is None:
        logger.warning("CAS扩展名文件整理：未定位到 settings，白名单注入失败（宿主导入路径可能变更）")
        return False
    ext = f".{DEFAULT_EXT}"
    exts = getattr(settings, "RMT_MEDIAEXT", None)
    if not isinstance(exts, list):
        logger.warning(f"CAS扩展名文件整理：RMT_MEDIAEXT 不是列表（实际 {type(exts)}），注入失败")
        return False
    if ext not in exts:
        exts.append(ext)
        logger.debug(f"CAS扩展名文件整理：已将 {ext} 注入视频白名单 RMT_MEDIAEXT")
    return True


def _patch_transfer_chain() -> None:
    """
    刷新 TransferChain 单例缓存的媒体扩展名，使 .cas 被识别为视频文件。

    TransferChain 是 Singleton，其 _media_exts / _allowed_exts 在 __init__ 时一次性算好，
    不会实时读 settings，因此必须直接刷新实例缓存。
    """
    try:
        from app.chain.transfer import TransferChain
        tc = TransferChain()
        ext = f".{DEFAULT_EXT}"
        changed = False
        for attr in ("_media_exts", "_allowed_exts"):
            cur = list(getattr(tc, attr, []) or [])
            if ext not in cur:
                cur.append(ext)
                setattr(tc, attr, cur)
                changed = True
        if changed:
            logger.debug("CAS扩展名文件整理：已将 .cas 注入 TransferChain 媒体扩展名缓存")
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：刷新 TransferChain 失败：{err}")


_meta_info_path_patched: bool = False


def _patch_meta_info_path() -> None:
    """
    让 `xxx.mkv.cas` 在媒体信息识别阶段按 `xxx.mkv` 处理。

    宿主 MetaInfoPath 只剥最后一个后缀，`.mkv.cas` 会把 `.mkv` 残留在标题里，
    导致剧名/年份/季集/TMDB ID 解析失败，重命名模板里的剧名目录和 Season 目录为空。
    这里在识别入口把末尾 `.cas` 去掉后再交给宿主原实现，只改识别输入，不改源文件。
    """
    global _meta_info_path_patched
    if _meta_info_path_patched:
        return
    try:
        import importlib
        import sys

        module = importlib.import_module("app.domain.metainfo")
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：加载 MetaInfoPath 失败，目录模板修复未生效：{err}")
        return

    current = getattr(module, "MetaInfoPath", None)
    if current is None:
        return
    # 热更新时 current 可能是本插件上一轮安装的 wrapper，先解引用出真正的宿主实现
    original = getattr(current, _CAS_ORIG_ATTR, None) or current

    def meta_info_path_with_cas(path, *args, **kwargs):
        normalized = path
        try:
            text = str(path or "")
            if text.lower().endswith(f".{DEFAULT_EXT}") and _is_cas_source_allowed(text):
                normalized = Path(text[: -len(DEFAULT_EXT) - 1])
        except Exception:
            pass
        return original(normalized, *args, **kwargs)

    setattr(meta_info_path_with_cas, _CAS_ORIG_ATTR, original)
    module.MetaInfoPath = meta_info_path_with_cas

    # 宿主各处多在模块导入时 `from app.domain.metainfo import MetaInfoPath`，
    # 只改定义模块不够，必须把这些已绑定的引用一并换掉。
    patched = 0
    for mod in list(sys.modules.values()):
        if mod is None or mod is module:
            continue
        attr = getattr(mod, "MetaInfoPath", None)
        if attr is original or getattr(attr, _CAS_ORIG_ATTR, None) is original:
            setattr(mod, "MetaInfoPath", meta_info_path_with_cas)
            patched += 1

    # 宿主 Rust 识别器会把 media_exts 缓存下来，注入 .cas 后必须清缓存
    clearer = getattr(module, "clear_rust_parse_options_cache", None)
    if callable(clearer):
        try:
            clearer()
        except Exception:
            pass

    _meta_info_path_patched = True
    logger.debug(f"CAS扩展名文件整理：MetaInfoPath 已按 .cas 归一化（同步替换 {patched} 处引用）")


def _refresh_native_monitor() -> bool:
    """
    刷新 Monitor 单例的 dispatcher.all_exts，使目录监控把 .cas 当作候选媒体触发整理。
    返回 True 表示刷新成功（Monitor 已就绪）。
    """
    try:
        from app.foundation.singleton import SingletonClass
        from app.monitor.monitor import Monitor
        monitor = SingletonClass.get_existing_instance(Monitor)
        if not monitor:
            return False
        dispatcher = getattr(monitor, "_dispatcher", None)
        if dispatcher is None:
            return False
        ext = f".{DEFAULT_EXT}"
        exts = list(getattr(dispatcher, "all_exts", []) or [])
        if ext not in exts:
            exts.append(ext)
            dispatcher.all_exts = exts
            logger.debug("CAS扩展名文件整理：已将 .cas 注入目录监控分发器扩展名")
        return True
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：刷新分发器失败：{err}")
        return False


def _background_refresh_monitor() -> None:
    """
    后台周期刷新 Monitor 分发器扩展名，处理 Monitor 晚于插件启动的情况。
    最多重试 5 分钟，成功即结束。
    """
    for _ in range(150):
        if _refresh_native_monitor():
            return
        time.sleep(2)


# ---------------- 整理链/监控按来源目录过滤 .cas ----------------
def _wrap_cas_path_guard(cls: Any, method_name: str) -> None:
    """给类的指定方法包一层来源目录判断（幂等；热更新时基于原始函数重建）。"""
    current = getattr(cls, method_name, None)
    if current is None:
        return
    original = getattr(current, _CAS_ORIG_ATTR, None) or current

    def guarded(self, first: Any, *args, **kwargs):
        source = getattr(first, "path", None)
        if source is None:
            source = first
        if source and not _is_cas_source_allowed(source):
            return False
        return original(self, first, *args, **kwargs)

    setattr(guarded, _CAS_ORIG_ATTR, original)
    setattr(cls, method_name, guarded)


def _patch_cas_path_filter() -> None:
    """给整理链和目录监控的扩展名判定加来源目录白名单短路。"""
    try:
        from app.chain.transfer import TransferChain
        _wrap_cas_path_guard(TransferChain, "_is_media_file")
        _wrap_cas_path_guard(TransferChain, "_is_allowed_file")
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：整理链来源目录过滤补丁失败：{err}")
    try:
        from app.monitor.dispatcher import TransferDispatcher
        _wrap_cas_path_guard(TransferDispatcher, "is_transfer_candidate_path")
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：目录监控来源目录过滤补丁失败：{err}")


# ---------------- 删除文件时联动删除 CAS 文件/整理记录 ----------------
_delete_cas_on_delete: bool = False
_cas_delete_link_guard = threading.local()


def _normalized_path(value: Any) -> str:
    """统一路径分隔符，便于与整理历史中的 src/dest 比对。"""
    if not value:
        return ""
    try:
        return Path(str(value)).as_posix().rstrip("/") or "/"
    except Exception:
        return str(value).replace("\\", "/").rstrip("/") or "/"


def _is_cas_path(value: Any) -> bool:
    return _normalized_path(value).lower().endswith(f".{DEFAULT_EXT}")


def _history_side_info(history: Any, side: str) -> Tuple[str, Any]:
    """从整理记录取 src/dest 的路径与存储，优先用 fileitem 里的真实路径。"""
    raw = getattr(history, f"{side}_fileitem", None)
    path = getattr(raw, "path", None) if raw is not None else None
    storage = getattr(raw, "storage", None) if raw is not None else None
    if isinstance(raw, dict):
        path = raw.get("path")
        storage = raw.get("storage")
    if not path:
        path = getattr(history, side, None)
    if not storage:
        storage = getattr(history, f"{side}_storage", None)
    return _normalized_path(path), storage


def _history_has_cas(history: Any) -> bool:
    return any(_is_cas_path(_history_side_info(history, side)[0]) for side in ("src", "dest"))


def _number_from(value: Any) -> Optional[int]:
    """从 S01/E01/1 等字段提取数字。"""
    match = re.search(r"\d+", str(value or ""))
    return int(match.group(0)) if match else None


def _date_to_ts(value: Any) -> Optional[float]:
    try:
        return time.mktime(time.strptime(str(value or ""), "%Y-%m-%d %H:%M:%S"))
    except Exception:
        return None


def _same_media_identity(left: Any, right: Any) -> bool:
    """同一媒体身份：优先用 media_source+media_id，缺失时退回标题+年份。"""
    left_id = getattr(left, "media_id", None)
    right_id = getattr(right, "media_id", None)
    if left_id and right_id:
        # 同一 tmdbid 即视为同一媒体，避免 media_source 枚举/字符串表示差异导致漏匹配
        return str(left_id) == str(right_id)
    left_title = str(getattr(left, "title", "") or "").strip().casefold()
    right_title = str(getattr(right, "title", "") or "").strip().casefold()
    if not left_title or left_title != right_title:
        return False
    return str(getattr(left, "year", "") or "") == str(getattr(right, "year", "") or "")


def _parent_key(value: Any) -> str:
    path = _normalized_path(value)
    if not path or path == "/":
        return ""
    return Path(path).parent.as_posix().casefold()


def _get_transfer_history_oper() -> Any:
    """兼容不同宿主版本的整理历史操作类。"""
    try:
        from app.db.oper.transferhistory import TransferHistoryOper
    except Exception:
        try:
            from app.sdk._legacy.history import TransferHistoryOper
        except Exception as err:
            logger.warning(f"CAS扩展名文件整理：导入整理历史接口失败：{err}")
            return None
    try:
        return TransferHistoryOper()
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：初始化整理历史接口失败：{err}")
        return None


def _find_anchor_history(oper: Any, fileitem: Any) -> Any:
    """用被删文件路径定位当前 strm 对应的整理记录（dest 或 src 都可能）。"""
    raw_path = getattr(fileitem, "path", None)
    if not raw_path:
        return None
    storage = getattr(fileitem, "storage", None)
    variants = []
    for value in (str(raw_path), _normalized_path(raw_path)):
        if value and value not in variants:
            variants.append(value)
    for value in variants:
        for kwargs in ({"storage": storage} if storage else {}, {}):
            for finder in ("get_by_dest", "get_by_src"):
                try:
                    history = getattr(oper, finder)(value, **kwargs)
                except Exception:
                    continue
                if history:
                    return history
    return None


def _candidate_histories(oper: Any, anchor: Any) -> List[Any]:
    """取同媒体的整理记录；优先按媒体身份，失败时退回标题。"""
    histories: List[Any] = []
    media_source = getattr(anchor, "media_source", None)
    media_id = getattr(anchor, "media_id", None)
    mtype = getattr(anchor, "type", None)
    if media_source and media_id and mtype:
        try:
            histories = oper.get_by(
                media_id=str(media_id),
                media_source=media_source,
                mtype=mtype,
            ) or []
        except Exception:
            histories = []
    if not histories:
        title = getattr(anchor, "title", None)
        if title:
            try:
                histories = oper.get_by_title(str(title)) or []
            except Exception:
                histories = []
    return histories


def _find_cas_history(oper: Any, anchor: Any) -> Any:
    """按同剧集、同季集、同 CAS 目录，从历史里找 .cas 那条记录。"""
    anchor_season = _number_from(getattr(anchor, "seasons", None))
    anchor_episode = _number_from(getattr(anchor, "episodes", None))
    anchor_date = _date_to_ts(getattr(anchor, "date", None))
    anchor_sides = [_history_side_info(anchor, side)[0] for side in ("dest", "src")]

    scored: List[Tuple[int, int, Any]] = []
    for history in _candidate_histories(oper, anchor):
        if not _history_has_cas(history):
            continue
        if not _same_media_identity(anchor, history):
            continue
        if anchor_season is not None and _number_from(getattr(history, "seasons", None)) != anchor_season:
            continue
        if anchor_episode is not None and _number_from(getattr(history, "episodes", None)) != anchor_episode:
            continue

        score = 0
        history_sides = [_history_side_info(history, side)[0] for side in ("dest", "src")]
        if any(
            _parent_key(anchor_path)
            and _parent_key(anchor_path) == _parent_key(history_path)
            for anchor_path in anchor_sides
            for history_path in history_sides
        ):
            score += 10
        if _is_cas_path(getattr(history, "dest", None)):
            score += 2
        history_date = _date_to_ts(getattr(history, "date", None))
        if anchor_date is not None and history_date is not None:
            score += max(0, 5 - int(abs(history_date - anchor_date) // 3600))
        try:
            history_id = int(getattr(history, "id", 0) or 0)
        except Exception:
            history_id = 0
        scored.append((score, history_id, history))

    if not scored:
        return None
    scored.sort(key=lambda item: (item[0], item[1]), reverse=True)
    return scored[0][2]


def _cas_target_from_history(chain: Any, history: Any) -> Tuple[Any, str, Any]:
    """从 CAS 记录取要删除的 .cas；优先 CAS Pro 库里的 dest，缺失再回退 src。"""
    fallback: Tuple[Any, str, Any] = (None, "", None)
    for side in ("dest", "src"):
        path, storage = _history_side_info(history, side)
        if not _is_cas_path(path):
            continue
        try:
            item = chain.get_file_item(storage=storage, path=path)
        except Exception as err:
            logger.warning(f"CAS扩展名文件整理：定位 CAS 文件失败 {path}：{err}")
            item = None
        if item:
            return item, path, storage
        if not fallback[1]:
            fallback = (None, path, storage)
    return fallback


def _delete_cas_for_anchor(chain: Any, anchor: Any, oper: Any = None) -> Any:
    """按锚点整理记录反查并删除关联 CAS 文件与记录，返回被处理的 CAS 记录。"""
    oper = oper or _get_transfer_history_oper()
    if oper is None:
        return None
    cas_history = _find_cas_history(oper, anchor)
    if not cas_history:
        logger.debug("CAS扩展名文件整理：整理历史中未找到同剧集同集 CAS 记录，跳过")
        return None

    cas_item, cas_path, _ = _cas_target_from_history(chain, cas_history)
    file_gone = False
    if not cas_item:
        file_gone = True
    else:
        try:
            file_gone = bool(chain.delete_file(cas_item))
        except Exception as err:
            logger.warning(f"CAS扩展名文件整理：联动删除 CAS 文件异常 {cas_path}：{err}")

    if not file_gone:
        logger.warning(f"CAS扩展名文件整理：联动删除 CAS 文件失败 {cas_path}，保留整理记录")
        return None

    anchor_id = getattr(anchor, "id", None)
    history_id = getattr(cas_history, "id", None)
    if history_id is not None and history_id != anchor_id:
        try:
            oper.delete(history_id)
        except Exception as err:
            logger.warning(f"CAS扩展名文件整理：删除 CAS 整理记录失败 id={history_id}：{err}")
    logger.info(f"CAS扩展名文件整理：已按整理历史联动删除 CAS 文件 {cas_path}")
    return cas_history


def _delete_linked_cas_from_history(chain: Any, fileitem: Any) -> None:
    """删除 .strm 后，按整理历史反查 CAS 文件与记录并联动删除。"""
    if getattr(_cas_delete_link_guard, "active", False):
        return
    _cas_delete_link_guard.active = True
    try:
        oper = _get_transfer_history_oper()
        if oper is None:
            return
        anchor = _find_anchor_history(oper, fileitem)
        if not anchor:
            logger.debug("CAS扩展名文件整理：删除 .strm 但未找到对应整理记录，跳过 CAS 联动")
            return
        _delete_cas_for_anchor(chain, anchor, oper=oper)
    finally:
        _cas_delete_link_guard.active = False


def _collect_cas_in_dirs(directories: Any) -> List[Path]:
    """收集给定目录下所有 .cas（只处理直接子文件，不递归）。"""
    if isinstance(directories, (str, Path)):
        directories = [directories]
    dirs = set()
    for value in directories or []:
        if not value:
            continue
        try:
            dirs.add(Path(str(value)))
        except Exception:
            continue
    found = set()
    for directory in dirs:
        try:
            for candidate in directory.iterdir():
                if candidate.is_file() and candidate.suffix.lower() == f".{DEFAULT_EXT}":
                    found.add(candidate)
        except Exception:
            continue
    return sorted(found)


def _collect_cas_for_delete_target(fileitem: Any) -> List[Path]:
    """删除文件取父目录，删除目录取自身；无论什么文件都清掉该目录所有 .cas。"""
    path = getattr(fileitem, "path", None)
    if not path:
        return []
    try:
        p = Path(str(path))
        directory = p if getattr(fileitem, "type", "") == "dir" else p.parent
    except Exception:
        return []
    return _collect_cas_in_dirs([directory])


def _delete_cas_paths(chain: Any, storage: Any, cas_paths: List[Path]) -> None:
    """逐个删除 .cas 文件；文件已不存在时按成功处理。"""
    for cas_path in cas_paths:
        try:
            cas_item = chain.get_file_item(storage=storage, path=cas_path)
            if cas_item and chain.delete_file(cas_item):
                logger.info(f"CAS扩展名文件整理：已联动删除同目录 CAS 文件 {cas_path}")
            elif cas_item:
                logger.warning(f"CAS扩展名文件整理：联动删除 CAS 文件失败 {cas_path}")
        except Exception as err:
            logger.warning(f"CAS扩展名文件整理：联动删除 CAS 文件异常 {cas_path}：{err}")


def _patch_storage_delete() -> None:
    """给 StorageChain.delete_media_file 加删除后联动删 .cas 的钩子（类级、幂等）。"""
    try:
        from app.chain.storage import StorageChain
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：导入 StorageChain 失败，删除联动不可用：{err}")
        return
    current = getattr(StorageChain, "delete_media_file", None)
    if current is None:
        return
    original = getattr(current, _CAS_ORIG_ATTR, None) or current

    def delete_with_cas(self, fileitem, *args, **kwargs):
        if getattr(_cas_delete_link_guard, "active", False):
            return original(self, fileitem, *args, **kwargs)
        delete_self = args[0] if args else kwargs.get("delete_self", True)
        cas_paths: List[Path] = []
        if _delete_cas_on_delete and delete_self:
            try:
                cas_paths = _collect_cas_for_delete_target(fileitem)
            except Exception as err:
                logger.warning(f"CAS扩展名文件整理：收集同目录 CAS 文件失败：{err}")
        result = original(self, fileitem, *args, **kwargs)
        if result and cas_paths:
            try:
                _delete_cas_paths(self, getattr(fileitem, "storage", None), cas_paths)
            except Exception as err:
                logger.warning(f"CAS扩展名文件整理：删除联动异常：{err}")
        return result

    setattr(delete_with_cas, _CAS_ORIG_ATTR, original)
    StorageChain.delete_media_file = delete_with_cas


# ---------------- 兼容 Emby同步删除云盘：在它删文件前清理同目录 CAS ----------------
_EMBY_DELETE_ORIG_ATTR = "_casfileextender_orig_delete_local_files"
_emby_patch_scheduled: bool = False


def _find_emby_delete_class() -> Any:
    """从已加载模块里找 Emby 插件类，不主动导入第三方插件。"""
    for name, mod in list(sys.modules.items()):
        if not name.endswith("embysyncdeletioncloud"):
            continue
        cls = getattr(mod, "embysyncdeletioncloud", None)
        if cls and hasattr(cls, "_delete_local_files"):
            return cls
    return None


def _patch_emby_sync_delete() -> bool:
    """幂等包裹 Emby 本地删除：在它删文件前清掉 strm 同目录全部 CAS。"""
    cls = _find_emby_delete_class()
    if cls is None:
        return False
    current = getattr(cls, "_delete_local_files", None)
    if current is None or getattr(current, _EMBY_DELETE_ORIG_ATTR, None):
        return current is not None
    original = getattr(current, _EMBY_DELETE_ORIG_ATTR, None) or current

    def delete_local_files_with_cas(self, transfer_history, *args, **kwargs):
        if (
            _delete_cas_on_delete
            and transfer_history
            and not getattr(_cas_delete_link_guard, "active", False)
        ):
            _cas_delete_link_guard.active = True
            try:
                from app.chain.storage import StorageChain
                chain = StorageChain()
                directories = set()
                for anchor in list(transfer_history or []):
                    if not anchor:
                        continue
                    for side in ("dest", "src"):
                        path, _ = _history_side_info(anchor, side)
                        if path.lower().endswith(".strm"):
                            directories.add(str(Path(path).parent))
                cas_paths = _collect_cas_in_dirs(directories)
                if cas_paths:
                    _delete_cas_paths(chain, "local", cas_paths)
            except Exception as err:
                logger.warning(f"CAS扩展名文件整理：Emby 删除前联动 CAS 异常：{err}")
            finally:
                _cas_delete_link_guard.active = False
        return original(self, transfer_history, *args, **kwargs)

    setattr(delete_local_files_with_cas, _EMBY_DELETE_ORIG_ATTR, original)
    cls._delete_local_files = delete_local_files_with_cas
    logger.info("CAS扩展名文件整理：已安装 Emby 同步删除 CAS 联动补丁")
    return True


def _retry_patch_emby_sync_delete(attempt: int = 0) -> None:
    """Emby 插件可能晚于本插件加载，延迟重试几次。"""
    if _patch_emby_sync_delete():
        return
    if attempt < 5:
        threading.Timer(2 ** attempt, _retry_patch_emby_sync_delete, args=(attempt + 1,)).start()


# ---------------- MP 自动跳过整理时删除 .cas 源文件 ----------------
_delete_cas_on_skip: bool = False
_skip_hook_installed: bool = False
_skip_delete_thread = threading.local()

# MP 判定「不整理」时打印的日志（两个宿主版本文案一致）：
#   <文件路径> 已整理过（...），如需重新处理，请删除整理记录。
#   <文件路径> 未匹配到集数定位模板，跳过整理
_SKIP_LOG_RE = re.compile(r"^(.+?)\s+(?:已整理过（|未匹配到集数定位模板，跳过整理)")


def _delete_skipped_cas(path_text: str) -> None:
    """删除被 MP 跳过整理的 .cas 源文件；非 .cas / 防递归 / 异常一律静默。"""
    if getattr(_skip_delete_thread, "active", False):
        return
    raw = str(path_text or "").strip()
    if not raw.lower().endswith(f".{DEFAULT_EXT}"):
        return
    try:
        source = Path(raw)
        if not source.is_file():
            return
        _skip_delete_thread.active = True
        try:
            source.unlink()
            logger.info(f"CAS扩展名文件整理：已删除跳过的 .cas 源文件 {source}")
        finally:
            _skip_delete_thread.active = False
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：删除跳过的 .cas 源文件失败 {raw}：{err}")


class _SkipLogFilter(logging.Filter):
    """旁路监听日志内容，不包装 logger.info，避免破坏宿主日志归属。"""

    def filter(self, record: logging.LogRecord) -> bool:
        if _delete_cas_on_skip and not getattr(_skip_delete_thread, "active", False):
            try:
                match = _SKIP_LOG_RE.match(record.getMessage())
                if match:
                    _delete_skipped_cas(match.group(1))
            except Exception:
                pass
        return True


_skip_log_filter: Optional[_SkipLogFilter] = None


def _install_skip_log_filter(host_logger: Any) -> None:
    """给已存在的控制台 logger 补挂过滤器。"""
    global _skip_log_filter
    if _skip_log_filter is None:
        _skip_log_filter = _SkipLogFilter()
    loggers = getattr(host_logger, "_loggers", None)
    if not isinstance(loggers, dict):
        return
    for configured in loggers.values():
        try:
            if _skip_log_filter not in configured.filters:
                configured.addFilter(_skip_log_filter)
        except Exception:
            continue


def _patch_logger_for_skip_delete() -> None:
    """用 logging.Filter 识别跳过日志；绝不 monkeypatch 全局 logger.info。

    MoviePilot 按调用栈判定日志归属，包装 logger.info 会让全系统 INFO 日志
    都算到本插件，因此这里只给控制台 logger 加一个旁路过滤器。
    """
    global _skip_hook_installed, _skip_log_filter

    # 清理旧版本留下的全局 info wrapper（热更新无需重启）
    host_logger = logger
    current_info = getattr(host_logger, "info", None)
    old_info = getattr(getattr(current_info, "__func__", current_info), _CAS_ORIG_ATTR, None)
    if old_info is not None:
        try:
            host_logger.info = old_info
        except Exception as err:
            logger.debug(f"CAS扩展名文件整理：清理旧 logger.info 包装失败：{err}")

    if _skip_hook_installed:
        return
    _skip_log_filter = _SkipLogFilter()

    # 新创建的控制台 logger 自动挂上过滤器
    try:
        cls = type(host_logger)
        current = getattr(cls, "_get_console_logger", None)
        current_func = getattr(current, "__func__", current)
        if current is not None and not getattr(current_func, _CAS_ORIG_ATTR, None):
            original = current

            def get_console_logger_with_filter(cls_, logfile):
                configured = original(logfile)
                try:
                    if _skip_log_filter not in configured.filters:
                        configured.addFilter(_skip_log_filter)
                except Exception:
                    pass
                return configured

            setattr(get_console_logger_with_filter, _CAS_ORIG_ATTR, original)
            setattr(cls, "_get_console_logger", classmethod(get_console_logger_with_filter))
    except Exception as err:
        logger.debug(f"CAS扩展名文件整理：安装日志过滤器扩展失败：{err}")

    # 已存在的控制台 logger 也补上
    _install_skip_log_filter(host_logger)
    _skip_hook_installed = True


# ---------------- OpenList/AList 上传回查兜底 ----------------
# 背景（CAS 秒传 + MoviePilot 新版整理执行器）：
#   1) 本地 .cas 作为跨存储 move 上传到 OpenList 目标路径 xxx.cas；
#   2) CAS 服务监控网盘目录、消费掉 xxx.cas 并恢复出真实视频 xxx.mkv；
#   3) 宿主 Alist.upload() 的 PUT 成功后回查 xxx.cas 必然 object not found；
#   4) 更致命的是跨存储 move 的「删本地源前核对」步骤会再查一次 xxx.cas，
#      查不到即抛「文件 xxx.cas 已不可见」→ 外部结果 conflict → 转人工复核。
# 对策：
#   - patch Alist.upload：回查不到时按目标路径合成 FileItem（沿用宿主兜底模式）；
#   - patch Alist.get_item_strict：对刚由本插件合成的 .cas 路径，若宿主查不到，
#     则核对同目录是否存在 CAS 产出的视频（basename 相同、非 .cas）作为证据，
#     存在则合成 .cas FileItem 通过核对；不存在照常返回 None（保留数据安全保护）。

_upload_fallback_enabled: bool = False  # 由插件实例启用状态驱动，禁用时不兜底
_alist_upload_patched: bool = False  # 兼容保留：是否曾安装补丁（不再用作早退守卫）
_orig_alist_upload = None  # type: ignore
_orig_alist_get_item_strict = None  # type: ignore
# 挂在本插件 wrapper 函数对象上的属性：记录它包装的「真正原始函数」。
# 热更新后旧 wrapper 仍留在 Alist.upload 上，靠它解引用出原始实现，
# 避免把旧 wrapper 当成原始函数造成套娃（旧闭包/旧日志继续执行）。
_CAS_ORIG_ATTR = "_casfileextender_orig_func"

# 本插件合成的目标 .cas 项缓存：path(as_posix) -> {size, basename, ts}
# 供 get_item_strict 兜底核对时复用 size（保证与 __assert_file_identity 的 expected 一致），
# 短时窗口后自动失效，避免长期干预宿主查询。
_cas_pending_lock = threading.Lock()
_cas_pending: Dict[str, Dict[str, Any]] = {}
_CAS_PENDING_TTL = 180.0  # 秒；跨存储 move 删源核对通常在数秒内完成

# 产出查询缓存：一次整理里同一文件会被 upload 多次（copy/move 多阶段），
# 命中结果缓存后直接复用，避免重复 list 目录与重复日志。
# key = (目标目录, 季集号或目标名) -> (时间戳, 命中的产出 FileItem)
_cas_output_cache: Dict[str, Tuple[float, Any]] = {}
_CAS_OUTPUT_CACHE_TTL = 15.0  # 秒；足够覆盖一次整理的多次 upload，又不至于复用旧结果

# 成功日志去重：缓存 key 随中间态目标名变化可能不一致，导致同一产出被查到两次、
# 打两条成功 INFO。这里按「产出文件名+大小」兜底去重，同一次整理只打一条。
_logged_outputs: Dict[str, float] = {}
_LOG_DEDUP_TTL = 60.0  # 秒；覆盖一次完整整理，避免同一产出刷屏


def _should_log_output(found: Any) -> bool:
    try:
        key = f"{getattr(found, 'name', '?')}|{getattr(found, 'size', '?')}"
        now = time.time()
        with _cas_pending_lock:
            last = _logged_outputs.get(key, 0.0)
            if 0.0 < last and now - last < _LOG_DEDUP_TTL:
                return False
            _logged_outputs[key] = now
        return True
    except Exception:
        return True


def _output_cache_get(key: str) -> Optional[Any]:
    try:
        with _cas_pending_lock:
            hit = _cas_output_cache.get(key)
            if not hit:
                return None
            ts, item = hit
            if time.time() - float(ts) > _CAS_OUTPUT_CACHE_TTL:
                _cas_output_cache.pop(key, None)
                return None
            return item
    except Exception:
        return None


def _output_cache_put(key: str, item: Any) -> None:
    try:
        with _cas_pending_lock:
            _cas_output_cache[key] = (time.time(), item)
    except Exception:
        pass


# 判断 CAS 产出文件是否为视频（basename 相同、非 .cas 即可，白名单优先）
_CAS_OUTPUT_EXTS = INNER_VIDEO_EXTS | {
    ".mkv", ".mp4", ".avi", ".mov", ".ts", ".flv", ".wmv", ".rmvb", ".webm",
}


def _name_without_cas(name: str) -> str:
    """CAS 端规则：从 xxx.mkv.cas 推导真实文件名 xxx.mkv（仅去末尾 .cas）。"""
    return str(name or "").strip()[:-4] if str(name or "").strip().lower().endswith(".cas") else str(name or "").strip()


def _remember_cas_target(target_path: Any, size: Optional[int], basename: str,
                         real_name: Optional[str] = None, real_size: Optional[int] = None,
                         real_mtime: Optional[float] = None) -> None:
    try:
        key = Path(str(target_path)).as_posix()
        with _cas_pending_lock:
            _cas_pending[key] = {
                "size": size, "basename": basename, "ts": time.time(),
                "real_name": real_name, "real_size": real_size,
                "real_mtime": real_mtime,
            }
    except Exception:
        pass


def _forget_cas_target(target_path: Any) -> None:
    try:
        with _cas_pending_lock:
            _cas_pending.pop(Path(str(target_path)).as_posix(), None)
    except Exception:
        pass


def _get_cas_pending(target_path: Any) -> Optional[Dict[str, Any]]:
    try:
        key = Path(str(target_path)).as_posix()
        now = time.time()
        with _cas_pending_lock:
            info = _cas_pending.get(key)
            if not info:
                return None
            if now - float(info.get("ts", 0)) > _CAS_PENDING_TTL:
                _cas_pending.pop(key, None)
                return None
            return dict(info)
    except Exception:
        return None


def _build_uploaded_fileitem(storage_oper: Any, target_dir: Any, path: Any,
                             new_name: Optional[str],
                             size_override: Optional[int] = None) -> Optional[Any]:
    """
    参照宿主 Alist.__build_transfer_item，上传成功但回查不到时按目标路径合成 FileItem。

    size_override: 用 OpenList 实际查询到的 CAS 产出视频大小（真实值）；
                   为 None 时退回本地 .cas 文件大小。不读取 .cas 内容。
    返回 None 表示无法合成（调用方应保持原生失败行为）。
    """
    from types import SimpleNamespace

    src_path = Path(str(path or ""))
    target_name = new_name or src_path.name
    if not target_name:
        return None
    target_dir_str = str(getattr(target_dir, "path", "") or "")
    if not target_dir_str:
        return None
    target_path = Path(target_dir_str) / target_name

    try:
        stat = src_path.stat()
        cas_size, mtime = stat.st_size, stat.st_mtime
    except Exception:
        cas_size, mtime = None, None

    display_size = size_override if isinstance(size_override, int) and size_override > 0 else cas_size

    # 源文件项只需提供 文件类型/size/mtime/thumbnail 这几个属性，
    # 优先复用宿主私有方法（字段定义随宿主版本变化也不用我们操心）。
    source_item = SimpleNamespace(
        type="file", size=display_size, modify_time=mtime, thumbnail=None
    )
    builder = (getattr(storage_oper, "_Alist__build_transfer_item", None)
               or getattr(storage_oper, "__build_transfer_item", None))
    if callable(builder):
        return builder(source_item, target_path)

    # 降级：直接构造 FileItem（兼容宿主把私有方法改名/移除的情况）
    try:
        from app.schemas.file import FileItem
        schema = getattr(type(storage_oper), "schema", None)
        storage_value = getattr(schema, "value", "alist") if schema is not None else "alist"
        return FileItem(
            storage=storage_value,
            type="file",
            path=target_path.as_posix(),
            name=target_name,
            basename=Path(target_name).stem,
            extension=Path(target_name).suffix[1:] or None,
            size=display_size,
            modify_time=mtime,
        )
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：合成上传文件项失败：{err}")
        return None


# CAS 产出视频的高频扩展名，按命中概率排序，用于精确探测（避免列整个目录）
_CAS_OUTPUT_PROBE_EXTS = (
    ".mkv", ".mp4", ".avi", ".mov", ".ts", ".flv", ".rmvb", ".webm", ".m4v", ".iso",
)


def _is_openlist_storage(storage_oper: Any) -> bool:
    """
    判断是否 OpenList/Alist 网盘（宽进策略，宁可多查也不要漏查）。

    本补丁只挂在 Alist.upload / Alist.get_item_strict 上，能进到兜底函数的
    self 必然是宿主 Alist（OpenList 兼容接口）实例；本地 Local 存储走自己的
    upload，根本不会触发本补丁。因此这里只做「明确排除本地」的保守判断：

    - schema.value 明确是 local/u115/smb/rclone 等非网盘 -> False；
    - 无法判断（类路径/schema 变更）-> True，绝不因识别失败而跳过查询。

    绝不用 isinstance(self, Alist) 精确判断：宿主版本间 Alist 类导入路径/类对象
    可能不一致，误判为 False 会让网盘上传查询被跳过，导致上传明明成功却被宿主
    判为失败、界面报错（v1.39 的事故根因）。
    """
    try:
        schema = getattr(type(storage_oper), "schema", None)
        value = str(getattr(schema, "value", "") or "").lower()
        if value and value not in ("alist", "alistgo", "openlist"):
            return False
    except Exception:
        pass
    # 识别不出来时按网盘处理：补丁挂载点已保证这里只可能是 Alist 实例
    return True


def _list_openlist_dir(storage_oper: Any, parent: Path, verbose: bool = True) -> List[Any]:
    """
    实际查询 OpenList 目录内容，返回文件项列表；verbose=True 时把查到的真实内容与格式打到日志。

    这是判断 CAS 是否成功的直接依据：只有 list 出来的真实文件才算数。
    """
    entries: List[Any] = []
    try:
        parent_posix = parent.as_posix()
        # 构造目录 FileItem（兼容不同宿主的字段），调原生 list
        dir_item = None
        try:
            from app.schemas.file import FileItem as _FI
            schema = getattr(type(storage_oper), "schema", None)
            storage_value = getattr(schema, "value", "alist") if schema is not None else "alist"
            dir_item = _FI(
                storage=storage_value,
                type="dir",
                path=parent_posix,
                name=parent.name or "/",
                basename=parent.name or "",
            )
        except Exception as err:
            logger.debug(f"CAS扩展名文件整理：构造目录项失败：{err}")
        if dir_item is not None:
            try:
                entries = list(storage_oper.list(dir_item) or [])
            except TypeError:
                entries = list(storage_oper.list(fileitem=dir_item) or [])
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：查询 OpenList 目录失败：{err}")
        return []

    # 不再逐条打印目录清单：一次整理会多次查询同一目录，逐条 DEBUG 是日志噪音。
    # 是否查到产出由 _find_cas_output 命中时的一条 INFO 证明即可。
    return entries


def season_episode_of(text: Any) -> Optional[str]:
    """从文件名提取季集号 SxxExx -> 's01e06'（忽略大小写/前导零）。模块级供各处复用。"""
    m = re.search(r"[sS](\d{1,2})[eE](\d{2,4})", str(text or ""))
    return f"s{int(m.group(1)):02d}e{int(m.group(2)):02d}" if m else None


def _find_cas_output(storage_oper: Any, target_path: Any, basename: str,
                     real_name: Optional[str] = None,
                     extra_season_episode: Optional[str] = None,
                     wait: bool = False, wait_rounds: int = 12,
                     wait_interval: float = 0.7) -> Optional[Any]:
    """
    查询 OpenList 目标目录里 CAS 实际产出的视频文件（唯一成功判据与大小来源）。

    直接 list 目录拿到真实文件清单（日志可见），再按真实文件名/basename 匹配产出视频。
    CAS 恢复是异步的：wait=True 时短轮询若干次直到查到真实文件；查不到返回 None
    （= CAS 未成功，宿主按原生失败处理）。
    """
    parent = Path(str(target_path)).parent
    base = str(basename or "").strip()
    real = str(real_name or "").strip()
    season_episode = season_episode_of

    # 缓存键：目录 + 季集号（无季集号则用目标名）。一次整理多次 upload 命中同一产出时
    # 直接复用，避免重复 list 目录与重复日志。
    wanted_se = season_episode(extra_season_episode) or season_episode(real) or season_episode(base)
    cache_key = f"{parent.as_posix()}|{wanted_se or real.lower() or base.lower()}"
    cached = _output_cache_get(cache_key)
    if cached is not None:
        return cached

    def is_video_output(name: str) -> bool:
        return bool(name) and not name.lower().endswith(f".{DEFAULT_EXT}") \
            and Path(name).suffix.lower() in _CAS_OUTPUT_EXTS

    def match(entries: List[Any]) -> Optional[Any]:
        # ① 首选真实文件名（目标 .cas 名去后缀，不读内容）
        if real:
            for entry in entries:
                if str(getattr(entry, "name", "") or "").lower() == real.lower():
                    return entry
        # ② basename 相同、扩展名是视频、非 .cas
        if base:
            for entry in entries:
                name = str(getattr(entry, "name", "") or "")
                if is_video_output(name) and Path(name).stem.lower() == base.lower():
                    return entry
        # ③ 季集号唯一匹配（中英文名差异兜底，必须唯一命中才采纳）
        if wanted_se:
            hits = [
                entry for entry in entries
                if is_video_output(str(getattr(entry, "name", "") or ""))
                and season_episode(getattr(entry, "name", "")) == wanted_se
            ]
            if len(hits) == 1:
                return hits[0]
        return None

    rounds = wait_rounds if wait else 1
    if wait:
        time.sleep(wait_interval)  # 给 CAS 一点缓冲，避免上传刚返回就查
    for i in range(rounds):
        entries = _list_openlist_dir(storage_oper, parent, verbose=False)
        found = match(entries)
        if found is not None:
            _output_cache_put(cache_key, found)
            # 每个文件只打一条 INFO：按产出名+大小去重，杜绝中间态目标名变化导致的重复日志
            if _should_log_output(found):
                logger.info(
                    f"CAS扩展名文件整理：查到 CAS 产出 {getattr(found, 'name', '?')}（{getattr(found, 'size', '?')}B），判定上传成功"
                )
            return found
        if i + 1 < rounds:
            time.sleep(wait_interval)
    return None


def _patch_alist_upload() -> None:
    """
    monkey-patch Alist.upload / get_item_strict：
    - upload 回查不到 .cas 时用目标路径合成 FileItem；
    - get_item_strict 对已知 CAS 目标路径查不到时，凭同目录 CAS 产出视频合成文件项通过核对。
    类级 patch，幂等。
    """
    global _alist_upload_patched, _orig_alist_upload, _orig_alist_get_item_strict
    try:
        from app.modules.filemanager.storages.alist import Alist
    except Exception as err:
        logger.warning(f"CAS扩展名文件整理：导入 Alist 失败，无法启用上传兜底：{err}")
        return

    # 热更新重装：当前 Alist.upload 可能仍是上一次安装的旧 wrapper。
    # 通过它身上记录的属性取回真正的原始函数；没标记说明当前就是宿主原始实现。
    # 每次 init_plugin 都基于同一份原始函数重建 wrapper，杜绝旧闭包残留与套娃。
    current_upload = getattr(Alist, "upload", None)
    marked_upload = getattr(current_upload, _CAS_ORIG_ATTR, None)
    base_upload = marked_upload if marked_upload is not None else current_upload
    current_strict = getattr(Alist, "get_item_strict", None)
    marked_strict = getattr(current_strict, _CAS_ORIG_ATTR, None)
    base_strict = marked_strict if marked_strict is not None else current_strict
    if base_upload is None:
        logger.warning("CAS扩展名文件整理：Alist.upload 不可用，跳过补丁安装")
        return

    _orig_alist_upload = base_upload
    # get_item_strict 在部分宿主版本不存在，缺失时不 patch 它，绝不让整个 patch 失败
    _orig_alist_get_item_strict = base_strict

    def upload_with_cas_fallback(self, *args, **kwargs):
        result = _orig_alist_upload(self, *args, **kwargs)

        # 兼容不同宿主签名：upload(fileitem, path, new_name=None, task=False)
        target_dir = args[0] if len(args) > 0 else kwargs.get("fileitem")
        path = args[1] if len(args) > 1 else kwargs.get("path")
        new_name = args[2] if len(args) > 2 else kwargs.get("new_name")
        # 查询 OpenList 的两个前提必须同时满足：① 上传的是 .cas 文件；② 目标是 OpenList 网盘。
        # 本地之间传送 .cas、或非 .cas 文件的上传，一律不查（直接返回原生结果）。
        if not _upload_fallback_enabled:
            return result
        if not path or not str(path).lower().endswith(f".{DEFAULT_EXT}"):
            return result
        # 来源目录白名单：非白名单目录下的 .cas 不做秒传兜底，交回原生结果
        if not _is_cas_source_allowed(path):
            logger.debug(
                f"CAS扩展名文件整理：源文件 {Path(str(path)).name} 不在来源目录白名单，跳过秒传兜底"
            )
            return result
        if not _is_openlist_storage(self):
            return result

        src_name = Path(str(path)).name
        # 只认 MP 整理后的文件名 new_name。两种「非最终整理名」都要跳过、不判失败：
        #   ① new_name 为空：这次 upload 未带目标名（探测/中间态），退回 src_name
        #      会用英文源名去查、对不上网盘中文产出而误报失败（v1.44 漏掉的情况）；
        #   ② new_name 仍是源文件裸名：MP 还没重命名的中间态。
        # 交给后续真正带中文整理名的那次 upload 判定。
        if not new_name or str(new_name).lower() == src_name.lower():
            logger.debug(
                f"CAS扩展名文件整理：上传 .cas（{src_name}）未带整理后目标名或仍是源名，"
                "属中间态，跳过查询（等待 MP 重命名后的上传）"
            )
            return result
        try:
            target_dir_str = str(getattr(target_dir, "path", "") or "")
            target_name = str(new_name)
            if not target_dir_str or not target_name:
                return result
            target_path = Path(target_dir_str) / target_name
            # CAS 产出视频名 = 实际落盘的 .cas 文件名（new_name，已被整理重命名 Hook
            # 改成中文名）去掉 .cas 后缀。必须用目标名推导，不能用源文件名 src_name：
            # 英文源名（One.of.a.Kind...mkv.cas）与中文落地名
            # （独一无二的浪漫 - S01E02...mkv.cas）不一致，用源名匹配必然查不到产出。
            real_name = _name_without_cas(target_name) or None
            basename = Path(real_name or target_name).stem
        except Exception as err:
            logger.debug(f"CAS扩展名文件整理：解析目标路径失败：{err}")
            return result

        # 唯一判据（二值）：查询 OpenList 目标目录里 CAS 实际产出的视频（短轮询等异步恢复）。
        # 查到 -> 上传成功，历史保留 .cas 路径/名称，但 size 用真实产出文件大小；
        # 查不到 -> 上传失败，返回 None（宿主据此判定失败，不做任何伪造）。
        # 显式传入源文件名的季集号：中间态英文名那次 real/base 都是英文，
        # 靠源名季集号兜底命中网盘中文产出（这是之前季集号兜底没生效的根因）。
        src_se = season_episode_of(src_name)
        output = _find_cas_output(
            self, target_path, basename, real_name=real_name,
            extra_season_episode=src_se, wait=True,
        )
        if output is None:
            # 最后兜底：用本地源文件名再查一次（源文件名含 SxxExx，能与网盘中文产出
            # 按季集号唯一匹配）。覆盖「MP 中间态目标名不匹配」导致的误判失败。
            src_real = _name_without_cas(src_name) or None
            if src_real and src_real.lower() != str(real_name or "").lower():
                logger.debug(
                    f"CAS扩展名文件整理：常规目标名未命中，用源文件名兜底重试：{src_real}"
                )
                output = _find_cas_output(
                    self, target_path, Path(src_real).stem,
                    real_name=src_real, wait=False,
                )
        if output is None:
            logger.warning(
                f"CAS扩展名文件整理：OpenList 目标目录未发现 {target_name} 对应的 CAS 产出视频，"
                "判定上传失败"
            )
            return None

        out_size = getattr(output, "size", None)
        out_name = getattr(output, "name", None) or real_name or target_name
        cas_size = getattr(result, "size", None) if result is not None else None
        _remember_cas_target(target_path, cas_size, basename,
                             real_name=out_name, real_size=out_size,
                             real_mtime=getattr(output, "modify_time", None))

        # 合成上传结果：整理历史（dest / dest_fileitem）保留 .cas 路径/名称，
        # 但 size 用 OpenList 真实产出视频的大小，避免历史只显示 344B 的 .cas。
        # 用 __build_transfer_item 合成（不带 fileid），避免后续身份核对触发 fileid 冲突。
        try:
            from types import SimpleNamespace
            builder = (getattr(self, "_Alist__build_transfer_item", None)
                       or getattr(self, "__build_transfer_item", None))
            source_item = SimpleNamespace(
                type="file", size=out_size,
                modify_time=getattr(output, "modify_time", None), thumbnail=None,
            )
            new_item = None
            if callable(builder):
                new_item = builder(source_item, target_path)
            if new_item is None:
                from app.schemas.file import FileItem
                schema = getattr(type(self), "schema", None)
                storage_value = getattr(schema, "value", "alist") if schema is not None else "alist"
                new_item = FileItem(
                    storage=storage_value, type="file", path=target_path.as_posix(),
                    name=target_name, basename=Path(target_name).stem,
                    extension=Path(target_name).suffix[1:] or None,
                    size=out_size, modify_time=getattr(output, "modify_time", None),
                )
            # 保留 pending：delete_move_source 核对仍以 frozen 的 .cas 路径查询，
            # 需靠 get_item_strict 兜底返回一致 size 的合成项（核对只看 size/type/fileid）。
            return new_item
        except Exception as err:
            logger.warning(f"CAS扩展名文件整理：用 .cas 路径合成上传结果失败：{err}")
            return result

    def get_item_strict_with_cas(self, path: Any, *args, **kwargs):
        result = _orig_alist_get_item_strict(self, path, *args, **kwargs)
        if result is not None or not _upload_fallback_enabled or path is None:
            return result

        # 与 upload 一致的双条件：仅 OpenList 网盘 + .cas 路径才做兜底，
        # 本地严格查询、非 .cas 路径一律交回原生结果。
        path_str = str(path)
        if not path_str.lower().endswith(f".{DEFAULT_EXT}"):
            return result
        if not _is_openlist_storage(self):
            return result
        pending = _get_cas_pending(path)
        # 关键：只对本插件 upload 过并登记的 .cas 路径兜底。
        # 没有 pending 说明不是我们上传的（或尚未上传），立即返回，绝不轮询目录，
        # 否则宿主任何一次普通 .cas 严格查询都会触发 12 轮扫描造成刷屏。
        if not pending:
            return result

        # 优先复用 upload 阶段已查到的真实产出，不再重新列目录（避免重复查询/刷屏）
        real_name = pending.get("real_name")
        real_size = pending.get("real_size")
        if real_name and isinstance(real_size, int) and real_size > 0:
            size = real_size
            modify_time = pending.get("real_mtime")
        else:
            # 罕见：pending 存在但无缓存产出，做一次非轮询查询（wait=False）
            output = _find_cas_output(
                self, path, pending.get("basename") or Path(path_str).stem,
                real_name=real_name, wait=False,
            )
            if output is None:
                return None
            size = getattr(output, "size", None) or pending.get("size")
            modify_time = getattr(output, "modify_time", None)
            real_name = getattr(output, "name", None) or real_name

        # 合成 .cas FileItem：size 必须与核对方的 expected 一致，否则身份核对失败
        from types import SimpleNamespace
        src = SimpleNamespace(
            type="file",
            size=size,
            modify_time=modify_time,
            thumbnail=None,
        )
        target_path = Path(path_str)
        builder = (getattr(self, "_Alist__build_transfer_item", None)
                   or getattr(self, "__build_transfer_item", None))
        item = None
        if callable(builder):
            item = builder(src, target_path)
        if item is None:
            try:
                from app.schemas.file import FileItem
                schema = getattr(type(self), "schema", None)
                storage_value = getattr(schema, "value", "alist") if schema is not None else "alist"
                item = FileItem(
                    storage=storage_value,
                    type="file",
                    path=target_path.as_posix(),
                    name=target_path.name,
                    basename=target_path.stem,
                    extension=DEFAULT_EXT,
                    size=size,
                    modify_time=modify_time,
                )
            except Exception as err:
                logger.warning(f"CAS扩展名文件整理：严格查询兜底合成文件项失败：{err}")
                return None
        # 核对已收口，主动清理登记，避免同一路径后续整理读到旧 size
        _forget_cas_target(path)
        logger.debug(
            f"CAS扩展名文件整理：{path_str} 核对通过（凭产出视频 {real_name} 合成文件项）"
        )
        return item

    # 标记新 wrapper 指向其包装的原始函数，供下次热更新重装时解引用
    setattr(upload_with_cas_fallback, _CAS_ORIG_ATTR, base_upload)
    Alist.upload = upload_with_cas_fallback
    if _orig_alist_get_item_strict is not None:
        setattr(get_item_strict_with_cas, _CAS_ORIG_ATTR, base_strict)
        Alist.get_item_strict = get_item_strict_with_cas
    _alist_upload_patched = True


class CasFileExtender(_PluginBase):
    # 插件元信息
    plugin_name = "CAS扩展名文件整理"
    plugin_desc = "把 .cas 注入 MoviePilot 视频白名单，刷新整理链扩展名缓存；上传后以 OpenList 目录里能否查到 CAS 产出的真实视频作为上传成败的唯一判据（查到=成功并显示真实文件名/大小，查不到=失败），修复秒传后上传/核对误报。"
    plugin_icon = "Moviepilot_A.png"
    plugin_version = "1.63"
    plugin_author = "gldl137"
    plugin_author_url = "https://github.com/gldl137/MoviePilot-Plugins"
    plugin_config_prefix = "casfileextender_"
    plugin_order = 27
    auth_level = 1

    _enabled: bool = False
    _keep_inner_ext: bool = True
    _upload_fallback: bool = True
    _source_dirs: str = ""
    _delete_cas_on_delete: bool = False
    _delete_cas_on_skip: bool = False

    def init_plugin(self, config: dict = None):
        global _upload_fallback_enabled, _delete_cas_on_delete, _delete_cas_on_skip, _emby_patch_scheduled
        cfg = config or {}
        self._enabled = bool(cfg.get("enabled", False))
        self._keep_inner_ext = bool(cfg.get("keep_inner_ext", True))
        self._upload_fallback = bool(cfg.get("upload_fallback", True))
        self._source_dirs = str(cfg.get("source_dirs", "") or "")
        self._delete_cas_on_delete = bool(cfg.get("delete_cas_on_delete", False))
        self._delete_cas_on_skip = bool(cfg.get("delete_cas_on_skip", False))
        # 兜底开关由插件启用状态共同决定：插件禁用时绝不动宿主 upload
        _upload_fallback_enabled = self._enabled and self._upload_fallback
        # 删除联动只受插件启用状态和新开关控制，与来源目录白名单无关
        _delete_cas_on_delete = self._enabled and self._delete_cas_on_delete
        _delete_cas_on_skip = self._enabled and self._delete_cas_on_skip
        # 由插件启用状态决定是否启用过滤；禁用时已安装的类级补丁全部放行
        _set_source_dirs(self._source_dirs, self._enabled)
        if not self._enabled:
            return
        # 给整理链/目录监控的 .cas 判定加来源目录过滤（幂等，支持热更新）
        _patch_cas_path_filter()
        # 删除文件后联动删 .cas（幂等；具体是否执行由模块开关实时控制）
        _patch_storage_delete()
        # Emby 同步删除插件先清历史再直接删文件，需在其删除前抢先处理 CAS
        if not _patch_emby_sync_delete() and not _emby_patch_scheduled:
            _emby_patch_scheduled = True
            threading.Timer(2, _retry_patch_emby_sync_delete, args=(1,)).start()
        # MP 自动跳过整理时删 .cas 源文件（hook 日志器，幂等）
        _patch_logger_for_skip_delete()
        # 启动横幅（INFO）：让日志页能直接确认当前加载的版本与匹配策略，
        # 避免「已更新但仍是旧代码」难以判断。平时只此一条，不刷屏。
        logger.info(
            f"CAS扩展名文件整理：v{self.plugin_version} 已加载（上传 .cas 到 OpenList 后，"
            "按目标文件名匹配网盘真实产出判定成败）"
        )
        # 启用时刷新各处扩展名缓存（.cas 识别是全局行为，但受启用开关控制）
        _inject_media_ext()
        # 让 .mkv.cas 按 .mkv 解析剧名/季集，否则重命名模板的剧名目录和 Season 目录为空
        _patch_meta_info_path()
        _patch_transfer_chain()
        _refresh_native_monitor()
        # Monitor 可能晚于插件启动，后台重试直到刷新成功
        threading.Thread(target=_background_refresh_monitor, daemon=True).start()
        # 为 OpenList 上传/严格查询加 .cas 秒传兜底（类级 patch，幂等）
        if self._upload_fallback:
            _patch_alist_upload()

    # ---------------- 宿主基类要求 ----------------

    def get_state(self) -> bool:
        """卡片绿点状态：只有插件启用时才亮。"""
        return self._enabled

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        """启用开关、保留视频扩展名、上传回查兜底与删除联动开关。"""
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "enabled",
                                            "label": "启用插件",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "keep_inner_ext",
                                            "label": "保留视频扩展名",
                                            "hint": "整理重命名时把 .mkv.cas 的内层视频扩展名（如 .mkv）补回，避免被改成 .cas",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "upload_fallback",
                                            "label": "秒传核对兜底",
                                            "hint": "上传 .cas 后查询 OpenList 目标目录里 CAS 实际产出的视频，以网盘真实文件判断秒传是否成功、并用其真实大小显示归档；查不到才判定失败（不读 .cas 内容、不伪造）。修复「上传 alist 失败」及跨存储 move 核对冲突转人工复核",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "delete_cas_on_delete",
                                            "label": "同步删除cas文件",
                                            "hint": "删除文件时无脑清理同目录 .cas：删除文件取父目录、删除目录取自身，把该目录下所有 .cas 直接删除；兼容 Emby 同步删除云盘。不递归子目录，不删非 .cas 文件。默认关闭。",
                                        },
                                    }
                                ],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 4},
                                "content": [
                                    {
                                        "component": "VSwitch",
                                        "props": {
                                            "model": "delete_cas_on_skip",
                                            "label": "转移跳过时删除 CAS 源文件",
                                            "hint": "MoviePilot 判定 .cas 已整理过或没有匹配到集数定位模板而跳过整理时，自动删除日志中命中的 .cas 源文件；不会删除非 .cas 文件。默认关闭。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12},
                                "content": [
                                    {
                                        "component": "VTextarea",
                                        "props": {
                                            "model": "source_dirs",
                                            "label": "来源目录白名单（本地资源目录，每行一个）",
                                            "hint": "填 MoviePilot 里设置的完整来源目录路径，如 /downloads/cas；只有该目录及其子目录下的 .cas 才支持 CAS 整理。留空表示不授权任何目录，所有 .cas 都不参与 CAS 整理。",
                                            "rows": 4,
                                            "placeholder": "/downloads/cas\n/downloads/tgarchives",
                                        },
                                    }
                                ],
                            }
                        ],
                    }
                ],
            }
        ], {
            "enabled": False,
            "keep_inner_ext": True,
            "upload_fallback": True,
            "delete_cas_on_delete": False,
            "delete_cas_on_skip": False,
            "source_dirs": "",
        }

    def get_page(self) -> Optional[List[dict]]:
        """无自定义详情页（与系统命令屏蔽一致：点击卡片直接进设置）。"""
        pass

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_command(self) -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        return []

    # ---------------- 整理重命名 Hook ----------------
    # 场景：源文件形如 `xxx.mkv.cas`，MoviePilot 整理时把扩展名算成 `.cas`，
    # 导致目标文件名丢掉内层 `.mkv`。这里在重命名渲染前后把扩展名补回成 `.mkv.cas`。

    @staticmethod
    def _cas_inner_video_ext(source_item: Any, source_path: Any) -> Optional[str]:
        """从 .cas 源文件名提取内层视频扩展名（如 `xxx.mkv.cas` -> `.mkv`）。"""
        name = ""
        if source_item is not None:
            name = getattr(source_item, "name", "") or ""
        if not name and source_path:
            name = Path(str(source_path)).name
        name = str(name or "").strip()
        if not name.lower().endswith(f".{DEFAULT_EXT}"):
            return None
        base = name[: -len(DEFAULT_EXT) - 1]  # 去掉末尾 .cas
        inner = Path(base).suffix.lower()
        if not inner:
            return None
        # 已知视频扩展名，或纯字母的未知内层扩展名（容错未来格式）；
        # 含数字的内层名（如 2160p）视为分辨率标签而非扩展名，不保留。
        if inner in INNER_VIDEO_EXTS or (inner[1:].isalpha() and 1 <= len(inner) - 1 <= 8):
            return inner
        return None

    if _EVENT_OK and getattr(ChainEventType, "TransferRenameBuild", None) is not None:

        @eventmanager.register(ChainEventType.TransferRenameBuild)
        def on_transfer_rename_build(self, event: Event) -> None:
            """渲染前把 rename_dict['fileExt'] 从 `.cas` 改为 `.mkv.cas`。"""
            if not self._enabled:
                return
            if not self._keep_inner_ext:
                return
            data = event.event_data
            if not data:
                return
            source_path = getattr(data, "source_path", None) or getattr(
                getattr(data, "source_item", None), "path", None)
            if source_path and not _is_cas_source_allowed(source_path):
                return
            inner = self._cas_inner_video_ext(
                getattr(data, "source_item", None), getattr(data, "source_path", None)
            )
            if not inner:
                return
            rename_dict = getattr(data, "rename_dict", None)
            if not isinstance(rename_dict, dict):
                return
            old = str(rename_dict.get("fileExt") or "")
            new = f"{inner}.{DEFAULT_EXT}"
            if old.lower() != new.lower():
                rename_dict["fileExt"] = new
                logger.info(f"CAS扩展名文件整理：重命名扩展名 {old or '空'} -> {new}")

    if _EVENT_OK and getattr(ChainEventType, "TransferRename", None) is not None:

        @eventmanager.register(ChainEventType.TransferRename)
        def on_transfer_rename(self, event: Event) -> None:
            """渲染后兜底：若最终文件名仍以 `.cas` 结尾，补回内层视频扩展名。"""
            if not self._enabled:
                return
            if not self._keep_inner_ext:
                return
            data = event.event_data
            if not data:
                return
            source_path = getattr(data, "source_path", None) or getattr(
                getattr(data, "source_item", None), "path", None)
            if source_path and not _is_cas_source_allowed(source_path):
                return
            render_str = str(getattr(data, "render_str", "") or "")
            if not render_str.lower().endswith(f".{DEFAULT_EXT}"):
                return
            inner = self._cas_inner_video_ext(
                getattr(data, "source_item", None), getattr(data, "source_path", None)
            )
            if not inner:
                return
            if render_str.lower().endswith(f"{inner}.{DEFAULT_EXT}"):
                return  # 已是 .mkv.cas，无需再补
            new_str = render_str[: -len(DEFAULT_EXT) - 1] + f"{inner}.{DEFAULT_EXT}"
            data.updated = True
            data.updated_str = new_str
            data.source = "CAS扩展名文件整理"
            logger.info(f"CAS扩展名文件整理：修正目标文件名 {render_str} -> {new_str}")

    def stop_service(self):
        pass
