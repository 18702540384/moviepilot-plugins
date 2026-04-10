import os
import platform
import threading
import traceback
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, NamedTuple, Optional, Tuple

from watchdog.events import FileSystemEventHandler
from watchdog.observers.polling import PollingObserver

from app.core.event import eventmanager
from app.db.transferhistory_oper import TransferHistoryOper
from app.log import logger
from app.plugins import _PluginBase
from app.schemas import NotificationType
from app.schemas.types import EventType

state_lock = threading.Lock()
task_lock = threading.Lock()


class FileInfo(NamedTuple):
    inode: int
    updated_at: datetime


@dataclass
class DeleteTask:
    link_path: str
    deleted_inode: int
    created_at: datetime


class LinkDeleteHandler(FileSystemEventHandler):
    def __init__(self, plugin: Any, role: str, **kwargs):
        super().__init__(**kwargs)
        self.plugin = plugin
        self.role = role

    def on_created(self, event):
        if event.is_directory:
            return
        self.plugin.add_state(Path(event.src_path))

    def on_moved(self, event):
        src_path = Path(event.src_path)
        self.plugin.remove_state(src_path, recursive=event.is_directory)
        if not event.is_directory:
            self.plugin.add_state(Path(event.dest_path))

    def on_deleted(self, event):
        path = Path(event.src_path)
        if self.role == "links":
            if event.is_directory:
                self.plugin.handle_link_dir_deleted(path)
            else:
                self.plugin.handle_link_file_deleted(path)
        self.plugin.remove_state(path, recursive=event.is_directory)


class FnMediaCascade(_PluginBase):
    plugin_name = "飞牛影视联动删除"
    plugin_desc = "监听 links 目录文件删除事件，联动删除 downloads 源文件（适配飞牛影视）"
    plugin_icon = "Ombi_A.png"
    plugin_version = "2.0.0"
    plugin_author = "NexMilo"
    author_url = ""
    plugin_config_prefix = "fnmediacascade_"
    plugin_order = 12
    auth_level = 1

    SCRAPE_EXTENSIONS = {
        ".nfo", ".xml", ".jpg", ".jpeg", ".png", ".webp", ".tbn", ".fanart",
        ".gif", ".bmp", ".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt",
        ".sup", ".pgs", ".smi", ".rt", ".sbv",
    }

    _enabled = False
    _notify = False
    _delete_torrents = True
    _delete_history = True
    _cleanup_link_scrape = True
    _delay_seconds = 30
    _link_dirs = ""
    _source_dirs = ""

    _observers: List[Any] = []
    _worker_thread: Optional[threading.Thread] = None
    _stop_event: Optional[threading.Event] = None
    _transferhistory = None

    file_state: Dict[str, FileInfo] = {}
    pending_tasks: Dict[str, DeleteTask] = {}

    @staticmethod
    def __choose_observer():
        system = platform.system()
        try:
            if system == "Linux":
                from watchdog.observers.inotify import InotifyObserver
                return InotifyObserver()
            if system == "Darwin":
                from watchdog.observers.fsevents import FSEventsObserver
                return FSEventsObserver()
            if system == "Windows":
                from watchdog.observers.read_directory_changes import WindowsApiObserver
                return WindowsApiObserver()
        except Exception as err:
            logger.warn(f"监控后端回退到轮询模式: {err}")
        return PollingObserver()

    def init_plugin(self, config: dict = None):
        self.stop_service()
        self._transferhistory = TransferHistoryOper()

        conf = config or {}
        self._enabled = bool(conf.get("enabled", False))
        self._notify = bool(conf.get("notify", False))
        self._delete_torrents = bool(conf.get("delete_torrents", True))
        self._delete_history = bool(conf.get("delete_history", True))
        self._cleanup_link_scrape = bool(conf.get("cleanup_link_scrape", True))
        delay_seconds = conf.get("delay_seconds", 30) or 30
        self._delay_seconds = max(5, min(300, int(delay_seconds)))
        self._link_dirs = conf.get("link_dirs") or "/media/links"
        self._source_dirs = conf.get("source_dirs") or "/media/downloads"

        if not self._enabled:
            logger.info("飞牛影视联动删除插件未启用")
            return

        self.file_state = self._build_state(self.all_dirs())
        logger.info(
            f"飞牛影视联动删除索引完成: 共 {len(self.file_state)} 个文件，"
            f"links={self.link_dirs()}，sources={self.source_dirs()}"
        )

        for link_dir in self.link_dirs():
            self._start_watch(link_dir, "links")
        for source_dir in self.source_dirs():
            self._start_watch(source_dir, "source")

        self._stop_event = threading.Event()
        self._worker_thread = threading.Thread(target=self._worker_loop, daemon=True)
        self._worker_thread.start()
        logger.info(f"飞牛影视联动删除已启动，延迟 {self._delay_seconds} 秒")

    def get_state(self) -> bool:
        return self._enabled

    @staticmethod
    def get_command() -> List[Dict[str, Any]]:
        return []

    def get_api(self) -> List[Dict[str, Any]]:
        return []

    def get_service(self) -> List[Dict[str, Any]]:
        return []

    def get_form(self) -> Tuple[List[dict], Dict[str, Any]]:
        return [
            {
                "component": "VForm",
                "content": [
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "enabled", "label": "启用插件"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "notify", "label": "发送通知"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "delete_torrents", "label": "联动删种"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "delete_history", "label": "删除转移记录"}}],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VSwitch", "props": {"model": "cleanup_link_scrape", "label": "清理刮削文件"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 3},
                                "content": [{"component": "VTextField", "props": {"model": "delay_seconds", "label": "延迟秒数", "type": "number", "min": 5, "max": 300}}],
                            },
                        ],
                    },
                    {
                        "component": "VRow",
                        "content": [
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{"component": "VTextarea", "props": {"model": "link_dirs", "rows": 3, "label": "links 监听目录", "placeholder": "/media/links"}}],
                            },
                            {
                                "component": "VCol",
                                "props": {"cols": 12, "md": 6},
                                "content": [{"component": "VTextarea", "props": {"model": "source_dirs", "rows": 3, "label": "downloads 源目录", "placeholder": "/media/downloads"}}],
                            },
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
                                        "component": "VAlert",
                                        "props": {
                                            "type": "info",
                                            "variant": "tonal",
                                            "text": "监听 links 目录中的文件删除事件（如飞牛影视删除操作），"
                                                    "通过 inode 匹配找到 downloads 中的源文件并联动删除。"
                                                    "source 目录也需配置，用于建立 inode 索引。",
                                        },
                                    }
                                ],
                            }
                        ],
                    },
                ],
            }
        ], {
            "enabled": False,
            "notify": False,
            "delete_torrents": True,
            "delete_history": True,
            "cleanup_link_scrape": True,
            "delay_seconds": 30,
            "link_dirs": "/media/links",
            "source_dirs": "/media/downloads",
        }

    def get_page(self) -> List[dict]:
        history = self.get_data("history") or []
        if not history:
            return [{"component": "div", "text": "暂无删除记录", "props": {"class": "text-center"}}]
        cards = []
        for item in history[:20]:
            cards.append({
                "component": "VCard",
                "content": [
                    {"component": "VCardTitle", "text": item.get("link_path") or "未知路径"},
                    {"component": "VCardText", "text": f"已删除源文件: {len(item.get('deleted_sources') or [])}"},
                    {"component": "VCardText", "text": f"时间: {item.get('time') or ''}"},
                ],
            })
        return [{"component": "div", "props": {"class": "grid gap-3"}, "content": cards}]

    def stop_service(self):
        if self._stop_event:
            self._stop_event.set()
        if self._worker_thread and self._worker_thread.is_alive():
            self._worker_thread.join(timeout=3)
        self._worker_thread = None
        self._stop_event = None

        for observer in self._observers:
            try:
                observer.stop()
                observer.join(timeout=3)
            except Exception as err:
                logger.error(f"停止监控器失败: {err}")
        self._observers = []

        with task_lock:
            self.pending_tasks = {}
        with state_lock:
            self.file_state = {}

    # --- directory helpers ---

    def link_dirs(self) -> List[str]:
        return self._parse_dirs(self._link_dirs)

    def source_dirs(self) -> List[str]:
        return self._parse_dirs(self._source_dirs)

    def all_dirs(self) -> List[str]:
        return self.link_dirs() + self.source_dirs()

    @staticmethod
    def _parse_dirs(raw: str) -> List[str]:
        return [line.strip() for line in (raw or "").splitlines() if line.strip()]

    # --- watchdog ---

    def _start_watch(self, watch_dir: str, role: str):
        if not os.path.exists(watch_dir):
            logger.warning(f"跳过不存在的监控目录: {watch_dir}")
            return
        observer = self.__choose_observer()
        observer.schedule(LinkDeleteHandler(self, role=role), watch_dir, recursive=True)
        observer.daemon = True
        observer.start()
        self._observers.append(observer)
        logger.info(f"开始监控 {role} 目录: {watch_dir}")

    # --- state index ---

    def _build_state(self, dirs: List[str]) -> Dict[str, FileInfo]:
        result: Dict[str, FileInfo] = {}
        now = datetime.now()
        for base in dirs:
            if not os.path.exists(base):
                continue
            for root, _, files in os.walk(base):
                for name in files:
                    path = Path(root) / name
                    try:
                        stat_info = path.stat()
                    except FileNotFoundError:
                        continue
                    except Exception:
                        continue
                    result[str(path)] = FileInfo(inode=stat_info.st_ino, updated_at=now)
        return result

    def add_state(self, path: Path):
        try:
            if not path.exists() or not path.is_file():
                return
            stat_info = path.stat()
        except Exception:
            return
        with state_lock:
            self.file_state[str(path)] = FileInfo(inode=stat_info.st_ino, updated_at=datetime.now())

    def remove_state(self, path: Path, recursive: bool = False):
        with state_lock:
            if recursive:
                prefix = str(path).rstrip("/") + "/"
                stale = [key for key in self.file_state if key == str(path) or key.startswith(prefix)]
                for key in stale:
                    self.file_state.pop(key, None)
            else:
                self.file_state.pop(str(path), None)

    # --- deletion event handlers ---

    def handle_link_file_deleted(self, file_path: Path):
        if file_path.suffix.lower() in self.SCRAPE_EXTENSIONS:
            return
        with state_lock:
            file_info = self.file_state.get(str(file_path))
        if not file_info:
            logger.info(f"文件未建立索引，跳过: {file_path}")
            return
        if self._cleanup_link_scrape:
            self._delete_link_sidecars(file_path)
        self._enqueue_task(str(file_path), file_info.inode)

    def handle_link_dir_deleted(self, dir_path: Path):
        prefix = str(dir_path).rstrip("/") + "/"
        tasks: List[Tuple[str, int]] = []
        with state_lock:
            for path, info in self.file_state.items():
                if not path.startswith(prefix):
                    continue
                path_obj = Path(path)
                if not self._is_in_dirs(path_obj, self.link_dirs()):
                    continue
                if path_obj.suffix.lower() in self.SCRAPE_EXTENSIONS:
                    continue
                tasks.append((path, info.inode))
        if not tasks:
            logger.info(f"删除目录下没有已索引的可处理文件: {dir_path}")
            return
        logger.info(f"已捕获删除目录 {dir_path}，命中文件 {len(tasks)} 个")
        for path, inode in tasks:
            self._enqueue_task(path, inode)

    def _enqueue_task(self, link_path: str, deleted_inode: int):
        with task_lock:
            if link_path in self.pending_tasks:
                return
            self.pending_tasks[link_path] = DeleteTask(
                link_path=link_path,
                deleted_inode=deleted_inode,
                created_at=datetime.now(),
            )
        logger.info(f"已加入联动删除队列: {link_path}")

    # --- worker ---

    def _worker_loop(self):
        while self._stop_event and not self._stop_event.wait(2):
            due: List[DeleteTask] = []
            now = datetime.now()
            with task_lock:
                for key, task in list(self.pending_tasks.items()):
                    if (now - task.created_at).total_seconds() >= self._delay_seconds:
                        due.append(task)
                        self.pending_tasks.pop(key, None)
            for task in due:
                try:
                    self._process_task(task)
                except Exception as err:
                    logger.error(f"处理删除任务失败: {task.link_path}，错误: {err} - {traceback.format_exc()}")

    def _process_task(self, task: DeleteTask):
        link_path = Path(task.link_path)
        if link_path.exists():
            logger.info(f"路径已恢复，跳过联动删除: {link_path}")
            return

        # 优先通过转移记录查找源文件
        candidates = self._find_source_by_history(link_path)
        # fallback: inode 匹配
        if not candidates:
            with state_lock:
                candidates = [
                    path for path, info in self.file_state.items()
                    if info.inode == task.deleted_inode and self._is_in_dirs(Path(path), self.source_dirs())
                ]

        deleted_sources: List[str] = []
        for source in candidates:
            src_path = Path(source)
            if not src_path.exists():
                self.remove_state(src_path)
                continue
            try:
                logger.info(f"联动删除源文件: {src_path}")
                src_path.unlink()
                deleted_sources.append(str(src_path))
                self.remove_state(src_path)
                if self._delete_history:
                    self._delete_transfer_history(src_path, link_path)
                if self._delete_torrents:
                    eventmanager.send_event(EventType.DownloadFileDeleted, {"src": str(src_path)})
                self._cleanup_empty_dirs(src_path.parent)
            except FileNotFoundError:
                self.remove_state(src_path)
            except Exception as err:
                logger.error(f"联动删除源文件失败 {src_path}: {err}")

        if deleted_sources:
            self._record_history(link_path, deleted_sources)
            if self._notify:
                self.post_message(
                    mtype=NotificationType.Plugin,
                    title="飞牛影视联动删除",
                    text=f"{link_path}\n已删除 {len(deleted_sources)} 个源文件",
                )
        else:
            logger.info(f"未找到匹配的源文件，inode={task.deleted_inode}，links文件={link_path}")

    # --- source lookup ---

    def _find_source_by_history(self, link_path: Path) -> List[str]:
        try:
            h = self._transferhistory.get_by_dest(str(link_path))
            if h and h.src:
                return [h.src]
        except Exception:
            pass
        return []

    def _delete_transfer_history(self, src_path: Path, link_path: Path):
        try:
            h = self._transferhistory.get_by_src(str(src_path))
            if h:
                self._transferhistory.delete(h.id)
        except Exception:
            pass
        try:
            h = self._transferhistory.get_by_dest(str(link_path))
            if h:
                self._transferhistory.delete(h.id)
        except Exception:
            pass

    # --- cleanup helpers ---

    def _delete_link_sidecars(self, file_path: Path):
        parent = file_path.parent
        if not parent.exists():
            return
        stem = file_path.stem
        for candidate in parent.iterdir():
            if not candidate.is_file():
                continue
            if candidate.suffix.lower() not in self.SCRAPE_EXTENSIONS:
                continue
            if not candidate.name.startswith(stem):
                continue
            try:
                candidate.unlink()
                self.remove_state(candidate)
                logger.info(f"删除 links 侧刮削文件: {candidate}")
            except FileNotFoundError:
                self.remove_state(candidate)
            except Exception:
                pass

    def _cleanup_empty_dirs(self, start_dir: Path):
        current = start_dir
        source_roots = [Path(p) for p in self.source_dirs()]
        link_roots = [Path(p) for p in self.link_dirs()]
        all_roots = source_roots + link_roots
        while current and current.exists():
            if any(current == root for root in all_roots):
                break
            try:
                next(current.iterdir())
                break
            except StopIteration:
                try:
                    current.rmdir()
                    logger.info(f"已清理空目录: {current}")
                except Exception:
                    break
            current = current.parent

    def _record_history(self, link_path: Path, deleted_sources: List[str]):
        history = self.get_data("history") or []
        history.insert(0, {
            "link_path": str(link_path),
            "deleted_sources": deleted_sources,
            "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        })
        self.save_data("history", history[:50])

    @staticmethod
    def _safe_commonpath(path_a: str, path_b: str) -> bool:
        try:
            return os.path.commonpath([os.path.realpath(path_a), os.path.realpath(path_b)]) == os.path.realpath(path_b)
        except Exception:
            return False

    def _is_in_dirs(self, path: Path, dirs: List[str]) -> bool:
        path_str = str(path)
        for base in dirs:
            if self._safe_commonpath(path_str, base):
                return True
        return False
