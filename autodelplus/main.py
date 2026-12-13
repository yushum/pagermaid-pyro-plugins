"""
PagerMaid-Pyro 自动删除消息插件 (autodel)

功能：
  - 设置当前聊天 / 全局的消息自动删除定时
  - 将特定聊天排除在全局规则之外（解决"全局开、个别关"的需求）
  - 通过 -c 远程管理任意聊天的规则（无需在目标聊天内执行命令）
  - 查看所有设置的统一状态面板

优先级规则：
  聊天专属定时 > 排除标记 > 全局定时

存储设计：
  autodel.{cid}            → int   聊天/全局定时（秒）
  autodel.excl.{cid}       → True  排除标记
  autodel.job.{cid}.{mid}  → dict  单条待删任务（运行期以内存为权威态，
                                    DB 仅用于重启恢复，每条消息只产生一次小键写入）
"""

import asyncio
import contextlib
import heapq
import time
from collections import Counter, OrderedDict
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from sqlitedict import SqliteDict
from pyrogram import errors as pyrogram_errors, filters
from pyrogram.errors import FloodWait
from pyrogram.handlers import MessageHandler
from pyromod.utils import mod_filters

from pagermaid.common.ignore import ignore_groups_manager
from pagermaid.services import bot, sqlite
from pagermaid.enums import Message
from pagermaid.listener import listener
from pagermaid.hook import Hook
from pagermaid.utils import alias_command, logs


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  常量定义与数据结构
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

_KEY_PREFIX = "autodel"        # 定时器键: autodel.{cid} → int (秒)
_EXCL_PREFIX = "autodel.excl"  # 排除键:   autodel.excl.{cid} → True
_JOB_PREFIX = "autodel.job"    # 任务键:   autodel.job.{cid}.{mid} → dict
_LEGACY_IDX_PREFIX = "autodel.idx"  # 旧版本索引键，迁移时清除
_RESET_KEY = "autodel.reset_pending"
_CLEANUP_BATCH_SIZE = 100
_GLOBAL_CID = 0                # 全局定时使用的虚拟 chat id

# 任务来源（决定 cancel/exclude 时的精确清理范围）
_SOURCE_CHAT = "chat"
_SOURCE_GLOBAL = "global"

_TIME_UNITS = {
    "s": 1, "sec": 1, "second": 1, "seconds": 1,
    "m": 60, "min": 60, "minute": 60, "minutes": 60,
    "h": 3600, "hr": 3600, "hour": 3600, "hours": 3600,
    "d": 86400, "day": 86400, "days": 86400,
}

_MIN_SECONDS = 1
_MAX_SECONDS = 30 * 86400
_MAX_DISPLAY_ITEMS = 20
_DELETE_BATCH_SIZE = 100       # 单次 delete_messages 的最大消息数
_RESTORE_BATCH_SIZE = 100      # 分段读取 SQLite，避免长时间占用事件循环
_MAX_RETRIES = 3               # 未知错误的最大重试次数
_MAX_FLOOD_RETRIES = 10        # FloodWait 重排上限，防止无限循环
_NAME_FETCH_TIMEOUT = 1.5      # 获取聊天名称的超时（秒）
_NAME_FETCH_CONCURRENCY = 5    # 并发获取聊天名称的信号量
_NAME_CACHE_TTL = 300
_NAME_CACHE_LIMIT = 256
_name_cache = OrderedDict()

# 删除失败时应直接放弃任务的 Pyrogram 异常类型（按类型匹配，杜绝字符串嗅探）。
# 使用 getattr 防御性获取，兼容不同 Pyrogram fork 的类名差异。
_DROP_ERRORS = tuple(
    exc for exc in (
        getattr(pyrogram_errors, name, None)
        for name in (
            "MessageDeleteForbidden",  # 无权删除
            "ChatAdminRequired",       # 需要管理员权限
            "ChannelPrivate",          # 已被踢出/频道私有
            "ChannelInvalid",          # 频道无效
            "PeerIdInvalid",           # 聊天 ID 无效
            "MessageIdInvalid",        # 消息已不存在
            "MessageIdsEmpty",         # 消息 ID 列表为空
        )
    ) if exc is not None
)


@dataclass(order=True)
class DeleteJob:
    due_at: int
    chat_id: int = field(compare=False)
    message_id: int = field(compare=False)
    source: str = field(compare=False)  # _SOURCE_CHAT / _SOURCE_GLOBAL
    retry_count: int = field(compare=False, default=0)
    flood_count: int = field(compare=False, default=0)
    finished: bool = field(compare=False, default=False)  # 只剩本地清理，不重复发删除请求

    @property
    def key(self) -> Tuple[int, int]:
        return (self.chat_id, self.message_id)

    def to_dict(self) -> dict:
        return {
            "due_at": self.due_at,
            "source": self.source,
            "retry_count": self.retry_count,
            "flood_count": self.flood_count,
        }

    @classmethod
    def from_dict(cls, cid: int, mid: int, data: dict) -> "DeleteJob":
        due_at = data.get("due_at")
        source = data.get("source", _SOURCE_CHAT)
        retry_count = data.get("retry_count", 0)
        flood_count = data.get("flood_count", 0)
        if (
            type(due_at) is not int
            or due_at < 0
            or source not in (_SOURCE_CHAT, _SOURCE_GLOBAL)
            or type(retry_count) is not int
            or retry_count < 0
            or type(flood_count) is not int
            or flood_count < 0
        ):
            raise ValueError("invalid persisted delete job")
        return cls(due_at, cid, mid, source, retry_count, flood_count)


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  数据操作层（定时器与排除标记）
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _timer_key(cid: int) -> str:
    return f"{_KEY_PREFIX}.{cid}"

def _excl_key(cid: int) -> str:
    return f"{_EXCL_PREFIX}.{cid}"

def _job_key(cid: int, mid: int) -> str:
    return f"{_JOB_PREFIX}.{cid}.{mid}"

def _get_timer(cid: int) -> int:
    value = sqlite.get(_timer_key(cid), 0)
    # 类型防御：外部写入非 int 时视为未设置，避免比较/运算处抛错
    return value if type(value) is int and _MIN_SECONDS <= value <= _MAX_SECONDS else 0

def _set_timer(cid: int, seconds: int) -> None:
    sqlite[_timer_key(cid)] = seconds

def _del_timer(cid: int) -> bool:
    key = _timer_key(cid)
    if key in sqlite:
        del sqlite[key]
        return True
    return False

def _is_excluded(cid: int) -> bool:
    return bool(sqlite.get(_excl_key(cid), False))

def _set_excluded(cid: int, excluded: bool) -> None:
    key = _excl_key(cid)
    if excluded:
        sqlite[key] = True
    elif key in sqlite:
        del sqlite[key]


def _job_table():
    # 只对标准字符串键的 SqliteDict 使用其已有的工作线程和连接；不另开连接或更改事务配置。
    if (isinstance(sqlite, SqliteDict) and sqlite.flag != 'r'
            and sqlite.encode_key(_JOB_PREFIX) == _JOB_PREFIX
            and callable(getattr(sqlite.conn, 'select', None))
            and callable(getattr(sqlite.conn, 'execute', None))):
        return '"' + sqlite.tablename.replace('"', '""') + '"'
    return None


def _restore_pages():
    table = _job_table()
    for prefix in (_JOB_PREFIX, _LEGACY_IDX_PREFIX):
        if not table:
            keys = [k for k in sqlite.keys() if isinstance(k, str) and k.startswith(prefix + '.')]
            for start in range(0, len(keys), _RESTORE_BATCH_SIZE):
                yield keys[start:start + _RESTORE_BATCH_SIZE], None
            continue
        # 键集分页避免 OFFSET 在迁移、删除旧键时跳过任务，也不读取其他插件的值。
        after = prefix
        while True:
            rows = list(sqlite.conn.select(
                f'SELECT key, value FROM {table} WHERE key > ? AND key GLOB ? ORDER BY key LIMIT ?',
                (after, prefix + '.*', _RESTORE_BATCH_SIZE),
            ))
            if not rows:
                break
            after = rows[-1][0]
            page = dict(rows)
            yield page.keys(), page
            if len(rows) < _RESTORE_BATCH_SIZE:
                break


def _settings_keys(include_jobs=False):
    """一次扫描插件键；扫描失败必须上报，不能当作空设置。"""
    timers, excluded, jobs = [], [], []
    for key in sqlite.keys():
        if not isinstance(key, str):
            continue
        if include_jobs and key.startswith((f"{_JOB_PREFIX}.", f"{_LEGACY_IDX_PREFIX}.")):
            jobs.append(key)
            continue
        prefix, _, suffix = key.rpartition(".")
        if prefix not in (_KEY_PREFIX, _EXCL_PREFIX):
            continue
        try:
            cid = int(suffix)
        except ValueError:
            continue
        (timers if prefix == _KEY_PREFIX else excluded).append((key, cid))
    return timers, excluded, jobs


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  参数解析工具
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _extract_chat_target(args: str) -> Tuple[str, List[int]]:
    words = args.split()
    if "-c" not in words:
        return args, []

    if words.count("-c") > 1:
        raise ValueError("只能指定一个 `-c` 标志，多 ID 请用逗号分隔")

    idx = words.index("-c")
    if idx + 1 >= len(words):
        raise ValueError("请在 `-c` 后面指定聊天 ID，如 `-c -100123,-100456`")

    cids_str = words[idx + 1]
    cids = []
    for c in cids_str.split(","):
        if not c.strip():
            continue
        try:
            cid = int(c.strip())
        except ValueError:
            raise ValueError(f"'{c.strip()}' 不是有效的聊天 ID") from None
        if cid == _GLOBAL_CID:
            raise ValueError("聊天 ID 不能为 0；全局操作请显式使用 `global`。")
        if cid not in cids:
            cids.append(cid)

    if not cids:
        raise ValueError("请指定有效的聊天 ID")

    remaining = words[:idx] + words[idx + 2:]
    return " ".join(remaining), cids


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  时间解析与格式化
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def parse_time(text: str) -> int:
    tokens = text.strip().split()

    if not tokens:
        raise ValueError("请输入时间，如 '30 seconds'")

    if len(tokens) % 2 != 0:
        raise ValueError(
            "格式错误：请使用 '数值 单位' 的配对格式\n"
            "例如: 30 seconds 或 1 hours 30 minutes"
        )

    total_seconds = 0
    seen_units = set()

    for i in range(0, len(tokens), 2):
        value_str, unit_str = tokens[i], tokens[i + 1].lower()
        try:
            value = int(value_str)
        except ValueError:
            raise ValueError(f"'{value_str}' 不是有效的数字") from None

        if value < 0:
            raise ValueError(f"时间值不能为负数: {value}")

        if unit_str not in _TIME_UNITS:
            raise ValueError(
                f"未知的时间单位: '{unit_str}'\n"
                "支持: s/seconds, m/minutes, h/hours, d/days"
            )

        base_seconds = _TIME_UNITS[unit_str]
        if base_seconds in seen_units:
            raise ValueError(f"时间单位重复: '{unit_str}'")
        seen_units.add(base_seconds)

        total_seconds += value * base_seconds

    if total_seconds < _MIN_SECONDS:
        raise ValueError(f"总时间不能小于 {_MIN_SECONDS} 秒")
    if total_seconds > _MAX_SECONDS:
        raise ValueError(f"总时间不能超过 {_MAX_SECONDS // 86400} 天")

    return total_seconds


def format_duration(total_seconds: int) -> str:
    if total_seconds <= 0:
        return "0 秒"
    remainder = total_seconds
    parts = []
    for unit_name, unit_secs in [("天", 86400), ("小时", 3600), ("分钟", 60), ("秒", 1)]:
        if remainder >= unit_secs:
            count, remainder = divmod(remainder, unit_secs)
            parts.append(f"{count} {unit_name}")
    return " ".join(parts)


def _get_client(message: Message):
    """获取 Pyrogram Client。Message 上该属性为私有 `_client`，
    不同版本命名可能有差异，逐级回退到 pagermaid 全局 bot 实例。"""
    return getattr(message, "_client", None) or getattr(message, "client", None) or bot


def _escape_md(text: str) -> str:
    """转义聊天标题中的 Markdown 控制字符，防止状态面板被注入格式。"""
    for ch in ("\\", "`", "*", "_", "["):
        text = text.replace(ch, f"\\{ch}")
    return text


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  调度器模块
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def resolve_timer(cid: int) -> Tuple[int, str]:
    """解析生效定时及来源，返回 (秒数, 规则来源)"""
    chat_seconds = _get_timer(cid)
    if chat_seconds > 0:
        return chat_seconds, _SOURCE_CHAT

    if _is_excluded(cid):
        return 0, "none"

    global_seconds = _get_timer(_GLOBAL_CID)
    if global_seconds > 0:
        return global_seconds, _SOURCE_GLOBAL

    return 0, "none"


class AutoDeleteScheduler:
    """堆调度 + 懒删除。

    运行期以内存 (live / job_heap) 为权威态，SQLite 仅承担重启恢复职责：
    每条消息只产生一次 O(1) 的小键写入，不再有全量索引读写。
    唤醒采用 asyncio.Event，规避 wait_for(Condition.wait()) 的取消竞态。
    """

    def __init__(self):
        self.job_heap: List[DeleteJob] = []
        self.live: Dict[Tuple[int, int], DeleteJob] = {}
        self.chat_counts: Counter = Counter()
        self.wakeup = asyncio.Event()
        self.ready = asyncio.Event()
        self.ready.set()
        self.reset_pending = False
        self.reset_lock = asyncio.Lock()
        self.worker_task: Optional[asyncio.Task] = None

    # ── 生命周期 ──

    def ensure_worker(self, client) -> None:
        """幂等启动 worker；若上一个 worker 已死亡则自动拉起新的。"""
        if self.worker_task is not None and not self.worker_task.done():
            return
        if self.worker_task is not None:
            exc = None
            if not self.worker_task.cancelled():
                exc = self.worker_task.exception()
            logs.warning(f"[autodel] 检测到 worker 已退出 (exc={exc!r})，正在重启")
        self.ready.clear()
        self.worker_task = asyncio.create_task(self.worker(client))

    async def init(self) -> None:
        """分批恢复；管理命令等待恢复完成，新消息仍可直接入队。"""
        self.ready.clear()
        if sqlite.get(_RESET_KEY):
            await self.reset()
        for keys, page in _restore_pages():
            for job in self._load_jobs_from_db(keys, page):
                if job.key not in self.live:
                    self.live[job.key] = job
                    self.chat_counts[job.chat_id] += 1
            await asyncio.sleep(0)
        self._rebuild_heap()
        self.ready.set()

    def _load_jobs_from_db(self, keys=None, page=None) -> List[DeleteJob]:
        """加载全部任务；顺带迁移 v1 (含时间戳键) 与清理 v2 遗留索引键。"""
        jobs: List[DeleteJob] = []
        legacy_keys: List[str] = []
        job_prefix = f"{_JOB_PREFIX}."
        idx_prefix = f"{_LEGACY_IDX_PREFIX}."
        try:
            for key in keys if keys is not None else list(sqlite.keys()):
                if not isinstance(key, str):
                    continue
                if key.startswith(job_prefix):
                    parts = key.split(".")
                    if len(parts) == 4:  # v2/v3: autodel.job.{cid}.{mid}
                        try:
                            cid, mid = int(parts[2]), int(parts[3])
                            data = sqlite.decode(page[key]) if page is not None else sqlite.get(key)
                            if cid == _GLOBAL_CID or mid <= 0 or not isinstance(data, dict):
                                raise ValueError
                            jobs.append(DeleteJob.from_dict(cid, mid, data))
                        except ValueError:
                            logs.warning(f"[autodel] 已清理损坏的任务键: {key}")
                            legacy_keys.append(key)
                    elif len(parts) == 5:  # v1: autodel.job.{ts}.{cid}.{mid}
                        try:
                            ts, cid, mid = int(parts[2]), int(parts[3]), int(parts[4])
                            if ts < 0 or cid == _GLOBAL_CID or mid <= 0:
                                raise ValueError
                        except ValueError:
                            logs.warning(f"[autodel] 已清理损坏的旧任务键: {key}")
                            legacy_keys.append(key)
                            continue
                        job = DeleteJob(due_at=ts, chat_id=cid,
                                        message_id=mid, source=_SOURCE_CHAT)
                        if job.key not in self.live and _job_key(cid, mid) not in sqlite:
                            jobs.append(job)
                            sqlite[_job_key(cid, mid)] = job.to_dict()
                        legacy_keys.append(key)
                    else:
                        logs.warning(f"[autodel] 已清理无法识别的任务键: {key}")
                        legacy_keys.append(key)
                elif key.startswith(idx_prefix):
                    legacy_keys.append(key)  # v2 索引结构已废弃
        except Exception as e:
            logs.error(f"[autodel] 恢复任务时发生异常: {e}", exc_info=True)
            raise
        for key in legacy_keys:
            with contextlib.suppress(KeyError):
                del sqlite[key]
        if legacy_keys:
            logs.info(f"[autodel] 已迁移/清理 {len(legacy_keys)} 个旧版本存储键")
        return jobs

    # ── 任务增删 ──

    def _rebuild_heap(self) -> None:
        # 仅在恢复或分发已退出后使用，此时没有在途任务。
        self.job_heap = list(self.live.values())
        heapq.heapify(self.job_heap)

    def _compact_heap(self) -> None:
        if len(self.job_heap) > max(128, 2 * len(self.live)):
            # 取消可能发生在网络请求中；不要把已出堆的在途任务重新放入。
            self.job_heap = [job for job in self.job_heap if self.live.get(job.key) is job]
            heapq.heapify(self.job_heap)

    def add_job(self, job: DeleteJob) -> bool:
        key = job.key
        if key not in self.live:
            self.chat_counts[job.chat_id] += 1
        self.live[key] = job
        heapq.heappush(self.job_heap, job)
        self._compact_heap()
        self.wakeup.set()
        sqlite[_job_key(job.chat_id, job.message_id)] = job.to_dict()
        return True

    def _db_del(self, keys):
        table = _job_table() if len(keys) > 1 else None
        if table:
            placeholders = ','.join('?' for _ in keys)
            sqlite.conn.execute(f'DELETE FROM {table} WHERE key IN ({placeholders})', keys)
            if sqlite.autocommit:
                sqlite.commit()
        else:
            for key in keys:
                with contextlib.suppress(KeyError):
                    del sqlite[key]

    def _finish_jobs(self, jobs):
        current = [j for j in jobs if self.live.get(j.key) is j]
        if not current:
            return
        for job in current:
            job.finished = True
        self._db_del([_job_key(*j.key) for j in current])
        for job in current:
            del self.live[job.key]
            self.chat_counts[job.chat_id] -= 1
            if not self.chat_counts[job.chat_id]:
                del self.chat_counts[job.chat_id]

    def _finish_job(self, job: DeleteJob) -> None:
        self._finish_jobs([job])

    def _retry_jobs(self, retries):
        updates = {}
        now = int(time.time())
        for job, delay in retries:
            if not job.finished and self.live.get(job.key) is job:
                job.due_at = now + delay
                heapq.heappush(self.job_heap, job)
                updates[_job_key(*job.key)] = job.to_dict()
        if updates:
            self.wakeup.set()
            sqlite.update(updates)

    def _retry_job(self, job: DeleteJob, delay: int) -> None:
        self._retry_jobs([(job, delay)])

    async def remove_jobs(self, cids: Optional[List[int]] = None,
                          source: Optional[str] = None) -> int:
        """按聊天与来源精确清理排队任务。

        cids=None 表示所有聊天；source=None 表示不限来源。
        堆中残留的条目由懒删除（live 身份校验）自然失效。
        """
        cid_set = set(cids) if cids is not None else None
        victims = [
            job for job in self.live.values()
            if (cid_set is None or job.chat_id in cid_set)
            and (source is None or job.source == source)
        ]
        # 首次让出控制权前禁止整批再分发；清理时按对象身份保护同键新任务。
        for job in victims:
            job.finished = True
        try:
            for start in range(0, len(victims), _CLEANUP_BATCH_SIZE):
                if start:
                    await asyncio.sleep(0)
                self._finish_jobs(victims[start:start + _CLEANUP_BATCH_SIZE])
        finally:
            if victims:
                self._compact_heap()
                self.wakeup.set()
        return len(victims)

    async def reset(self) -> Tuple[int, int, int]:
        """先持久化重置意图；中途退出或清理失败时，下次启动先补清再恢复。"""
        if self.reset_lock.locked():
            raise RuntimeError("正在重置")
        async with self.reset_lock:
            sqlite[_RESET_KEY] = True
            self.reset_pending = True
            return await self._finish_reset()

    async def _finish_reset(self) -> Tuple[int, int, int]:
        self.job_heap.clear()
        self.live.clear()
        self.chat_counts.clear()
        self.wakeup.set()
        sqlite.commit()
        timers, excluded, jobs = await asyncio.to_thread(_settings_keys, True)
        keys = [key for key, _ in timers + excluded] + jobs
        for start in range(0, len(keys), _CLEANUP_BATCH_SIZE):
            if start:
                await asyncio.sleep(0)
            self._db_del(keys[start:start + _CLEANUP_BATCH_SIZE])
        remaining = await asyncio.to_thread(_settings_keys, True)
        if any(remaining):
            raise RuntimeError("重置后仍有未清理的键")
        del sqlite[_RESET_KEY]
        sqlite.commit()
        self.reset_pending = False
        return len(timers), len(excluded), len(jobs)

    # ── 消费循环 ──

    def _pop_expired(self, now: int) -> List[DeleteJob]:
        """取出到期任务，保留 live 中的身份直至完成或取消。"""
        expired: List[DeleteJob] = []
        while self.job_heap and self.job_heap[0].due_at <= now:
            job = heapq.heappop(self.job_heap)
            if self.live.get(job.key) is job:
                expired.append(job)
        return expired

    def _next_delay(self) -> Optional[float]:
        while self.job_heap and self.live.get(self.job_heap[0].key) is not self.job_heap[0]:
            heapq.heappop(self.job_heap)
        if not self.job_heap:
            return None
        return max(0.0, self.job_heap[0].due_at - time.time())

    async def worker(self, client) -> None:
        self.ready.clear()
        while True:
            try:
                if not self.ready.is_set():
                    await self.init()
                self.wakeup.clear()
                expired = self._pop_expired(int(time.time()))
                if expired:
                    await self._dispatch(client, expired)
                    continue

                delay = self._next_delay()
                if delay is None:
                    await self.wakeup.wait()
                elif delay > 0:
                    with contextlib.suppress(asyncio.TimeoutError):
                        await asyncio.wait_for(self.wakeup.wait(), timeout=delay)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                logs.error(f"[autodel] 队列消费发生未捕获异常: {e}", exc_info=True)
                await asyncio.sleep(1)

    async def _dispatch(self, client, jobs: List[DeleteJob]) -> None:
        jobs_by_chat: Dict[int, List[DeleteJob]] = {}
        for job in jobs:
            jobs_by_chat.setdefault(job.chat_id, []).append(job)
        try:
            for cid, chat_jobs in jobs_by_chat.items():
                for i in range(0, len(chat_jobs), _DELETE_BATCH_SIZE):
                    await self._process_batch(client, cid, chat_jobs[i:i + _DELETE_BATCH_SIZE])
        except BaseException:
            # 到期任务已整批出堆。SQLite 等异常中断分发时，不能遗失后续批次。
            self._rebuild_heap()
            raise

    async def _process_batch(self, client, cid: int, jobs: List[DeleteJob]) -> None:
        self._finish_jobs(j for j in jobs if j.finished)
        jobs = [job for job in jobs if self.live.get(job.key) is job]
        if not jobs:
            return
        mids = [j.message_id for j in jobs]
        try:
            await client.delete_messages(cid, mids)
        except FloodWait as e:
            # 重排而非阻塞 worker；设上限防止无限循环
            wait = int(getattr(e, "value", 5) or 5)
            retries = []
            for job in jobs:
                job.flood_count += 1
                if job.flood_count > _MAX_FLOOD_RETRIES:
                    logs.warning(
                        f"[autodel] 任务 {cid}/{job.message_id} FloodWait "
                        f"重排超过 {_MAX_FLOOD_RETRIES} 次，放弃"
                    )
                    self._finish_job(job)
                else:
                    retries.append((job, wait + 1))
            self._retry_jobs(retries)
        except _DROP_ERRORS as e:
            if len(jobs) > 1 and type(e).__name__ in (
                "MessageDeleteForbidden", "MessageIdInvalid", "MessageIdsEmpty",
            ):
                # 批量中一条已不存在时，不能连带放弃其他有效消息。
                for job in jobs:
                    await self._process_batch(client, cid, [job])
            else:
                logs.info(f"[autodel] 放弃聊天 {cid} 的 {len(jobs)} 个任务: {type(e).__name__}")
                self._finish_jobs(jobs)
        except Exception as e:
            retries = []
            # 网络故障等整批退避；只有明确的消息级拒绝才需要拆分。
            for job in jobs:
                job.retry_count += 1
                if job.retry_count > _MAX_RETRIES:
                    logs.warning(
                        f"[autodel] 任务 {cid}/{job.message_id} 重试超过 "
                        f"{_MAX_RETRIES} 次，放弃: {e}"
                    )
                    self._finish_job(job)
                else:
                    backoff = 5 * (3 ** (job.retry_count - 1))
                    retries.append((job, backoff))
            self._retry_jobs(retries)
        else:
            self._finish_jobs(jobs)


scheduler = AutoDeleteScheduler()


@Hook.load_success()
async def start_autodel_scheduler():
    # 首次启动和插件热重载均触发，不依赖下一条发出的消息。
    scheduler.ensure_worker(bot)


@Hook.reload_preprocessor()
@Hook.on_shutdown()
async def stop_autodel_scheduler():
    task = scheduler.worker_task
    if task is not None and not task.done():
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  命令处理与 UI
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

def _build_help_text() -> str:
    cmd = alias_command("autodel")
    return (
        "📌 **自动删除消息插件 (autodel)**\n"
        "━━━━━━━━━━━━━━━━━━━━\n\n"
        "**⏱ 设置定时删除（当前聊天）：**\n"
        f"  `,{cmd} 30 seconds` — 30 秒后自动删除\n"
        f"  `,{cmd} 5 m` — 5 分钟后自动删除\n"
        f"  `,{cmd} 1 h 30 m` — 1 小时 30 分钟后自动删除\n"
        f"  `,{cmd} 1 days` — 1 天后自动删除\n\n"
        "**🌐 全局设置（对所有未单独配置的聊天生效）：**\n"
        f"  `,{cmd} 30 seconds global` — 全局每条消息 30 秒后删除\n"
        f"  `,{cmd} cancel global` — 取消全局定时\n\n"
        "**🛡 排除管理（让特定聊天不受全局规则影响）：**\n"
        f"  `,{cmd} exclude` — 将当前聊天排除在全局规则之外\n"
        f"  `,{cmd} include` — 取消排除，重新受全局规则影响\n\n"
        "**🔒 远程配置（支持多 ID 批量管理）：**\n"
        f"  `,{cmd} 30 m -c -100123,-100456` — 远程批量设置\n"
        f"  `,{cmd} l -c -100123456` — 远程查看某聊天的状态\n\n"
        "**📊 查看与取消：**\n"
        f"  `,{cmd} l` — 查看所有设置（统一状态面板）\n"
        f"  `,{cmd} cancel` — 取消当前聊天的专属定时\n"
        f"  `,{cmd} reset confirm` — ⚠️ 一键清除所有设置（定时+排除）\n"
        f"  `,{cmd} h` — 显示本帮助信息\n\n"
        "**🔄 优先级规则：**\n"
        "  `聊天专属定时` > `排除标记` > `全局定时`"
    )

async def _fetch_chat_name(client, cid: int) -> str:
    if cid == _GLOBAL_CID:
        return "全局"
    cached = _name_cache.get(cid)
    if cached and cached[0] > time.monotonic():
        _name_cache.move_to_end(cid)
        return cached[1]
    try:
        chat = await asyncio.wait_for(client.get_chat(cid), timeout=_NAME_FETCH_TIMEOUT)
        name = " ".join((chat.title or chat.first_name or "未知聊天").split())
        name = _escape_md(name if len(name) <= 40 else name[:39] + "…")
        label = f"{name} (`{cid}`)"
        _name_cache[cid] = (time.monotonic() + _NAME_CACHE_TTL, label)
        _name_cache.move_to_end(cid)
        if len(_name_cache) > _NAME_CACHE_LIMIT:
            _name_cache.popitem(last=False)
        return label
    except Exception:
        return f"未知聊天 (`{cid}`)"

async def _build_status_text(client, current_cid: int) -> str:
    global_seconds = _get_timer(_GLOBAL_CID)
    chat_seconds = _get_timer(current_cid)
    excluded = _is_excluded(current_cid)
    effective, _ = resolve_timer(current_cid)

    lines = ["📊 **自动删除 — 设置总览**", "━━━━━━━━━━━━━━━━━━━━", ""]

    if global_seconds > 0:
        lines.append(f"🌐 **全局定时:** {format_duration(global_seconds)}")
    else:
        lines.append("🌐 **全局定时:** 未设置")

    lines.append("")
    current_name = await _fetch_chat_name(client, current_cid)
    lines.append(f"💬 **当前聊天** {current_name}:")
    if chat_seconds > 0:
        lines.append(f"  ▸ 专属定时: {format_duration(chat_seconds)}")
    else:
        lines.append("  ▸ 专属定时: 未设置")
    if excluded:
        lines.append("  ▸ 排除状态: ✅ 已排除（不受全局规则影响）")
    if effective > 0:
        lines.append(f"  ▸ ⏱ 实际生效: **{format_duration(effective)}**")
    else:
        lines.append("  ▸ ⏱ 实际生效: **不自动删除**")

    timer_keys, excluded_keys, _ = await asyncio.to_thread(_settings_keys)
    all_timers = [(cid, seconds) for _, cid in timer_keys if (seconds := _get_timer(cid))]
    all_excluded = {cid for _, cid in excluded_keys if _is_excluded(cid)}
    other_timers = [(c, s) for c, s in all_timers if c != _GLOBAL_CID and c != current_cid]

    # ── 并发获取聊天名称 ──
    sem = asyncio.Semaphore(_NAME_FETCH_CONCURRENCY)

    async def get_name_safely(cid):
        async with sem:
            return cid, await _fetch_chat_name(client, cid)

    if other_timers:
        lines.append("")
        lines.append("📋 **其他聊天专属定时：**")

        tasks = [get_name_safely(cid) for cid, _ in other_timers[:_MAX_DISPLAY_ITEMS]]
        names_dict = dict(await asyncio.gather(*tasks))

        for cid, secs in other_timers[:_MAX_DISPLAY_ITEMS]:
            excl_mark = " ✅排除" if cid in all_excluded else ""
            c_name = names_dict.get(cid, str(cid))
            lines.append(f"  ▸ {c_name}: {format_duration(secs)}{excl_mark}")
        if len(other_timers) > _MAX_DISPLAY_ITEMS:
            lines.append(f"  ... 及其他 {len(other_timers) - _MAX_DISPLAY_ITEMS} 个聊天")

    timer_cids = {cid for cid, _ in all_timers}
    other_excluded = sorted(all_excluded - timer_cids - {current_cid})

    if other_excluded:
        lines.append("")
        lines.append("🛡 **其他排除的聊天（仅排除、无专属定时）：**")

        tasks = [get_name_safely(cid) for cid in other_excluded[:_MAX_DISPLAY_ITEMS]]
        names_dict = dict(await asyncio.gather(*tasks))

        for cid in other_excluded[:_MAX_DISPLAY_ITEMS]:
            c_name = names_dict.get(cid, str(cid))
            lines.append(f"  ▸ {c_name}")
        if len(other_excluded) > _MAX_DISPLAY_ITEMS:
            lines.append(f"  ... 及其他 {len(other_excluded) - _MAX_DISPLAY_ITEMS} 个聊天")

    if global_seconds <= 0 and not all_timers and not all_excluded:
        lines.append("")
        lines.append("ℹ️ 当前没有任何自动删除设置。")

    # 按完整行截断，保留 Markdown 配对；按 UTF-16 计入 emoji 的额外长度。
    used = 0
    for index, line in enumerate(lines):
        used += len(line.encode("utf-16-le")) // 2 + 1
        if used > 4050:
            return "\n".join(lines[:index] + ["… 面板过长，部分聊天未显示。"])
    return "\n".join(lines)


def _scope_label(is_remote: bool, is_global: bool, count: int) -> str:
    if is_global:
        return "全局"
    if is_remote:
        return f"{count} 个远程聊天"
    return "当前聊天"

def _handle_set(target_cids: List[int], time_text: str,
                is_global: bool, is_remote: bool) -> str:
    seconds = parse_time(time_text)
    cids = [_GLOBAL_CID] if is_global else target_cids
    scope = _scope_label(is_remote, is_global, len(cids))

    for cid in cids:
        _set_timer(cid, seconds)
    return f"✅ 已设置{scope}自动删除: **{format_duration(seconds)}**"

async def _handle_cancel(target_cids: List[int], is_global: bool, is_remote: bool) -> str:
    cids = [_GLOBAL_CID] if is_global else target_cids
    scope = _scope_label(is_remote, is_global, len(cids))

    success = any([_del_timer(cid) for cid in cids])

    if is_global:
        # 仅清理所有聊天中因全局规则产生的任务，不动聊天专属任务
        await scheduler.remove_jobs(cids=None, source=_SOURCE_GLOBAL)
    else:
        # 仅清理这些聊天中的专属任务；已入队的全局任务不受影响，
        # 因为取消专属定时后聊天仍应受全局规则约束
        await scheduler.remove_jobs(cids=target_cids, source=_SOURCE_CHAT)

    if success:
        return f"✅ 已取消{scope}的自动删除任务（已清理排队队列）。"
    return f"⚠️ {scope}均未设置自动删除任务。"

async def _handle_exclude(target_cids: List[int], is_remote: bool) -> str:
    scope = _scope_label(is_remote, False, len(target_cids))
    for cid in target_cids:
        _set_excluded(cid, True)

    # 只清理这些聊天中因全局规则产生的任务（不影响其他聊天、不动专属任务）
    await scheduler.remove_jobs(cids=target_cids, source=_SOURCE_GLOBAL)

    return f"✅ {scope}已排除，不再受全局自动删除规则影响（已清理全局排队任务）。"

def _handle_include(target_cids: List[int], is_remote: bool) -> str:
    scope = _scope_label(is_remote, False, len(target_cids))
    for cid in target_cids:
        _set_excluded(cid, False)
    return f"✅ {scope}已取消排除，将重新受全局规则影响。"

async def _handle_reset(args: str) -> str:
    cmd = alias_command("autodel")
    if args.strip().split() != ["reset", "confirm"]:
        return (
            "⚠️ 这将清除所有聊天、全局的自动删除设置及排队任务，且无法恢复。\n"
            f"如需继续，请发送 `,{cmd} reset confirm`。"
        )

    try:
        timer_count, excl_count, job_count = await scheduler.reset()
    except Exception:
        logs.exception("[autodel] 重置未完成")
        return "❌ 重置未完成，无法确认所有任务已清除。请检查数据库后重试 reset confirm。"
    if not (timer_count or excl_count or job_count):
        return "ℹ️ 当前没有任何自动删除设置，无需清除。"

    parts = []
    if timer_count > 0:
        parts.append(f"{timer_count} 个定时器")
    if excl_count > 0:
        parts.append(f"{excl_count} 个排除标记")
    if job_count:
        parts.append(f"{job_count} 个任务键")
    return f"✅ 已清除所有自动删除设置：{'、'.join(parts)}。"


# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━
#  PagerMaid 监听器
# ━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━

@listener(
    command="autodel",
    need_admin=True,
    description=f"定时删除消息\n请使用 ,{alias_command('autodel')} h 查看可用命令",
)
async def auto_del(message: Message):
    raw_args = message.arguments.strip() if message.arguments else ""

    if not raw_args or raw_args == "h":
        return await message.edit(_build_help_text())

    try:
        args, remote_cids = _extract_chat_target(raw_args)
    except ValueError as e:
        return await message.edit(f"❌ 参数错误: {e}")

    is_remote = bool(remote_cids)
    target_cids = remote_cids if is_remote else [message.chat.id]
    # 恢复期间不要漏取消尚未读取的持久化任务。
    try:
        await asyncio.wait_for(scheduler.ready.wait(), timeout=10)
    except asyncio.TimeoutError:
        return await message.edit("⚠️ 删除任务尚未恢复完成，请稍后重试。")

    if scheduler.reset_lock.locked():
        return await message.edit("⚠️ 正在重置，请稍后重试。")
    if scheduler.reset_pending and not args.startswith("reset"):
        return await message.edit("⚠️ 重置尚未完成，请先重试 reset confirm。")

    if args.startswith("reset"):
        if is_remote:
            return await message.edit("❌ `reset` 是全局操作，不能与 `-c` 同时使用。")
        return await message.edit(await _handle_reset(args))

    if args == "l":
        panel_cid = target_cids[0]
        return await message.edit(await _build_status_text(_get_client(message), panel_cid))

    if args == "exclude":
        return await message.edit(await _handle_exclude(target_cids, is_remote))
    if args == "include":
        return await message.edit(_handle_include(target_cids, is_remote))

    words = args.split()
    is_global = "global" in words
    clean_args = " ".join(w for w in words if w != "global") if is_global else args

    if is_global and is_remote:
        return await message.edit("❌ `global` 和 `-c` 不能同时使用。")

    if clean_args == "cancel":
        return await message.edit(await _handle_cancel(target_cids, is_global, is_remote))

    try:
        result = _handle_set(target_cids, clean_args, is_global, is_remote)
        await message.edit(result)
    except ValueError as e:
        await message.edit(f"❌ 设置失败: {e}")


_AUTO_DELETE_FILTER = filters.me & ~mod_filters.reacted


async def auto_del_task(message: Message):
    if not message.chat or ignore_groups_manager.check_id(message.chat.id):
        return

    scheduler.ensure_worker(_get_client(message))
    try:
        if scheduler.reset_pending or (not scheduler.ready.is_set() and sqlite.get(_RESET_KEY)):
            return
        seconds, source = resolve_timer(message.chat.id)
        if seconds > 0:
            scheduler.add_job(DeleteJob(
                due_at=int(time.time()) + seconds,
                chat_id=message.chat.id,
                message_id=message.id,
                source=source,
            ))
    except Exception as e:
        # 不能让调度失败影响消息发送流程，但必须留下日志便于排障
        logs.warning(f"[autodel] 调度消息删除任务失败: {e}", exc_info=True)


async def _auto_del_handler(client, message: Message):
    # 框架 raw_listener 会写入 read_context 且不清除，导致后续普通命令被跳过。
    # 自动删除只安排任务，不应占用命令的处理标记。
    await auto_del_task(message)
    message.continue_propagation()


bot.add_handler(MessageHandler(_auto_del_handler, filters=_AUTO_DELETE_FILTER), group=2)
