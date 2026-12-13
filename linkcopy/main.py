import asyncio
import logging
import os
import re
from contextlib import contextmanager
from copy import copy
from dataclasses import dataclass, field
from itertools import chain
from pathlib import Path
from shutil import disk_usage, rmtree
from struct import error as StructError
from tempfile import TemporaryDirectory
from time import monotonic, time
from urllib.parse import parse_qs, urlsplit

try:
    import fcntl
except ImportError:  # 无目录锁的平台不自动清理其他进程的临时文件。
    fcntl = None

from pyrogram import errors, raw, utils
from pyrogram.enums import ChatType, ParseMode
from pyrogram.file_id import FileId, FileType
from pyrogram.types import (
    InputMediaAudio,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    LinkPreviewOptions,
    ReplyParameters,
)

from pagermaid.enums import Client, Message
from pagermaid.hook import Hook
from pagermaid.listener import listener
from pagermaid.services import sqlite

log = logging.getLogger("linkcopy")
HELP = (
    "用法：,linkcopy <起始链接> [结束链接] [-s|--single]\n"
    ",linkcopy <视频链接> -v（或 --video-only）只复制指定视频，不带配文或独立封面。\n"
    ",linkcopy <频道帖子链接> -c（或 --comments）同时复制原频道和关联讨论组身份发出的评论。\n"
    "两个链接批量复制同一聊天的消息或同一帖子的评论，最多 1000 个 ID。\n"
    "也可以回复一条含消息链接的消息发送 ,linkcopy。\n"
    "默认保留相册；-s / --single 逐条复制。用 ,linkcopy cancel 停止批量任务或下载。\n"
    "区间加 --checkpoint 保存进度，,linkcopy resume 查看续传命令，resume clear 清除。"
)
_URL = re.compile(
    r"(?<![\w./])(?:https?://(?:www\.)?(?:t\.me|telegram\.me|telegram\.dog)/"
    r"|(?:t\.me|telegram\.me|telegram\.dog)/|tg://(?:resolve|privatepost)\?)"
    r"[^\s<>\"\u3000]+",
    re.IGNORECASE,
)
_REUPLOAD_ERRORS = tuple(
    cls
    for name in (
        "ChatForwardsRestricted",
        "FileReferenceExpired",
        "FileReferenceEmpty",
        "FileReferenceInvalid",
        "FileIdInvalid",
        "MediaEmpty",
    )
    if (cls := getattr(errors, name, None)) is not None
)
_MEDIA_TYPES = (
    "photo",
    "video",
    "document",
    "audio",
    "animation",
    "voice",
    "sticker",
    "video_note",
)
_ALBUM_TYPES = {
    "photo": InputMediaPhoto,
    "video": InputMediaVideo,
    "audio": InputMediaAudio,
    "document": InputMediaDocument,
}
_active = {}
_STALE_SECONDS = 24 * 3600
_last_sweep = None
_batches = {}
_downloads = {}
COMMENT_SCAN_LIMIT = 5000
BATCH_LIMIT = 1000
BATCH_FETCH_SIZE = 100
BATCH_DELAY = 1
BATCH_STATUS_INTERVAL = 3
DOWNLOAD_CHUNK_SIZE = 1024 * 1024
DOWNLOAD_THRESHOLD = 16 * 1024 * 1024
DOWNLOAD_WORKERS = 4
DOWNLOAD_STATUS_INTERVAL = 3
# 插件内只允许一个并行下载，避免多条命令把分块并发数成倍放大。
_parallel_download_slots = asyncio.Semaphore(1)


class LinkCopyError(Exception):
    """可直接显示给用户的错误。"""


@dataclass(frozen=True)
class MessageLink:
    chat: int | str
    message_id: int
    single: bool = False
    comment_id: int | None = None

    @property
    def range_id(self):
        return self.comment_id or self.message_id


@dataclass(frozen=True, kw_only=True)
class CopyRequest:
    link: MessageLink
    end: MessageLink | None
    single: bool
    comments: bool
    video_only: bool
    from_reply: bool
    checkpoint: bool = False


@dataclass(kw_only=True)
class CopyProgress:
    stop: asyncio.Event = field(default_factory=asyncio.Event)
    sent: int = 0
    skipped: int = 0
    last_status: float = 0
    editing: bool = False
    command_id: int | None = None
    download_task: asyncio.Task | None = None


@dataclass
class PostState(CopyProgress):
    matched: int = 0

    def summary(self):
        return (
            f"找到符合条件的评论 {self.matched} 条\n"
            f"已发送 {self.sent} 条（含原帖） · 已跳过 {self.skipped} 条"
        )


@dataclass
class BatchState(CopyProgress):
    start: MessageLink
    end: MessageLink
    handled: set = field(default_factory=set)
    _cursor: int = field(init=False, repr=False)

    def __post_init__(self):
        self._cursor = self.start.range_id

    @property
    def next_id(self):
        # handled 只增不减；相册可能提前处理后续 ID，不能直接用已处理数量推算。
        while self._cursor <= self.end.range_id and self._cursor in self.handled:
            self._cursor += 1
        return self._cursor if self._cursor <= self.end.range_id else None

    def summary(self):
        total = self.end.range_id - self.start.range_id + 1
        return (
            f"已处理 {len(self.handled)}/{total}（{len(self.handled) / total:.1%}）\n"
            f"已发送 {self.sent} 条 · 已跳过 {self.skipped} 条"
        )


class BatchStopped(Exception):
    """用户请求在当前发送结束后停止。"""


def _positive(value):
    if not re.fullmatch(r"[0-9]{1,16}", str(value)) or int(value) <= 0:
        raise LinkCopyError("链接中的消息或频道 ID 无效。")
    return int(value)


def parse_link(value):
    value = value.strip().strip("<>")
    if "://" not in value:
        value = "https://" + value
    try:
        url = urlsplit(value)
        query = parse_qs(url.query, keep_blank_values=True)
        if any(len(values) != 1 for values in query.values()):
            raise LinkCopyError("链接包含重复参数。")
        comment = _positive(query["comment"][0]) if "comment" in query else None
        single = "single" in query
        if url.scheme == "tg" and url.netloc in ("resolve", "privatepost"):
            mid = _positive(query.get("post", [""])[0])
            if url.netloc == "privatepost":
                chat = -1000000000000 - _positive(query.get("channel", [""])[0])
            else:
                chat = query.get("domain", [""])[0]
                if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{2,31}", chat):
                    raise LinkCopyError("链接中的频道用户名无效。")
            return MessageLink(chat, mid, single, comment)
        if url.scheme not in ("http", "https") or url.netloc.lower() not in (
            "t.me",
            "telegram.me",
            "telegram.dog",
            "www.t.me",
            "www.telegram.me",
            "www.telegram.dog",
        ):
            raise LinkCopyError("请提供 Telegram 消息链接。")
        parts = url.path.strip("/").split("/")
        if parts[0] == "s":
            parts = parts[1:]
        if parts and parts[0] == "c" and len(parts) in (3, 4):
            chat = -1000000000000 - _positive(parts[1])
            ids = parts[2:]
        elif len(parts) in (2, 3) and re.fullmatch(
            r"[A-Za-z][A-Za-z0-9_]{2,31}", parts[0]
        ):
            chat, ids = parts[0], parts[1:]
        else:
            raise LinkCopyError("这不是消息链接；需要包含频道和消息 ID。")
        for item in ids:
            _positive(item)
        return MessageLink(chat, _positive(ids[-1]), single, comment)
    except ValueError as exc:
        raise LinkCopyError("消息链接格式无效。") from exc


def _reply_link(message):
    text = str(message.text or message.caption or "")
    candidates = [
        match.group().rstrip(".,，。!！)）]】") for match in _URL.finditer(text)
    ]
    for entity in message.entities or message.caption_entities or []:
        if entity.url:
            candidates.append(entity.url)
    links = set()
    for value in candidates:
        try:
            links.add(parse_link(value))
        except LinkCopyError:
            continue
    if len(links) != 1:
        raise LinkCopyError("被回复的消息需要恰好包含一个有效的 Telegram 消息链接。")
    return links.pop()


def _request(message):
    args = []
    single = comments = video_only = checkpoint = False
    for arg in (message.arguments or "").split():
        if arg in ("-c", "--comments"):
            comments = True
        elif arg in ("-s", "--single"):
            single = True
        elif arg in ("-v", "--video-only"):
            video_only = True
        elif arg == "--checkpoint":
            checkpoint = True
        else:
            args.append(arg)
    if len(args) == 3 and args[1] in ("-", "到"):
        args.pop(1)
    end = None
    if len(args) in (1, 2):
        link = parse_link(args[0])
        if len(args) == 2:
            end = parse_link(args[1])
            if (link.comment_id is None) != (end.comment_id is None):
                raise LinkCopyError("评论区间的起始和结束都需要使用评论链接。")
            start_chat = link.chat.casefold() if isinstance(link.chat, str) else link.chat
            end_chat = end.chat.casefold() if isinstance(end.chat, str) else end.chat
            if link.comment_id:
                if start_chat != end_chat or link.message_id != end.message_id:
                    raise LinkCopyError("两个评论链接必须来自同一篇频道帖子。")
            elif start_chat != end_chat:
                raise LinkCopyError("批量复制的两个链接必须来自同一频道或群组。")
            if end.range_id < link.range_id:
                raise LinkCopyError("结束消息 ID 不能小于起始消息 ID。")
            if end.range_id - link.range_id + 1 > BATCH_LIMIT:
                raise LinkCopyError(f"一次最多复制 {BATCH_LIMIT} 个消息 ID，请缩小区间。")
    elif not args and message.reply_to_message:
        link = _reply_link(message.reply_to_message)
    else:
        raise LinkCopyError(HELP)
    if checkpoint and not end:
        raise LinkCopyError("--checkpoint 只适用于起止链接区间。")
    if comments and (end or link.comment_id):
        raise LinkCopyError("-c / --comments 只能用于单个频道帖子链接，不能用于评论链接或区间。")
    if video_only and (end or comments):
        raise LinkCopyError("-v / --video-only 只接受一个视频链接，不能与 -c 或区间一起使用。")
    return CopyRequest(
        link=link, end=end, comments=comments, video_only=video_only, from_reply=not args,
        checkpoint=checkpoint,
        single=single or video_only or link.single or bool(end and end.single),
    )


async def _rpc(func, *args, batch=None, **kwargs):
    """不打断在途请求；只有明确被限流拒绝时才允许等待后重试。"""
    for attempt in range(3):
        if batch is not None:
            _batch_checkpoint(batch)
        try:
            return await func(*args, **kwargs)
        except errors.FloodWait as exc:
            if exc.value > 30 or attempt == 2:
                raise
            delay = max(1, exc.value)
            if batch is None:
                await asyncio.sleep(delay)
            else:
                await _batch_pause(batch, delay)


async def _status(message, text, *, batch=None):
    await _rpc(
        message._client.edit_message_text,
        message.chat.id,
        message.id,
        text,
        batch=batch,
        parse_mode=ParseMode.DISABLED,
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )


async def _transfer_status(command, text, force=False):
    if command is None:
        return
    state = _batches.get(command.chat.id)
    if state is not None and state.command_id != command.id:
        state = None
    # 同一命令中的相册各项、封面及上传共用节流窗口，避免并发编辑和重复通知。
    gate = state or _active.get((command.chat.id, command.id))
    if gate is not None:
        interval = BATCH_STATUS_INTERVAL if state else DOWNLOAD_STATUS_INTERVAL
        now = monotonic()
        if not force and (gate.editing or now - gate.last_status < interval):
            return
        gate.editing = True
        gate.last_status = now
    if state is not None:
        text = "批量复制中\n" + state.summary() + "\n" + text + "\n停止：,linkcopy cancel"
    try:
        await _status(command, text, batch=None if force else state)
    except (errors.MessageNotModified, BatchStopped):
        pass
    except Exception as exc:  # noqa: BLE001 — 进度通知失败不影响文件传输。
        log.warning("linkcopy transfer progress failed: %s", type(exc).__name__)
    finally:
        if gate is not None:
            gate.editing = False


@dataclass
class TransferProgress:
    command: Message | None
    label: str
    started: float = field(default_factory=monotonic)
    last_status: float = 0

    def text(self, current, total, now):
        mib = 1024 * 1024
        speed = current / max(now - self.started, 0.001)
        if total > 0:
            percent = current * 1000 // total / 10
            details = f"{percent:.1f}% · {current / mib:.1f}/{total / mib:.1f} MiB"
        else:
            details = f"已传输 {current / mib:.1f} MiB"
        if speed > 0:
            details += f" · {speed / mib:.2f} MiB/s"
            if total > current:
                remaining = max(1, int((total - current) / speed))
                minutes, seconds = divmod(remaining, 60)
                details += f"\n预计剩余 {minutes} 分 {seconds} 秒"
        return self.label + "\n" + details

    async def update(self, current, total):
        now = monotonic()
        if now - self.last_status < DOWNLOAD_STATUS_INTERVAL:
            return
        self.last_status = now
        await _transfer_status(self.command, self.text(current, total, now))


async def _delete_command(message):
    try:
        deleted = await _rpc(message.delete)
        if not deleted:
            raise LinkCopyError("删除未得到确认")
    except Exception as exc:  # noqa: BLE001 — 内容已发送，清理异常不改变发送结果。
        log.warning("linkcopy content sent; command deletion failed: %s", type(exc).__name__)
        await _transfer_status(message, "复制完成，进度消息删除失败，请手动删除。", force=True)


def _destination(message, from_reply):
    kwargs = {"chat_id": message.chat.id}
    if message.message_thread_id:
        kwargs["message_thread_id"] = message.message_thread_id
    # 回复取链接仅用于输入；显式给链接时保留命令的回复关系。
    if message.reply_to_message_id and not from_reply:
        kwargs["reply_to_message_id"] = message.reply_to_message_id
    return kwargs


def _media(message):
    for kind in _MEDIA_TYPES:
        media = getattr(message, kind, None)
        if media:
            return kind, media
    raise LinkCopyError("暂不支持这种消息类型（支持文字和常见媒体）。")


def _video_only(source):
    if not source.video:
        raise LinkCopyError("链接指向的不是视频，请复制目标视频本身的消息链接。")
    # 复用文件和下载重传共用同一份副本，不改动客户端缓存中的原消息。
    message = copy(source)
    message.caption = message.caption_entities = None
    message.show_caption_above_media = message.has_media_spoiler = False
    message.video = copy(source.video)
    message.video.thumbs = message.video.video_cover = message.video.video_start_timestamp = None
    return message


def _caption(message):
    return {
        "caption": str(message.caption or ""),
        "caption_entities": message.caption_entities,
        "parse_mode": ParseMode.DISABLED,
    }


def _metadata(message, kind):
    media = getattr(message, kind)
    fields = {
        "video": ("duration", "width", "height", "file_name"),
        "animation": ("duration", "width", "height", "file_name"),
        "audio": ("duration", "performer", "title", "file_name"),
        "document": ("file_name",),
        "voice": ("duration",),
        "video_note": ("duration",),
    }.get(kind, ())
    kwargs = {
        field: getattr(media, field)
        for field in fields
        if getattr(media, field, None) is not None
    }
    if kind in ("photo", "video", "animation"):
        kwargs["has_spoiler"] = bool(message.has_media_spoiler)
    if kind == "video":
        kwargs["supports_streaming"] = bool(media.supports_streaming)
        cover = getattr(media, "video_cover", None)
        if cover is not None:
            kwargs["video_cover"] = cover.file_id
        timestamp = getattr(media, "video_start_timestamp", None)
        if timestamp is not None:
            kwargs["video_start_timestamp"] = timestamp
    if kind == "video_note":
        kwargs["length"] = media.length
    return kwargs


class ParallelDownloadFallback(Exception):
    """需要交回原生下载器处理（例如 CDN 解密及哈希校验）。"""


def _write_at(output, offset, data):
    output.seek(offset)
    if output.write(data) != len(data):
        raise OSError("分块写入不完整")


async def _write_chunk(output, lock, offset, data):
    # seek 和 write 必须串行；取消时线程仍可能在写，先等它退出再释放文件。
    async with lock:
        task = asyncio.create_task(asyncio.to_thread(_write_at, output, offset, data))
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise


async def _parallel_download(client, media, target, command=None):
    size = getattr(media, "file_size", None)
    # 只优化大小已知的大文件；旧版 Pyrogram 没有 get_session 时保留原路径。
    if (
        not isinstance(size, int) or size < DOWNLOAD_THRESHOLD
        or not callable(getattr(client, "get_session", None))
        or getattr(client, "get_file_semaphore", None) is None
    ):
        return False
    try:
        file_id = FileId.decode(media.file_id)
    except (ValueError, TypeError, KeyError, StructError):
        return False
    if file_id.file_type == FileType.PHOTO:
        location = raw.types.InputPhotoFileLocation(
            id=file_id.media_id,
            access_hash=file_id.access_hash,
            file_reference=file_id.file_reference,
            thumb_size=file_id.thumbnail_size,
        )
    elif file_id.file_type in (
        FileType.VIDEO, FileType.DOCUMENT, FileType.AUDIO, FileType.VOICE,
        FileType.ANIMATION, FileType.STICKER, FileType.VIDEO_NOTE,
    ):
        location = raw.types.InputDocumentFileLocation(
            id=file_id.media_id,
            access_hash=file_id.access_hash,
            file_reference=file_id.file_reference,
            thumb_size=file_id.thumbnail_size,
        )
    else:
        return False

    chunks = (size + DOWNLOAD_CHUNK_SIZE - 1) // DOWNLOAD_CHUNK_SIZE
    workers = min(DOWNLOAD_WORKERS, chunks)
    async with _parallel_download_slots, client.get_file_semaphore:
        # 使用客户端已有的 DC 认证、代理和媒体连接，不创建第二个账号或改全局设置。
        session = await client.get_session(file_id.dc_id, is_media=True)
        completed = 0
        started = monotonic()
        progress = TransferProgress(command, f"正在下载：{target.name}（{workers} 路并行）", started)
        await progress.update(0, size)
        try:
            with target.open("wb", buffering=0) as output:
                write_lock = asyncio.Lock()

                async def worker(index):
                    nonlocal completed
                    for part in range(index, chunks, workers):
                        offset = part * DOWNLOAD_CHUNK_SIZE
                        result = await _rpc(
                            session.invoke,
                            raw.functions.upload.GetFile(
                                location=location, offset=offset, limit=DOWNLOAD_CHUNK_SIZE,
                            ),
                            retries=1,
                            sleep_threshold=0,
                        )
                        if isinstance(result, raw.types.upload.FileCdnRedirect):
                            raise ParallelDownloadFallback()
                        if not isinstance(result, raw.types.upload.File):
                            raise LinkCopyError("媒体下载失败：服务器返回了未知的分块类型。")
                        expected = min(DOWNLOAD_CHUNK_SIZE, size - offset)
                        if len(result.bytes) != expected:
                            raise LinkCopyError("媒体下载失败：分块长度不符，没有发送不完整的文件。")
                        await _write_chunk(output, write_lock, offset, result.bytes)
                        completed += expected
                        await progress.update(completed, size)

                tasks = [asyncio.create_task(worker(index)) for index in range(workers)]
                try:
                    await asyncio.gather(*tasks)
                finally:
                    # gather 遇错不会自动取消其他任务；必须排空后才能关闭或删掉文件。
                    for task in tasks:
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(*tasks, return_exceptions=True)
            if completed != size or target.stat().st_size != size:
                raise LinkCopyError("媒体下载失败：文件大小校验不符，没有发送内容。")
        except BaseException as exc:
            target.unlink(missing_ok=True)
            if isinstance(exc, ParallelDownloadFallback):
                await _transfer_status(command, "当前媒体使用 CDN，正在切换原生下载器…")
                return False
            raise
        await progress.update(completed, size)
        return True


async def _download(client, message, directory, index, command=None):
    # 每项使用独立目录，避免相册中的同名文件互相覆盖。
    target = directory / str(index)
    target.mkdir()
    kind, media = _media(message)
    filename = Path(str(getattr(media, "file_name", "") or "").replace("\\", "/")).name
    if filename in ("", ".", ".."):
        extension = {
            "photo": ".jpg",
            "video": ".mp4",
            "document": ".bin",
            "audio": ".mp3",
            "animation": ".mp4",
            "voice": ".ogg",
            "sticker": ".webp",
            "video_note": ".mp4",
        }[kind]
        if kind == "sticker":
            extension = (
                ".tgs" if media.is_animated else ".webm" if media.is_video else ".webp"
            )
        filename = "media" + extension
    target = target / filename
    if await _parallel_download(client, media, target, command):
        return str(target)
    progress = TransferProgress(command, f"正在下载：{filename}")
    await progress.update(0, getattr(media, "file_size", None) or 0)
    path = await _rpc(
        client.download_media, message, file_name=str(target), progress=progress.update,
    )
    if not path or not Path(path).is_file():
        raise LinkCopyError("媒体下载失败；没有发送内容，请稍后重试。")
    # 原生下载同样检查已知大小，防止静默截断的文件被重新上传。
    size = getattr(media, "file_size", None)
    if isinstance(size, int) and size > 0 and Path(path).stat().st_size != size:
        raise LinkCopyError("媒体下载失败：文件大小校验不符，没有发送内容。")
    return path


def _preview_sources(source):
    kind, media = _media(source)
    if kind not in ("video", "animation", "audio", "document", "video_note"):
        return {}
    previews = {}
    thumbs = getattr(media, "thumbs", None) or []
    if thumbs:
        previews["thumb"] = max(thumbs, key=lambda thumb: thumb.width * thumb.height)
    cover = getattr(media, "video_cover", None)
    if kind == "video" and cover is not None:
        previews["video_cover"] = cover
    return previews


async def _download_previews(client, previews, directory):
    paths = {}
    for name, preview in previews.items():
        path = await _rpc(client.download_media, preview, file_name=str(directory / (name + ".jpg")))
        if not path or not Path(path).is_file() or Path(path).stat().st_size == 0:
            raise LinkCopyError("媒体封面下载失败。")
        paths[name] = path
    return paths


async def _send_single(client, source, destination, local_path=None, previews=None, command=None, *, batch=None):
    kind, media = _media(source)
    kwargs = _metadata(source, kind)
    if local_path:
        kwargs.update(previews or {})
        progress = TransferProgress(command, f"正在上传：{Path(local_path).name}")
        await progress.update(0, Path(local_path).stat().st_size)
        kwargs["progress"] = progress.update
    if kind not in ("sticker", "video_note"):
        kwargs.update(_caption(source))
    if kind in ("photo", "video", "animation"):
        kwargs["show_caption_above_media"] = bool(source.show_caption_above_media)
    # 不复制按钮；按钮的 callback 与原机器人、原消息绑定。
    return await _rpc(
        getattr(client, "send_" + kind),
        batch=batch,
        **destination,
        **{kind: local_path or media.file_id},
        **kwargs,
    )


def _album_upload(source, file, thumb, file_name):
    kind, attachment = _media(source)
    if kind == "photo":
        return raw.types.InputMediaUploadedPhoto(file=file, spoiler=bool(source.has_media_spoiler))
    attributes = [raw.types.DocumentAttributeFilename(file_name=file_name)]
    if kind == "video":
        attributes.append(raw.types.DocumentAttributeVideo(
            duration=attachment.duration,
            w=attachment.width,
            h=attachment.height,
            supports_streaming=bool(attachment.supports_streaming),
        ))
    elif kind == "audio":
        attributes.append(raw.types.DocumentAttributeAudio(
            duration=attachment.duration, performer=attachment.performer, title=attachment.title,
        ))
    elif kind != "document":
        raise LinkCopyError("相册中包含不支持的媒体。")
    return raw.types.InputMediaUploadedDocument(
        file=file,
        thumb=thumb,
        mime_type=attachment.mime_type or {
            "video": "video/mp4", "audio": "audio/mpeg", "document": "application/octet-stream",
        }[kind],
        attributes=attributes,
        spoiler=bool(source.has_media_spoiler) if kind == "video" else None,
        nosound_video=True if kind == "video" else None,
        force_file=True if kind == "document" else None,
    )


def _video_cover(source):
    video = source.video
    cover = getattr(video, "video_cover", None) if video else None
    return utils.get_input_media_from_file_id(cover.file_id, FileType.PHOTO).id if cover else None


async def _send_album_raw(client, sources, destination, paths, previews, command, *, batch=None):
    peer = await _rpc(client.resolve_peer, destination["chat_id"], batch=batch)
    items = []
    for index, source in enumerate(sources):
        kind, attachment = _media(source)
        if kind not in _ALBUM_TYPES:
            raise LinkCopyError("相册中包含不支持的媒体。")
        if paths:
            path = paths[index]
            progress = TransferProgress(
                command, f"正在上传相册 {index + 1}/{len(sources)}：{Path(path).name}",
            )
            await progress.update(0, Path(path).stat().st_size)
            thumb_path = previews[index].get("thumb")
            thumb = await _rpc(client.save_file, thumb_path, batch=batch) if thumb_path else None
            if thumb_path and thumb is None:
                raise LinkCopyError("媒体缩略图上传失败。")
            file = await _rpc(client.save_file, path, progress=progress.update, batch=batch)
            if file is None:
                raise LinkCopyError("相册媒体上传失败。")
            uploaded = await _rpc(
                client.invoke,
                raw.functions.messages.UploadMedia(
                    peer=peer,
                    media=_album_upload(
                        source, file, thumb, getattr(attachment, "file_name", None) or Path(path).name,
                    ),
                ),
                retries=1, sleep_threshold=0, batch=batch,
            )
            if kind == "photo":
                photo = uploaded.photo
                media = raw.types.InputMediaPhoto(id=raw.types.InputPhoto(
                    id=photo.id, access_hash=photo.access_hash, file_reference=photo.file_reference,
                ), spoiler=bool(source.has_media_spoiler))
            else:
                document = uploaded.document
                media = raw.types.InputMediaDocument(id=raw.types.InputDocument(
                    id=document.id, access_hash=document.access_hash,
                    file_reference=document.file_reference,
                ), spoiler=bool(source.has_media_spoiler) if kind == "video" else None)
        else:
            media = utils.get_input_media_from_file_id(
                attachment.file_id, has_spoiler=bool(source.has_media_spoiler),
            )
        if kind == "video":
            cover_path = previews[index].get("video_cover") if previews else None
            if cover_path:
                cover_file = await _rpc(client.save_file, cover_path, batch=batch)
                if cover_file is None:
                    raise LinkCopyError("视频封面上传失败。")
                uploaded = await _rpc(
                    client.invoke,
                    raw.functions.messages.UploadMedia(
                        peer=peer, media=raw.types.InputMediaUploadedPhoto(file=cover_file),
                    ),
                    retries=1, sleep_threshold=0, batch=batch,
                )
                photo = uploaded.photo
                media.video_cover = raw.types.InputPhoto(
                    id=photo.id, access_hash=photo.access_hash, file_reference=photo.file_reference,
                )
            else:
                media.video_cover = _video_cover(source)
            media.video_timestamp = getattr(attachment, "video_start_timestamp", None)
        items.append(raw.types.InputSingleMedia(
            media=media, random_id=client.rnd_id(),
            **await utils.parse_text_entities(
                client, str(source.caption or ""), ParseMode.DISABLED, source.caption_entities,
            ),
        ))
    reply_id = destination.get("reply_to_message_id")
    reply = ReplyParameters(message_id=reply_id) if reply_id else None
    result = await _rpc(
        client.invoke,
        raw.functions.messages.SendMultiMedia(
            peer=peer, multi_media=items,
            reply_to=await utils.get_reply_to(
                client, reply_parameters=reply,
                message_thread_id=destination.get("message_thread_id"),
            ),
            invert_media=bool(sources[0].show_caption_above_media),
        ),
        retries=1, sleep_threshold=0, batch=batch,
    )
    return await utils.parse_messages(client=client, messages=result)


async def _send_album(client, sources, destination, paths=None, previews=None, command=None, *, batch=None):
    # 原始相册接口支持逐项上传进度及独立的视频封面。
    if paths or any(
        source.video and (
            _video_cover(source) is not None
            or getattr(source.video, "video_start_timestamp", None) is not None
        )
        for source in sources
    ):
        return await _send_album_raw(client, sources, destination, paths, previews, command, batch=batch)
    media = []
    for index, source in enumerate(sources):
        kind, attachment = _media(source)
        if kind not in _ALBUM_TYPES:
            raise LinkCopyError("相册中包含不支持的媒体。")
        media.append(
            _ALBUM_TYPES[kind](
                media=attachment.file_id,
                **_caption(source),
                **_metadata(source, kind),
            )
        )
    return await _rpc(
        client.send_media_group,
        batch=batch,
        **destination,
        media=media,
        show_caption_above_media=bool(sources[0].show_caption_above_media),
    )


async def _download_bundle(client, sources, directory, command):
    paths, previews = [], []
    for index, source in enumerate(sources):
        paths.append(await _download(client, source, directory, index, command))
        preview_sources = _preview_sources(source)
        if not preview_sources:
            previews.append({})
            continue
        preview_dir = directory / "previews" / str(index)
        preview_dir.mkdir(parents=True)
        await _transfer_status(command, f"正在下载封面：{index + 1}/{len(sources)}")
        previews.append(await _download_previews(client, preview_sources, preview_dir))
    return paths, previews


@contextmanager
def _transfer_lease(directory):
    if fcntl is None or not hasattr(os, 'O_DIRECTORY'):
        yield
        return
    fd = os.open(directory, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)


def _sweep_transfers(root):
    if fcntl is None or not rmtree.avoids_symlink_attacks or not root.is_dir() or root.is_symlink():
        return
    cutoff = time() - _STALE_SECONDS
    for entry in root.iterdir():
        if not re.fullmatch(r'transfer-[a-z0-9_]{8}', entry.name) or entry.is_symlink():
            continue
        try:
            with _transfer_lease(entry):
                if entry.stat().st_mtime < cutoff:
                    rmtree(entry)
        except (BlockingIOError, FileNotFoundError, NotADirectoryError):
            continue  # 仍在使用，或其他进程已回收。
        except OSError as exc:
            log.warning('linkcopy stale directory skipped: %s', type(exc).__name__)


@Hook.load_success()
async def cleanup_linkcopy_transfers():
    global _last_sweep
    now = monotonic()
    if _last_sweep is not None and now - _last_sweep < _STALE_SECONDS:
        return
    _last_sweep = now
    try:
        await asyncio.to_thread(_sweep_transfers, Path('.work/linkcopy'))
    except OSError as exc:
        log.warning('linkcopy cleanup failed: %s', type(exc).__name__)


async def _copy_media(client, sources, destination, command):
    album = len(sources) > 1
    state = _batches.get(command.chat.id)
    if state is not None and state.command_id != command.id:
        state = None
    # 内容保护标记不直接决定下载；先尝试复用，只有明确被拒绝才重传。
    try:
        if album:
            result = await _send_album(client, sources, destination, batch=state)
        else:
            result = await _send_single(client, sources[0], destination, batch=state)
        if not result:
            raise LinkCopyError("Telegram 没有返回发送结果，请检查目标聊天后再重试。")
        return
    except _REUPLOAD_ERRORS:
        pass
    key = (command.chat.id, command.id)
    if state is None:
        state = CopyProgress(command_id=command.id)
    _batch_checkpoint(state)
    await _transfer_status(command, "正在下载媒体，使用 ,linkcopy cancel 停止…")
    _batch_checkpoint(state)
    await cleanup_linkcopy_transfers()
    _batch_checkpoint(state)
    temporary_root = Path(".work/linkcopy").resolve()
    temporary_root.mkdir(parents=True, exist_ok=True)
    known_size = sum(getattr(_media(item)[1], "file_size", None) or 0 for item in sources)
    if known_size > disk_usage(temporary_root).free:
        raise LinkCopyError("临时目录磁盘空间不足，未开始下载。")
    with TemporaryDirectory(prefix="transfer-", dir=temporary_root) as temporary, _transfer_lease(temporary):
        # 只取消下载子任务；上传/发送结果未知时绝不强制打断或盲目重发。
        _downloads[key] = state
        state.download_task = asyncio.create_task(
            _download_bundle(client, sources, Path(temporary), command)
        )
        try:
            paths, previews = await state.download_task
        except asyncio.CancelledError:
            if state.stop.is_set():
                raise BatchStopped() from None
            raise
        finally:
            state.download_task = None
            _downloads.pop(key, None)
        _batch_checkpoint(state)
        await _transfer_status(command, "下载完成，正在上传媒体…")
        _batch_checkpoint(state)
        if album:
            result = await _send_album(client, sources, destination, paths, previews, command, batch=state)
        else:
            result = await _send_single(client, sources[0], destination, paths[0], previews[0], command, batch=state)
        if not result:
            raise LinkCopyError("Telegram 没有返回发送结果，请检查目标聊天后再重试。")


def _error_text(exc):
    if isinstance(exc, LinkCopyError):
        return str(exc)
    if isinstance(exc, errors.FloodWait):
        return f"Telegram 要求等待 {exc.value} 秒，请稍后再试。"
    name = type(exc).__name__
    if name in (
        "ChannelPrivate",
        "UserNotParticipant",
        "PeerIdInvalid",
        "UsernameNotOccupied",
        "UsernameInvalid",
    ):
        return (
            "无法访问来源：请确认运行 PagerMaid 的账号已加入该频道或群组，且链接有效。"
        )
    if name in ("MessageIdInvalid", "MsgIdInvalid"):
        return "消息不存在、已删除，或消息链接无效。"
    if name in (
        "ChatWriteForbidden",
        "ChatAdminRequired",
        "UserBannedInChannel",
        "ChatSendMediaForbidden",
        "ChatSendPhotosForbidden",
        "ChatSendVideosForbidden",
    ):
        return "目标聊天不允许发送此类消息，请检查账号权限。"
    if name == "ChatForwardsRestricted":
        return "Telegram 拒绝发送该媒体，下载重传也未成功。"
    if isinstance(exc, (TimeoutError, OSError)):
        return (
            "网络或本地文件操作失败；请先检查目标聊天是否已收到内容，再决定是否重试。"
        )
    return f"处理失败（{name}），请检查目标聊天是否已收到内容后再重试。"


async def _source_peer(client, chat, *, batch=None):
    # 非频道 peer 的 messages.GetMessages 不带聊天范围，不能用来读取消息链接。
    peer = await _rpc(client.resolve_peer, chat, batch=batch)
    if not isinstance(peer, raw.types.InputPeerChannel):
        raise LinkCopyError("来源必须是频道或超级群组的消息链接。")
    if isinstance(chat, int) and utils.get_peer_id(peer) != chat:
        raise LinkCopyError("来源聊天与链接不一致，已停止复制。")
    return peer


def _check_source(item, chat_id, message_id=None):
    if (not item.chat or item.chat.id != chat_id
            or item.chat.type not in (ChatType.CHANNEL, ChatType.SUPERGROUP)
            or (message_id is not None and item.id != message_id)):
        raise LinkCopyError("消息与来源聊天或消息 ID 不一致，已停止复制。")


def _belongs_to_thread(item, root_id):
    # 直接评论只有 reply_to_message_id，楼中楼通过 top id 归属到根帖。
    parent = item.reply_to_top_message_id or item.reply_to_message_id
    return item.id > root_id and not item.automatic_forward and parent == root_id


async def _sources(client, source, single, root_id=None, *, batch=None):
    _media(source)
    if not source.media_group_id or single:
        return [source]
    sources = await _rpc(client.get_media_group, source.chat.id, source.id, batch=batch)
    sources = sorted(sources, key=lambda item: item.id)
    for item in sources:
        _check_source(item, source.chat.id)
        if root_id is not None and not _belongs_to_thread(item, root_id):
            raise LinkCopyError("相册包含不属于该帖的评论，已停止复制。")
    if (
        not 2 <= len(sources) <= 10
        or len({item.id for item in sources}) != len(sources)
        or source.id not in {item.id for item in sources}
        or any(
            item.media_group_id != source.media_group_id or item.empty
            for item in sources
        )
    ):
        raise LinkCopyError("无法完整读取相册，请重试或使用 --single。")
    return sources


def _resume_link(link, message_id, single=False):
    if isinstance(link.chat, int):
        base = f"https://t.me/c/{-link.chat - 1000000000000}"
    else:
        base = f"https://t.me/{link.chat}"
    single = single or link.single
    if link.comment_id:
        suffix = "&single" if single else ""
        return f"{base}/{link.message_id}?comment={message_id}{suffix}"
    suffix = "?single" if single else ""
    return f"{base}/{message_id}{suffix}"


def _checkpoint_key(message):
    return f"linkcopy.resume.{message.chat.id}.{message.message_thread_id or 0}"


def _save_checkpoint(key, state, chat_id, single):
    if key is None:
        return
    next_id = state.next_id
    if next_id is None:
        sqlite.pop(key, None)
        return
    # 只保存固定到数字聊天 ID 的区间和模式，不保存正文、文件或原始命令。
    start = MessageLink(chat_id, state.start.message_id, single, state.start.comment_id)
    sqlite[key] = (
        f"{_resume_link(start, next_id, single)} "
        f"{_resume_link(start, state.end.range_id)} --checkpoint"
    )


async def _comment_thread(client, link, peer=None, *, batch=None):
    if peer is None:
        peer = await _source_peer(client, link.chat, batch=batch)
    result = await _rpc(
        client.invoke,
        raw.functions.messages.GetDiscussionMessage(peer=peer, msg_id=link.message_id),
        sleep_threshold=-1, batch=batch,
    )
    # Telegram 按 ID 倒序返回讨论消息，自动转发的帖子位于末尾。
    root = result.messages[-1] if result.messages else None
    if not isinstance(root, raw.types.Message) or not isinstance(root.peer_id, raw.types.PeerChannel):
        raise LinkCopyError("无法读取该帖子的评论区。")
    discussion_peer = await _source_peer(client, utils.get_peer_id(root.peer_id), batch=batch)
    return discussion_peer, root.id


async def _comment_page(client, thread, ids=None, *, offset_id=0, batch=None):
    peer, root_id = thread
    result = await _rpc(
        client.invoke,
        raw.functions.messages.GetReplies(
            peer=peer,
            msg_id=root_id,
            # 区间包含结束 ID；全帖则从最新一页向前翻，不重复上一页的末条。
            offset_id=ids[-1] if ids else offset_id,
            offset_date=0,
            add_offset=-1 if ids else 0,
            limit=len(ids) if ids else BATCH_FETCH_SIZE,
            max_id=0,
            min_id=ids[0] - 1 if ids else 0,
            hash=0,
        ),
        sleep_threshold=-1, batch=batch,
    )
    return await utils.parse_messages(client, result, replies=0)


def _batch_checkpoint(state):
    if state.stop.is_set():
        raise BatchStopped()


async def _batch_pause(state, delay=None):
    _batch_checkpoint(state)
    if delay is None:
        delay = BATCH_DELAY
    if delay > 0:
        try:
            await asyncio.wait_for(state.stop.wait(), timeout=delay)
        except asyncio.TimeoutError:
            return
        raise BatchStopped()


def _register_batch(chat_id, state):
    if chat_id in _batches:
        raise LinkCopyError("当前聊天已有批量任务；请等待完成或使用 ,linkcopy cancel。")
    _batches[chat_id] = state


async def _send_text(client, source, destination, state):
    result = await _rpc(
        client.send_message,
        batch=state,
        **destination,
        text=str(source.text),
        entities=source.entities,
        parse_mode=ParseMode.DISABLED,
        link_preview_options=LinkPreviewOptions(is_disabled=True),
    )
    if not result:
        raise LinkCopyError("Telegram 没有返回发送结果，请先检查目标聊天。")


async def _run_batch(client, message, start, end, single, checkpoint=False):
    chat_id = message.chat.id
    state = BatchState(start, end, command_id=message.id)
    destination = _destination(message, False)
    checkpoint_key = _checkpoint_key(message) if checkpoint else None
    _register_batch(chat_id, state)
    try:
        await _transfer_status(message, "正在读取来源消息…")
        _batch_checkpoint(state)
        peer = await _source_peer(client, start.chat, batch=state)
        source_id = utils.get_peer_id(peer)
        thread = await _comment_thread(client, start, peer, batch=state) if start.comment_id else None
        expected_id = utils.get_peer_id(thread[0]) if thread else source_id
        _save_checkpoint(checkpoint_key, state, source_id, single)
        for first in range(start.range_id, end.range_id + 1, BATCH_FETCH_SIZE):
            _batch_checkpoint(state)
            ids = list(range(first, min(first + BATCH_FETCH_SIZE, end.range_id + 1)))
            if thread is None:
                messages = await _rpc(client.get_messages, source_id, ids, replies=0, batch=state)
            else:
                messages = await _comment_page(client, thread, ids, batch=state)
            sources_by_id = {}
            for item in messages:
                if not item or item.empty or item.id not in ids:
                    continue
                _check_source(item, expected_id)
                if thread and not _belongs_to_thread(item, thread[1]):
                    continue
                sources_by_id[item.id] = item
            for mid in ids:
                if mid in state.handled:
                    continue
                _batch_checkpoint(state)
                source = sources_by_id.get(mid)
                if not source or source.service or not (
                    source.text or any(getattr(source, kind, None) for kind in _MEDIA_TYPES)
                ):
                    state.skipped += 1
                    state.handled.add(mid)
                else:
                    if source.text:
                        await _send_text(client, source, destination, state)
                        copied = {mid}
                    else:
                        sources = await _sources(client, source, single, thread[1] if thread else None, batch=state)
                        # 区间边界裁剪相册；已发成员不重复发送，跨读取批次也保持去重。
                        sources = [
                            item for item in sources
                            if start.range_id <= item.id <= end.range_id
                            and item.id not in state.handled
                        ]
                        _batch_checkpoint(state)
                        await _copy_media(client, sources, destination, message)
                        copied = {item.id for item in sources}
                    state.sent += len(copied)
                    state.handled.update(copied)
                    _save_checkpoint(checkpoint_key, state, source_id, single)
                    if state.next_id is not None:
                        await _batch_pause(state)
                if state.next_id is not None:
                    await _transfer_status(message, "正在复制消息…")
            # 整页缺失或最后几条均跳过时，也推进/清除断点。
            _save_checkpoint(checkpoint_key, state, source_id, single)
        await _delete_command(message)
    except BatchStopped:
        text = "批量复制已停止。\n" + state.summary()
        if state.next_id is not None:
            text += "\n下次可从此链接继续：" + _resume_link(start, state.next_id, single)
        await _status(message, text)
    except Exception as exc:
        text = "批量任务已中止。\n" + state.summary() + "\n" + _error_text(exc)
        if state.next_id is not None:
            text += (
                "\n停止于：" + _resume_link(start, state.next_id, single)
                + "\n该条或相册可能已送达，请检查目标聊天后再决定从哪里继续；不要直接重跑整个区间。"
            )
        raise LinkCopyError(text) from exc
    finally:
        _batches.pop(chat_id, None)


async def _channel_comments(client, link, peer, state, message):
    try:
        thread = await _comment_thread(client, link, peer, batch=state)
    except (errors.MsgIdInvalid, errors.MessageIdInvalid):
        # 原帖已成功读取；没有关联讨论消息的帖子仍可单独复制。
        return []
    discussion_peer, root_id = thread
    # 匿名管理员以讨论组身份发言，只接受当前帖子实际关联的讨论组。
    discussion_id = utils.get_peer_id(discussion_peer)
    allowed_senders = {utils.get_peer_id(peer), discussion_id}
    comments = {}
    scanned = offset = 0
    while True:
        _batch_checkpoint(state)
        page = await _comment_page(client, thread, offset_id=offset, batch=state)
        if not page:
            break
        scanned += len(page)
        if scanned > COMMENT_SCAN_LIMIT:
            raise LinkCopyError(f"评论扫描超过 {COMMENT_SCAN_LIMIT} 条，未发送内容。请改用评论区间。")
        oldest = min(item.id for item in page)
        if offset and oldest >= offset:
            raise LinkCopyError("评论分页未能继续，未发送不完整的评论区。")
        for item in page:
            if (
                item.id <= root_id or item.empty or item.service or item.automatic_forward
                or not item.sender_chat or item.sender_chat.id not in allowed_senders
            ):
                continue
            _check_source(item, discussion_id)
            if _belongs_to_thread(item, root_id):
                comments[item.id] = item
        state.matched = len(comments)
        await _transfer_status(message, "正在读取帖子评论…")
        if oldest <= root_id:
            break
        offset = oldest
    return [comments[mid] for mid in sorted(comments)]


def _comment_groups(comments, single):
    # 只组合当前讨论串中已通过发送者筛选的成员，不能再按相册向整个群组扩读。
    group = []
    for item in comments:
        if group and (
            single or not item.media_group_id or item.media_group_id != group[0].media_group_id
        ):
            yield group
            group = []
        group.append(item)
    if group:
        yield group


async def _run_post(client, message, peer, source, destination, single):
    state = PostState(command_id=message.id)
    _register_batch(message.chat.id, state)
    try:
        await _transfer_status(message, "正在读取原帖及评论…")
        _batch_checkpoint(state)
        # 即使只发送选中的相册成员，也需用相册首条定位讨论串。
        album = [source] if source.text else await _sources(client, source, single=False, batch=state)
        anchor = MessageLink(source.chat.id, album[0].id)
        _batch_checkpoint(state)
        comments = await _channel_comments(client, anchor, peer, state, message)
        post = [source] if single else album
        for group in chain([post], _comment_groups(comments, single)):
            _batch_checkpoint(state)
            first = group[0]
            if not first.text and not any(getattr(first, kind, None) for kind in _MEDIA_TYPES):
                state.skipped += len(group)
                continue
            if state.sent:
                await _batch_pause(state)
                await _transfer_status(message, "正在复制帖子评论…")
                _batch_checkpoint(state)
            if first.text:
                await _send_text(client, first, destination, state)
            else:
                await _copy_media(client, group, destination, message)
            state.sent += len(group)
        await _delete_command(message)
    except BatchStopped:
        await _status(message, "原帖及评论复制已停止。\n" + state.summary())
    except Exception as exc:
        raise LinkCopyError(
            "原帖及评论复制已中止。\n" + state.summary() + "\n" + _error_text(exc)
            + "\n请先检查目标聊天，避免重复发送。"
        ) from exc
    finally:
        _batches.pop(message.chat.id, None)


async def _run(client, message):
    args = (message.arguments or "").strip()
    if args in ("resume", "resume clear"):
        key = _checkpoint_key(message)
        if args == "resume clear":
            if message.chat.id in _batches:
                return await _status(message, "请先停止当前批量任务再清除断点。")
            sqlite.pop(key, None)
            return await _status(message, "已清除当前对话或话题的复制断点。")
        saved = sqlite.get(key)
        if not saved:
            return await _status(message, "当前对话或话题没有保存的断点。")
        return await _status(message, "请先检查上次发送是否已送达，确认后使用：\n,linkcopy " + saved)
    if args == "cancel":
        state = _downloads.get((message.chat.id, message.reply_to_message_id))
        if state is None:
            state = _batches.get(message.chat.id)
        if state is None:
            downloads = [s for (chat, _), s in _downloads.items() if chat == message.chat.id]
            if len(downloads) > 1:
                return await _status(message, "有多个下载，请回复对应进度消息发送 ,linkcopy cancel。")
            if not downloads:
                return await _status(message, "当前聊天没有正在运行的批量复制任务或下载。")
            state = downloads[0]
        state.stop.set()
        if state.download_task and not state.download_task.done():
            state.download_task.cancel()
        return await _status(message, "已请求停止；下载将中断，已开始的发送会等待完成。")
    request = _request(message)
    link = request.link
    if request.end is not None:
        await _run_batch(client, message, link, request.end, request.single, request.checkpoint)
        return
    peer = await _source_peer(client, link.chat)
    source_id = utils.get_peer_id(peer)
    source = await _rpc(client.get_messages, source_id, link.message_id, replies=0)
    if not source or source.empty:
        raise LinkCopyError("消息不存在、已删除，或当前账号无法读取。")
    _check_source(source, source_id, link.message_id)
    root_id = None
    if link.comment_id:
        discussion, root_id = await _comment_thread(client, link, peer)
        discussion_id = utils.get_peer_id(discussion)
        source = await _rpc(client.get_messages, discussion_id, link.comment_id, replies=0)
        if not source or source.empty:
            raise LinkCopyError("评论不存在、已删除，或当前账号无法读取讨论组。")
        _check_source(source, discussion_id, link.comment_id)
        if not _belongs_to_thread(source, root_id):
            raise LinkCopyError("该评论不属于链接指定的帖子。")
    if source.service:
        raise LinkCopyError("服务消息（入群、置顶通知等）无法复制。")
    destination = _destination(message, request.from_reply)
    if request.video_only:
        source = _video_only(source)
    if request.comments:
        if not source.chat or source.chat.type != ChatType.CHANNEL:
            raise LinkCopyError("-c / --comments 需要提供频道帖子链接。")
        await _run_post(client, message, peer, source, destination, request.single)
        return
    if source.text:
        await _rpc(
            client.edit_message_text,
            message.chat.id,
            message.id,
            str(source.text),
            entities=source.entities,
            parse_mode=ParseMode.DISABLED,
            link_preview_options=LinkPreviewOptions(is_disabled=True),
        )
        return
    sources = await _sources(client, source, request.single, root_id)
    await _copy_media(client, sources, destination, message)
    await _delete_command(message)


@listener(
    command="linkcopy",
    outgoing=True,
    ignore_edited=True,
    description="按消息链接或链接区间复制原文和媒体",
    parameters="<起始链接> [结束链接] [-s|--single] [-c|--comments] [-v|--video-only] [--checkpoint] / cancel / resume [clear]",
)
async def linkcopy(client: Client, message: Message):
    # 来源读取使用当前账号，禁止 sudo 用户通过本命令读取账号的私有频道。
    if not message.outgoing and not getattr(message.from_user, "is_self", False):
        return
    key = (message.chat.id, message.id)
    if key in _active:
        return
    _active[key] = CopyProgress(command_id=message.id)
    try:
        await _run(client, message)
    except BatchStopped:
        await _status(message, "下载已停止，未发送内容。")
    except Exception as exc:  # noqa: BLE001 — 在命令边界统一显示错误，避免框架上传诊断数据。
        if not isinstance(exc, (LinkCopyError, errors.RPCError, OSError, TimeoutError)):
            log.error("linkcopy failed: %s", type(exc).__name__)
        await _status(message, "链接复制失败：" + _error_text(exc))
    finally:
        _active.pop(key, None)
