"""用视觉模型看抓拍：超速要前方是路面；遮挡要镜头真的被挡住。"""
from __future__ import annotations

import logging
import subprocess
import tempfile
import uuid
from pathlib import Path

import httpx

from app.agent_worker_client import AgentWorkerError, agent_worker_client
from app.agent_worker_config import cached_default_company

logger = logging.getLogger(__name__)

_PROMPT = (
    "这些图片是同一辆车同一次超速抓拍，可能包含驾驶室和车外。"
    "请忽略只拍到驾驶员面部的驾驶室画面。"
    "看朝向车外、能看到车辆前方的画面：前方是不是可行驶的路面"
    "（公路、街道、厂区道路，前方是车道或铺装路面）。"
    "前方如果是墙、卷帘门、车间、车棚内部、院子里的设备，或紧挨着停着的车身，就不是路面。"
    "没有车外画面时回答：无法判断。"
    "只回答这三个词里的一个：路面、不是路面、无法判断。"
)


def parse_road_answer(text: str) -> bool | None:
    """路面=True，不是路面=False，看不清或没有车外画面=None。"""
    raw = (text or "").strip().replace(" ", "").replace("\n", "")
    if not raw:
        return None
    if "无法判断" in raw or "看不清" in raw:
        return None
    if "不是路面" in raw or raw.startswith("不是"):
        return False
    if "路面" in raw:
        return True
    return None


def _image_ref(upload: dict, *, user_id: str, session_id: str, filename: str) -> str:
    file_path = str(upload.get("file_path") or "").strip()
    if file_path:
        return file_path
    url = str(upload.get("url") or "").strip().lstrip("/")
    if url.startswith("uploads/") or url.startswith("files/"):
        return url
    return f"uploads/{user_id}/{session_id}/{filename}"


async def front_view_is_road(images: list[tuple[str, bytes]]) -> bool | None:
    """images 为 (文件名, jpeg)。没有可用图片或识别失败时返回 None，不据此否决。"""
    usable = [(name, data) for name, data in images if data and len(data) >= 32 and data[:2] == b"\xff\xd8"]
    if not usable:
        return None
    if not await agent_worker_client.configured_async():
        logger.warning("路面识别跳过：AI 未配置")
        return None
    user_id = "cesg_overspeed_road"
    session_id = f"overspeed_road_{uuid.uuid4().hex[:16]}"
    company = cached_default_company() or "三峰城服"
    blocks: list[dict] = [{"type": "text", "text": _PROMPT}]
    for name, data in usable[:4]:
        filename = name if name.lower().endswith(".jpg") else f"{name}.jpg"
        try:
            uploaded = await agent_worker_client.upload_chat_file(
                user_id=user_id,
                session_id=session_id,
                filename=filename,
                content=data,
                content_type="image/jpeg",
            )
            ref = _image_ref(uploaded, user_id=user_id, session_id=session_id, filename=filename)
        except Exception as exc:  # noqa: BLE001
            logger.warning("路面识别上传失败 %s: %s", filename, exc)
            continue
        blocks.append({"type": "image", "image_url": ref})
    if len(blocks) < 2:
        return None
    try:
        text = await agent_worker_client.chat_collect_text(
            user_id=user_id,
            company=company,
            session_id=session_id,
            input_messages=[{"role": "user", "content": blocks}],
        )
    except AgentWorkerError as exc:
        logger.warning("路面识别调用失败: %s", exc)
        return None
    except Exception as exc:  # noqa: BLE001
        logger.warning("路面识别调用异常: %s", exc)
        return None
    answer = parse_road_answer(text)
    logger.info("路面识别结果 answer=%s raw=%s", answer, (text or "")[:80])
    return answer


_OBSTRUCTION_PROMPT = (
    "这是终端上报的遮挡摄像头报警附带的画面。"
    "请判断镜头是不是真的被挡住或失效。"
    "如果能看清人脸、车厢、窗外景物或路面，回答：有画面。"
    "如果画面全黑、糊成一片、被手或物体挡住镜头，回答：已遮挡。"
    "只回答这两个词里的一个：有画面、已遮挡。"
)


def parse_obstruction_answer(text: str) -> bool | None:
    """True=画面正常（不是遮挡），False=镜头确实被挡，None=看不清。"""
    raw = (text or "").strip().replace(" ", "").replace("\n", "")
    if not raw:
        return None
    if "已遮挡" in raw or "被挡" in raw or "全黑" in raw:
        return False
    if "有画面" in raw:
        return True
    return None


async def _fetch_adas_bytes(url: str) -> bytes | None:
    path = str(url or "").strip()
    if not path.startswith("/"):
        return None
    try:
        async with httpx.AsyncClient(timeout=20, trust_env=False) as client:
            resp = await client.get("http://127.0.0.1:8800" + path)
    except Exception as exc:  # noqa: BLE001
        logger.warning("读取报警附件失败 %s: %s", path[:80], exc)
        return None
    if resp.status_code != 200 or not resp.content:
        return None
    return resp.content


def _jpeg_frame(video: bytes) -> bytes | None:
    if not video or len(video) < 32:
        return None
    try:
        with tempfile.TemporaryDirectory() as folder:
            src = Path(folder) / "clip.mp4"
            dest = Path(folder) / "frame.jpg"
            src.write_bytes(video)
            subprocess.run(
                ["ffmpeg", "-y", "-ss", "1", "-i", str(src), "-frames:v", "1", str(dest)],
                check=False,
                capture_output=True,
                timeout=20,
            )
            if dest.is_file():
                data = dest.read_bytes()
                if data[:2] == b"\xff\xd8":
                    return data
    except (OSError, subprocess.SubprocessError):
        return None
    return None


async def _obstruction_jpeg(media: dict | None) -> bytes | None:
    if not isinstance(media, dict):
        return None
    for item in media.get("images") or []:
        if not isinstance(item, dict):
            continue
        data = await _fetch_adas_bytes(str(item.get("url") or ""))
        if data and data[:2] == b"\xff\xd8":
            return data
    for item in media.get("videos") or []:
        if not isinstance(item, dict):
            continue
        data = await _fetch_adas_bytes(str(item.get("url") or ""))
        frame = _jpeg_frame(data) if data else None
        if frame:
            return frame
    return None


async def _ask_vision(prompt: str, filename: str, image: bytes, session_prefix: str) -> str | None:
    if not image or image[:2] != b"\xff\xd8":
        return None
    if not await agent_worker_client.configured_async():
        return None
    user_id = "cesg_vision_check"
    session_id = f"{session_prefix}_{uuid.uuid4().hex[:16]}"
    company = cached_default_company() or "三峰城服"
    try:
        uploaded = await agent_worker_client.upload_chat_file(
            user_id=user_id,
            session_id=session_id,
            filename=filename,
            content=image,
            content_type="image/jpeg",
        )
        ref = _image_ref(uploaded, user_id=user_id, session_id=session_id, filename=filename)
        text = await agent_worker_client.chat_collect_text(
            user_id=user_id,
            company=company,
            session_id=session_id,
            input_messages=[{"role": "user", "content": [
                {"type": "text", "text": prompt},
                {"type": "image", "image_url": ref},
            ]}],
        )
    except Exception as exc:  # noqa: BLE001
        logger.warning("视觉判断失败: %s", exc)
        return None
    return text


async def obstruction_picture_is_clear(media: dict | None) -> bool | None:
    """证据能看清人和景物时返回 True，表示这不是镜头遮挡。"""
    image = await _obstruction_jpeg(media)
    if image is None:
        return None
    text = await _ask_vision(_OBSTRUCTION_PROMPT, "obstruction.jpg", image, "obstruction")
    answer = parse_obstruction_answer(text or "")
    logger.info("遮挡画面判断 answer=%s raw=%s", answer, (text or "")[:80])
    return answer


def load_evidence_jpegs(root: Path, violation_id: int) -> list[tuple[str, bytes]]:
    folder = root / str(int(violation_id))
    if not folder.is_dir():
        return []
    images: list[tuple[str, bytes]] = []
    for path in sorted(folder.glob("ch*.jpg")):
        try:
            data = path.read_bytes()
        except OSError:
            continue
        if len(data) >= 32 and data[:2] == b"\xff\xd8":
            images.append((path.name, data))
    return images
