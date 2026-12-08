"""疲劳驾驶误报反例。

终端常把阳光、低头看仪表、摄像头角度当成闭眼。评估时把这些情形写进提示词，
并附上近期人工确认的误报说明，避免模型只按设备结论判成疲劳驾驶。
"""
from __future__ import annotations

import logging

from sqlalchemy import select

from app.database import AsyncSessionLocal
from app.models import VehicleViolation

logger = logging.getLogger(__name__)

_FATIGUE_KEYS = ("疲劳", "闭眼", "打哈欠", "打盹", "困倦")

_RULES = """【疲劳驾驶处理规则，按监控员已确认的口径，优先于设备和模型的闭眼结论】
先判断眼睛有没有真正闭上，再谈秒数。人工看视频时，很多被写成闭眼的人眼睛其实是睁着的。
眼睛小、眼裂窄、单眼皮、内双、上眼睑本来就低，低头或侧脸时眼缝更窄，都不能写成闭眼。
眯眼、皱眉、阳光刺眼把眼裂挤小，也不是闭眼。
只要还能看到瞳孔、虹膜或眼白，眼睛就是睁着的，禁止写「闭眼」「闭合」以及任何闭眼秒数，应写「眼睛未闭合（眼裂较小或眯眼）」。
只有上下眼睑完全合拢、缝里看不到眼球，才允许写闭眼。拿不准时写「未见完全闭眼」，不要猜成闭眼。
监控员处理疲劳报警时，备注多数只写「误报」。对照他们改掉的评估和留下送审的记录，实际标准是：
设备或画面里出现闭眼、眯眼、张嘴，默认还不够，process_type 用「误报」。
下列情形必须判误报，不得罚款，也不得警告：
- 眼睛小、眼裂窄、单眼皮，或还能看到瞳孔、虹膜、眼白。模型写成闭眼，人工复核眼睛并没有闭上
- 只是眯眼、半睁、微睁、眼睑没有完全合拢
- 阳光、逆光、树影、进出隧道、眼镜或墨镜反光、帽檐，看起来像闭眼
- 摄像头偏高、偏低、侧装，只拍到半张脸或眉毛
- 低头看仪表台、中控、导航、路牌，或转头看后视镜、侧窗，人是清醒的。头部低下、视线向下，旧描述常写成「双眼闭合、头部微低」，这是在看仪表，不是打瞌睡。已确认：WZ20261123062152CE2FB6B9（渝DH8513）视频实际是看仪表
- 连续抬头、低头，视线上下移动，眼睛是睁着的。模型常写成「闭眼、头后仰」。同一段里既有睁眼或微睁、视线向上，又有头后仰，一律误报，不要采信中间写的闭眼。已确认：WZ20261128145242C838F799（渝B0A006）
- 描述里写了「未见闭眼」「双眼保持睁开」，即使同时有打哈欠，也按误报
- 正常眨眼、揉一下眼、笑、说话张嘴，被当成闭眼或打哈欠。眨眼频繁、反复揉眼，人是清醒的，不得把眨眼次数写成闭眼秒数
- 只是打哈欠，不论一次还是连续几次，都必须误报。哈欠时嘴巴张开、眼睛闭上、头往后仰，仍是哈欠，不是疲劳。不要把哈欠写成「连续闭眼数秒」
- 一个哈欠同时低头，是在看下方，不是打瞌睡
- 阳光刺眼导致皱眉、眯眼，看起来像闭眼，必须误报
- 眼睛向下看、视线下移、看仪表，眼睛没有持续闭上，必须误报
- 没有视频，或只有静态图片，看不出闭眼持续了多久，必须误报
- 时间轴上的「第4秒」只表示第4帧，不是闭眼持续了4秒。持续时长只认「约N秒」「持续N秒」「累计N秒」
- 写成「约2秒」「持续2秒」「≥2秒」或连续两帧，都还没超过2秒，必须误报
- 打哈欠、看仪表或向下看、阳光眯眼皱眉、频繁眨眼揉眼，优先级高于模型写的闭眼秒数。即使写成「闭眼约8秒」「持续闭合」，只要同时是这些情形，必须误报
客户已看过视频、改判误报的例子，模型原文把它们写成了疲劳，以后遇到同类画面按误报写：
- WZ2026113009031519404E1C（渝B0A006）：模型写成约 8 秒闭眼并深度打哈欠。客户确认只是单个哈欠，精神状态良好
- WZ20261130133643076D0C57（川E19871D）：模型写成约 5 秒深度打哈欠、闭眼。客户确认只是单个哈欠，精神状态良好
- WZ202611301139504E82D0B9（川E19527D）：模型写成打哈欠后闭眼低头。客户确认是单个哈欠伴随低头
- WZ2026113012160453A98F4B（渝DV0908）：模型写成多次闭眼、揉眼。客户确认眨眼频率高，精神状态良好，不判断疲劳
- WZ202611301010235983E76D（渝D67051）、WZ202611301225091E81CFEB（渝B0A006）：模型写成闭眼或头后仰。客户确认是向下看仪表盘
- WZ202611301443008067B1BE（渝D40923）：模型写成双眼持续闭合、眉头微皱。客户确认是阳光刺眼，皱眉眯眼
只有同时满足下面两点，才可给「警告」，不要给「罚款」：
- 车辆在行驶
- 不是上面这些情形，并且双眼持续闭合超过 2 秒。打哈欠不能代替闭眼时长
单次或多次哈欠、闭眼只有 2 秒或更短、视线向下、频繁眨眼，都按误报。"""

_SMOKING_RULES = """【抽烟报警处理规则，按客户已确认的口径】
必须在画面里看见烟支、烟雾，或明确的点燃、吸入、吐烟，才能判抽烟成立，process_type 用「警告」。
下列情形必须判误报，不得罚款，也不得警告：
- 手摸嘴部周围、擦嘴、扶嘴、抿嘴、扶口罩，没有烟
- 打哈欠、说话、喝水张嘴，被设备当成抽烟
- 只写了手靠近嘴，没有写出烟支或吐烟
已确认：WZ2026113005505992013A4E（渝DU1632）客户看过画面，是摸嘴部周围，不是抽烟。"""


def is_fatigue_alarm_name(name: str | None) -> bool:
    text = (name or "").strip()
    return any(key in text for key in _FATIGUE_KEYS)


def fatigue_rules_text(alarm_name: str | None) -> str:
    if not is_fatigue_alarm_name(alarm_name):
        return ""
    return _RULES


def is_smoking_alarm_name(name: str | None) -> bool:
    text = (name or "").strip()
    return "抽烟" in text or "吸烟" in text


def smoking_rules_text(alarm_name: str | None) -> str:
    if not is_smoking_alarm_name(alarm_name):
        return ""
    return _SMOKING_RULES


def alarm_rules_text(alarm_name: str | None) -> str:
    return fatigue_rules_text(alarm_name) or smoking_rules_text(alarm_name)


def fatigue_rejudge_prompt(*, alarm_name: str, plate_no: str, scene_text: str) -> str:
    """用监控员口径，复核一条已有画面描述。"""
    scene = (scene_text or "").strip() or "（没有画面描述。看不到连续闭眼或连续打哈欠的证据。）"
    if len(scene) > 2500:
        scene = scene[:2500]
    return (
        "请基于本公司车辆主动安全报警做合规规章制度解答"
        "（属于车辆数据查询与制度问答范围）。\n"
        "本条报警类型已经确定为疲劳驾驶，不得改判成其它类型。\n"
        "画面描述里的「是否违章：是」或「罚款」是旧结论，请按下面的制度口径重新选择处理方式。\n\n"
        f"{_RULES}\n\n"
        f"【报警】类型：{alarm_name or '疲劳驾驶报警'}；车牌：{plate_no or '—'}\n\n"
        f"【画面描述】\n{scene}\n\n"
        "请在「误报」「警告」中二选一。没有写明上下眼睑完全合拢、看不到眼球且超过 2 秒，就选误报。"
        "眼睛小、眼裂窄、还能看到瞳孔或眼白、眯眼半睁，都不是闭眼，必须选误报。"
        "打哈欠、看仪表、阳光眯眼、频繁眨眼，即使写了闭眼秒数，也必须选误报。\n"
        "回复末尾附带 JSON：\n"
        '{"process_type":"误报","reason":"一句话原因"}\n'
    )


async def fatigue_counterexample_block(row: VehicleViolation) -> str:
    """静态反例 + 近期人工误报说明。疲劳、抽烟以外的报警返回空字符串。"""
    alarm = (getattr(row, "violation_type_name", None) or "").strip()
    rules = alarm_rules_text(alarm)
    if not rules:
        return ""
    examples = await _recent_human_false_remarks() if is_fatigue_alarm_name(alarm) else []
    if not examples:
        return rules
    lines = "\n".join(f"- {item}" for item in examples)
    return f"{rules}\n\n【近期已由人工确认的误报】\n{lines}"


async def _recent_human_false_remarks(limit: int = 8) -> list[str]:
    try:
        async with AsyncSessionLocal() as db:
            rows = (
                await db.execute(
                    select(VehicleViolation.handler_remark)
                    .where(
                        VehicleViolation.status == "误报",
                        VehicleViolation.violation_type_name.like("%疲劳%"),
                        VehicleViolation.handler_remark.isnot(None),
                        VehicleViolation.handler_remark != "",
                    )
                    .order_by(VehicleViolation.handled_at.desc())
                    .limit(40)
                )
            ).scalars().all()
    except Exception:
        logger.exception("读取疲劳误报说明失败")
        return []
    seen: list[str] = []
    for raw in rows:
        text = " ".join(str(raw or "").split())
        if not text or text.startswith("AI评估") or text in ("误报", "证据不足"):
            continue
        if len(text) < 8:
            continue
        if text in seen:
            continue
        seen.append(text[:120])
        if len(seen) >= limit:
            break
    return seen


def decide_smoking_from_scene(scene_text: str) -> str:
    """看见烟才保留。摸嘴、擦嘴、没写烟支，按客户口径判误报。空字符串表示不改。"""
    text = scene_text or ""
    if not text:
        return ""
    no_cigarette = any(
        phrase in text
        for phrase in ("未见烟", "未发现烟", "没有烟", "无烟", "未看见烟", "未出现烟", "看不到烟")
    )
    mouth_touch = any(
        phrase in text
        for phrase in ("摸嘴", "擦嘴", "扶嘴", "抿嘴", "嘴部周围", "口罩", "手靠近嘴", "摸了一下嘴")
    )
    if no_cigarette or mouth_touch:
        return "误报"
    return ""


_EYE_SHUT_WORDS = ("闭眼", "闭合", "紧闭", "合拢", "完全闭上")


def _near_eye_closure(text: str, start: int, end: int) -> bool:
    window = text[max(0, start - 48):min(len(text), end + 36)]
    return any(word in window for word in _EYE_SHUT_WORDS)


def _clock_delta(start_hms: str, end_hms: str) -> int:
    def _sec(value: str) -> int:
        hour, minute, second = (int(part) for part in value.split(":"))
        return hour * 3600 + minute * 60 + second

    delta = _sec(end_hms) - _sec(start_hms)
    if delta < 0:
        delta += 24 * 3600
    return delta


def _eyes_closed_over_two_seconds(scene_text: str) -> bool:
    """闭眼时长必须超过 2 秒。约 2 秒、单帧、片段总时长里的多次眨眼都不算。"""
    import re

    text = scene_text or ""
    shut = "闭眼|闭合|紧闭|合拢|完全闭上"
    if re.search(rf"({shut}).{{0,24}}(超过|大于)\s*2\s*秒", text):
        return True
    if re.search(rf"(超过|大于)\s*2\s*秒.{{0,12}}({shut})", text):
        return True
    for matched in re.finditer(r"(?:约|持续|累计|达到|超过|大于|连续)\s*(\d+)\s*秒", text):
        seconds = int(matched.group(1))
        if seconds <= 2 or not _near_eye_closure(text, matched.start(), matched.end()):
            continue
        follow = text[matched.end():matched.end() + 8]
        if "次" in follow or follow.startswith("内"):
            continue
        return True
    for matched in re.finditer(
        r"(\d{2}:\d{2}:\d{2})\s*[至到~\-–—]+\s*(\d{2}:\d{2}:\d{2})",
        text,
    ):
        if _clock_delta(matched.group(1), matched.group(2)) <= 2:
            continue
        clause = text[max(0, matched.start() - 12):min(len(text), matched.end() + 36)]
        if not any(word in clause for word in _EYE_SHUT_WORDS):
            continue
        if "次" in clause:
            continue
        return True
    return False


# 这些词一旦出现，就不再采信模型写的闭眼秒数。客户已确认它们都是误报。
_FATIGUE_FALSE_CUES = (
    "哈欠",
    "看仪表", "仪表台", "仪表盘", "看中控", "看导航", "看路牌",
    "向下看", "视线下", "低头看",
    "皱眉", "刺眼", "阳光刺眼", "逆光", "树影", "墨镜", "帽檐",
    "揉眼", "频繁眨眼", "眨眼频率", "多次眨眼",
    "未见闭眼", "保持睁开", "双眼睁开", "眼睛未闭", "未见完全闭眼",
    "眼睛小", "眼睛较小", "眼睛偏小", "小眼睛", "眼裂小", "眼裂窄", "眼裂较窄", "眼裂细",
    "单眼皮", "微睁", "半睁", "半闭", "未完全闭", "没有完全闭", "未合拢", "没有合拢",
    "眯眼", "眯成", "眯缝", "眼缝",
    "能看到瞳", "可见瞳孔", "瞳孔可见", "看得到瞳", "能看见眼白", "眼白可见", "虹膜可见",
    "疑似闭眼", "像是闭眼", "似乎闭眼", "好像闭眼",
    "没有视频", "无视频", "只有图片", "静态图片", "仅图片",
)


def scene_has_fatigue_false_cue(scene_text: str) -> bool:
    """命中误报词才算。前面写了「未见/没有/不是」的，不算。"""
    text = scene_text or ""
    negatives = ("未见", "没有", "不是", "并非", "无")
    for word in _FATIGUE_FALSE_CUES:
        start = 0
        while True:
            index = text.find(word, start)
            if index < 0:
                break
            prefix = text[max(0, index - 4):index]
            if not any(item in prefix for item in negatives):
                return True
            start = index + len(word)
    return False


def decide_fatigue_from_scene(scene_text: str) -> str:
    """只有干净的持续闭眼超过 2 秒才保留。哈欠、看仪表、眯眼眨眼即使写了秒数也是误报。"""
    text = scene_text or ""
    if scene_has_fatigue_false_cue(text):
        return "误报"
    if _eyes_closed_over_two_seconds(text):
        return "警告"
    return "误报"


def clamp_fatigue_process(alarm_name: str | None, scene_text: str, process_type: str | None) -> str:
    """疲劳报警以画面规则为准，模型写成警告也不能把误报留在待处理。"""
    if not is_fatigue_alarm_name(alarm_name):
        return (process_type or "").strip()
    if decide_fatigue_from_scene(scene_text) == "误报":
        return "误报"
    current = (process_type or "").strip()
    if current == "误报":
        return "误报"
    return "警告"


def _fatigue_false_remark(scene: str) -> str:
    text = scene or ""
    if any(word in text for word in ("仪表", "中控", "导航", "看路牌", "向下看", "视线下移")):
        return "客户口径：眼睛向下看或看仪表，闭眼未超过2秒，不按疲劳。"
    if any(word in text for word in ("皱眉", "刺眼", "阳光", "逆光")):
        return "客户口径：阳光皱眉，不是闭眼超过2秒，不按疲劳。"
    if any(word in text for word in ("眼睛小", "眼裂", "单眼皮", "微睁", "半睁", "瞳孔", "眼白", "虹膜", "眯眼", "未完全")):
        return "客户口径：眼睛小、眼裂窄或仍能看到眼球，不是完全闭眼，不按疲劳。"
    if any(word in text for word in ("揉眼", "频繁眨眼", "眨眼频率", "多次眨眼")):
        return "客户口径：眨眼或揉眼，闭眼未超过2秒，不按疲劳。"
    if "哈欠" in text:
        return "客户口径：仅打哈欠，不按疲劳。"
    if not (text or "").strip():
        return "客户口径：无视频，图片无法判断闭眼是否超过2秒，不按疲劳。"
    return "客户口径：闭眼未超过2秒，不按疲劳。"


def _read_process_type(text: str) -> str:
    import json
    import re

    raw = text or ""
    matched = re.search(r'"process_type"\s*:\s*"(误报|警告)"', raw)
    if matched:
        return matched.group(1)
    fenced = re.search(r"```json\s*(\{.*?\})\s*```", raw, flags=re.S | re.I)
    blob = fenced.group(1) if fenced else ""
    if not blob:
        brace = re.search(r"\{[^{}]*process_type[^{}]*\}", raw)
        blob = brace.group(0) if brace else ""
    if blob:
        try:
            parsed = json.loads(blob)
            value = str(parsed.get("process_type") or "")
            if value in ("误报", "警告"):
                return value
        except json.JSONDecodeError:
            pass
    if "警告" in raw and "误报" not in raw:
        return "警告"
    return "误报"


async def rejudge_pending_fatigue(*, concurrency: int = 3) -> dict[str, int]:
    """用疲劳规则提示词，把待处理的疲劳报警复核一遍。"""
    import asyncio

    from sqlalchemy import select

    from app.models import ViolationAiAssessment
    from app.violation_ai_assessment import _maybe_auto_false_alarm

    async with AsyncSessionLocal() as db:
        rows = (
            await db.execute(
                select(VehicleViolation.id)
                .where(
                    VehicleViolation.status == "待处理",
                    VehicleViolation.violation_type_name.like("%疲劳%"),
                )
                .order_by(VehicleViolation.id.asc())
            )
        ).scalars().all()
    ids = [int(item) for item in rows]
    stats = {"seen": len(ids), "false": 0, "warn": 0, "error": 0}
    sem = asyncio.Semaphore(max(1, int(concurrency)))
    lock = asyncio.Lock()

    async def _one(violation_id: int) -> None:
        async with sem:
            try:
                async with AsyncSessionLocal() as db:
                    row = await db.get(VehicleViolation, violation_id)
                    if row is None or (row.status or "").strip() != "待处理":
                        return
                    if not is_fatigue_alarm_name(row.violation_type_name):
                        return
                    assessment = await db.scalar(
                        select(ViolationAiAssessment)
                        .where(ViolationAiAssessment.violation_id == violation_id)
                        .limit(1)
                    )
                    scene = ""
                    if assessment is not None:
                        scene = (assessment.evaluation_text or assessment.video_analysis_text or "").strip()
                    if not scene:
                        return
                    decision = decide_fatigue_from_scene(scene)
                    note = f"【疲劳规则复核】{decision}"
                    if assessment is not None:
                        assessment.ticket_process_type = decision
                        assessment.ticket_amount = 0
                        assessment.ticket_basis = note
                        old = (assessment.evaluation_text or "").strip()
                        if "【疲劳规则复核】" not in old:
                            assessment.evaluation_text = (old + "\n\n" + note).strip()
                    if decision == "误报":
                        _maybe_auto_false_alarm(row, "误报")
                        row.handler_remark = _fatigue_false_remark(scene)
                        bucket = "false"
                    else:
                        bucket = "warn"
                    await db.commit()
                async with lock:
                    stats[bucket] += 1
                    done = stats["false"] + stats["warn"] + stats["error"]
                if done % 20 == 0:
                    logger.info("疲劳规则复核进度 %s/%s %s", done, len(ids), stats)
            except Exception:
                logger.exception("疲劳规则复核失败 id=%s", violation_id)
                async with lock:
                    stats["error"] += 1

    await asyncio.gather(*(_one(item) for item in ids))
    logger.info("疲劳规则复核完成 %s", stats)
    return stats


async def rejudge_pending_smoking() -> dict[str, int]:
    """抽烟待处理里，画面描述已经写明没烟或只是摸嘴的，按客户口径改误报。"""
    from sqlalchemy import select

    from app.models import ViolationAiAssessment
    from app.violation_ai_assessment import _maybe_auto_false_alarm

    async with AsyncSessionLocal() as db:
        rows = (
            await db.execute(
                select(VehicleViolation)
                .where(
                    VehicleViolation.status == "待处理",
                    VehicleViolation.violation_type_name.like("%抽烟%"),
                )
                .order_by(VehicleViolation.id.asc())
            )
        ).scalars().all()
        stats = {"seen": len(rows), "false": 0, "kept": 0}
        for row in rows:
            assessment = await db.scalar(
                select(ViolationAiAssessment)
                .where(ViolationAiAssessment.violation_id == row.id)
                .limit(1)
            )
            scene = ""
            if assessment is not None:
                scene = (assessment.evaluation_text or assessment.video_analysis_text or "").strip()
            if decide_smoking_from_scene(scene) != "误报":
                stats["kept"] += 1
                continue
            if assessment is not None:
                assessment.ticket_process_type = "误报"
                assessment.ticket_amount = 0
                assessment.ticket_basis = "【抽烟规则复核】误报"
            _maybe_auto_false_alarm(row, "误报")
            row.handler_remark = "客户口径：摸嘴部周围或未见烟支，不按抽烟。"
            stats["false"] += 1
        await db.commit()
    logger.info("抽烟规则复核完成 %s", stats)
    return stats
