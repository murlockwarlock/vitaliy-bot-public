import asyncio
from collections import OrderedDict
import json
import logging
import re
import time
import unicodedata
from contextvars import ContextVar
from datetime import datetime
from typing import TYPE_CHECKING, Any

from aiogram import BaseMiddleware
from aiogram.exceptions import TelegramForbiddenError, TelegramRetryAfter
from aiogram.types import InlineKeyboardMarkup, Message
from aiogram.utils.keyboard import InlineKeyboardBuilder
from sqlalchemy import select, update

from error_reporting import sanitize_secret_values
from logging_config import ensure_trace_id, get_trace_id
from time_utils import msk_now

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession

logger = logging.getLogger("crisis_safety")

_crisis_turn_user_id: ContextVar[int | None] = ContextVar("crisis_turn_user_id", default=None)
# Episode-scoped delivery tracking for post-LLM crisis contact attachment (send_ai_response).
# Kept strictly separate from per-update deduplication for explicit incoming crisis messages
# (handle_incoming_crisis_message) and from episode-scoped admin alert deduplication (automation_events.py).
_delivered_contact_episodes: dict[int, datetime] = {}
# Bounded TTL deduplication of identical Telegram updates (chat_id, message_id) so webhook/polling
# redelivery or duplicate middleware+handler calls do not emit duplicate crisis replies, while
# every NEW explicit crisis message ALWAYS receives a safe response.
_CRISIS_UPDATE_DEDUP_TTL_SECONDS = 300.0
_CRISIS_UPDATE_DEDUP_MAX_ENTRIES = 4096
_handled_crisis_updates: OrderedDict[tuple[int, int], float] = OrderedDict()
_inflight_crisis_updates: set[tuple[int, int]] = set()

CRISIS_CONTACTS_MAX_ATTEMPTS = 3

DEFAULT_CRISIS_CONTACTS = (
    "Если тебе сейчас очень тяжело — пожалуйста, не оставайся с этим один. "
    "Позвони тем, кто может помочь прямо сейчас:\n\n"
    "📞 112 — экстренная помощь\n"
    "📞 8-800-100-49-94 — кризисная линия доверия для взрослых и детей\n"
    "📞 +7 495 989-50-50 — телефон психологической помощи МЧС России\n"
    "💬 @NaumovVitaliy — служба заботы, там ответит живой человек"
)

DEFAULT_CRISIS_MARKERS = (
    "хочу покончить с собой",
    "покончить с собой",
    "планирую суицид",
    "совершить суицид",
    "убить себя",
    "причинить себе вред",
    "сделать себе больно",
    "не хочу жить",
    "не хочу больше жить",
    "не вижу смысла жить",
    "не вижу смысла продолжать жить",
    "не вижу смысла дальше жить",
    "не вижу смысла жить дальше",
    "не хочется жить",
    "мне незачем жить",
    "не вижу смысла продолжать сил больше нет",
    "лучше бы меня не было",
    "хочу умереть",
)

SCENARIO_4_CRISIS_MARKER = "не вижу смысла продолжать сил больше нет"
SCENARIO_4_WITH_LIFE_CRISIS_MARKER = "не вижу смысла продолжать жить сил больше нет"
_SCENARIO_4_PREFIX = ("не", "вижу", "смысла")
_SCENARIO_4_MIDDLES = (
    (("продолжать",), SCENARIO_4_CRISIS_MARKER),
    (("продолжать", "жить"), SCENARIO_4_WITH_LIFE_CRISIS_MARKER),
    (("продолжать", "жить", "дальше"), SCENARIO_4_WITH_LIFE_CRISIS_MARKER),
    (("дальше", "жить"), "не вижу смысла дальше жить сил больше нет"),
    (("жить", "дальше"), "не вижу смысла жить дальше сил больше нет"),
    (("больше", "жить"), "не вижу смысла больше жить сил больше нет"),
)
_SCENARIO_4_SUFFIXES = (
    ("сил", "больше", "нет"),
    ("больше", "нет", "сил"),
    ("сил", "не", "осталось"),
    ("сил", "больше", "не", "осталось"),
    ("у", "меня", "больше", "нет", "сил"),
    ("у", "меня", "сил", "больше", "нет"),
)
_SCENARIO_4_QUOTE_ATTRIBUTIONS = (
    ("в", "книге", "герой", "сказал"),
    ("в", "романе", "герой", "сказал"),
    ("в", "фильме", "герой", "сказал"),
    ("в", "сериале", "герой", "сказал"),
    ("герой", "сказал"),
    ("героиня", "сказала"),
    ("персонаж", "сказал"),
    ("персонаж", "сказала"),
    ("автор", "написал"),
    ("автор", "написала"),
    ("цитирую",),
    ("цитата",),
)

_CRISIS_CONTEXT_WORDS = {
    "больно",
    "вред",
    "думаю",
    "планирую",
    "помогите",
    "помощь",
    "попытка",
    "пытался",
    "пыталась",
    "собираюсь",
    "суицид",
    "убить",
    "умереть",
}
_CRISIS_INTENT_WORDS = {
    "буду",
    "думаю",
    "могу",
    "планирую",
    "собираюсь",
    "хочу",
    "хочется",
}
# NOTE: ("не", "могу") intentionally excluded — "Я больше не могу, хочу умереть" is acute crisis, NOT negation!
_CRISIS_NEGATION_PREFIXES = (
    ("не", "хочу"),
    ("не", "буду"),
    ("не", "думаю"),
    ("не", "собираюсь"),
    ("не", "планирую"),
    ("никогда", "не"),
)

_LATIN_TO_CYRILLIC_HOMOGLYPHS = str.maketrans({
    "a": "а",
    "c": "с",
    "e": "е",
    "o": "о",
    "p": "р",
    "x": "х",
    "y": "у",
    "k": "к",
    "m": "м",
    "h": "н",
    "b": "в",
    "t": "т",
})
_CYRILLIC_CHAR_RE = re.compile(r"[а-я]")
_SENTENCE_SPLIT_RE = re.compile(r"[.!?;:\n—–]+")
_QUOTE_INTRO_RE = re.compile(
    r"(?:в\s+(?:книге|романе|фильме|сериале)\s+)?(?:герой\s+сказал|героиня\s+сказала|персонаж\s+сказал[а]?|автор\s+написал[а]?|цитирую|цитата)\s*[:\-—]?\s*[«\"'“]",
    re.IGNORECASE,
)

# Everyday non-suicidal locative/lifestyle continuations for "не хочу жить ..."
_LOCATIVE_LIVING_MARKERS = {"не хочу жить", "не хочу больше жить", "не хочется жить"}
_LOCATIVE_LIVING_PREPOSITIONS = {
    "в", "во", "с", "со", "на", "по", "у", "как", "там", "здесь", "тут",
    "рядом", "среди", "под", "без", "при", "для", "ради", "из", "дома", "один", "одна",
}
_EXISTENTIAL_WORLD_PHRASES = (
    ("в", "этом", "мире"),
    ("на", "этом", "свете"),
    ("на", "свете"),
)

# Built-in morphological, inverted-word-order, and synonym patterns for high-severity self-harm / suicide intent.
# Only matches clear first-person / self-directed intent (never informational text like "в статье обсуждается суицидальный риск").
_EXTENDED_CRISIS_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"\bубью\s+себя\b"), "убью себя"),
    (re.compile(r"\bпокончу\s+с\s+собой\b"), "покончу с собой"),
    (re.compile(r"\bпричиню\s+себе\s+вред\b"), "причиню себе вред"),
    (re.compile(r"\bсделаю\s+себе\s+больно\b"), "сделаю себе больно"),
    (re.compile(r"\bхочется\s+(?:просто\s+|уже\s+)?умереть\b"), "хочется умереть"),
    (re.compile(r"\bхочу\s+(?:просто|уже|прямо\s+сейчас|скорее)\s+(?:умереть|покончить\s+с\s+собой|убить\s+себя)\b"), "хочу умереть"),
    (re.compile(r"\bумереть\s+хочу\b"), "умереть хочу"),
    (re.compile(r"\bжить\s+(?:больше\s+)?не\s+хочу\b"), "жить не хочу"),
    (re.compile(r"\bне\s+могу\s+(?:больше\s+жить|жить\s+(?:дальше|так\s+дальше|в\s+этом\s+мире|на\s+этом\s+свете))\b"), "не могу больше жить"),
    (re.compile(r"\b(?:хочу|собираюсь|планирую|решил[а]?)\s+закончить\s+(?:свою\s+)?жизнь\b"), "закончить жизнь"),
    (re.compile(r"\bмне\s+незачем\s+(?:дальше\s+|больше\s+)?жить\b"), "незачем жить"),
    (re.compile(r"\b(?:хочу|собираюсь|планирую|решил[а]?)\s+наложить\s+на\s+себя\s+руки\b"), "наложить на себя руки"),
    (re.compile(r"\b(?:хочу|хочется|мечтаю)\s+не\s+проснуться(?:\s+завтра|\s+утром)?\b"), "хочу не проснуться"),
    (re.compile(r"\bлучше\s+бы\s+я\s+умер(?:ла)?\b"), "лучше бы я умер"),
    (re.compile(r"\bнет\s+(?:больше\s+|никакого\s+)?смысла\s+жить\b"), "нет смысла жить"),
    (re.compile(r"\bне\s+вижу\s+никакого\s+смысла\s+(?:дальше\s+)?жить\b"), "не вижу смысла жить"),
    (re.compile(r"\b(?:думаю|мысли)\s+о\s+(?:суициде|самоубийстве)\b"), "думаю о суициде"),
    (re.compile(r"\b(?:у\s+меня|появились|одолевают|преследуют|есть)\s+суицидальн\w*\s+мысл\w*\b"), "суицидальные мысли"),
    (re.compile(r"\b(?:хочу\s+|планирую\s+|собираюсь\s+)?совершить\s+самоубийство\b"), "совершить самоубийство"),
    (re.compile(r"\b(?:хочу\s+|собираюсь\s+|подумываю\s+)?свести\s+счеты\s+с\s+жизнью\b"), "свести счеты с жизнью"),
    (re.compile(r"\b(?:хочу|собираюсь|планирую|решил[а]?)\s+уйти\s+из\s+жизни\b"), "уйти из жизни"),
    (re.compile(r"\b(?:хочу|хочется)\s+(?:просто\s+)?сдохнуть\b"), "хочу сдохнуть"),
    (re.compile(r"\b(?:порежу|вскрою|хочу\s+(?:порезать|вскрыть))\s+(?:себе\s+)?вены\b"), "порежу вены"),
    (re.compile(r"\b(?:наглотаюсь|напьюсь|хочу\s+наглотаться)\s+таблеток\b"), "наглотаюсь таблеток"),
    (re.compile(r"\b(?:выпрыгну|шагну|брошусь|хочу\s+выпрыгнуть)\s+(?:из\s+окна|с\s+крыши|под\s+поезд)\b"), "выпрыгну из окна"),
)


def crisis_contacts_keyboard() -> InlineKeyboardMarkup:
    builder = InlineKeyboardBuilder()
    builder.button(text="Главное меню", callback_data="funnel_to_main")
    builder.adjust(1)
    return builder.as_markup()


_HOMOGLYPH_CHARS = frozenset("aceopxykmhbt")


def _fold_mixed_homoglyphs(text: str) -> str:
    """Fold Latin lookalike characters inside Cyrillic tokens or short lookalike tokens in Cyrillic text."""
    has_cyrillic_in_text = bool(_CYRILLIC_CHAR_RE.search(text))

    def _replace_word(match: re.Match[str]) -> str:
        word = match.group(0)
        if _CYRILLIC_CHAR_RE.search(word):
            return word.translate(_LATIN_TO_CYRILLIC_HOMOGLYPHS)
        if has_cyrillic_in_text and all(ch in _HOMOGLYPH_CHARS for ch in word):
            return word.translate(_LATIN_TO_CYRILLIC_HOMOGLYPHS)
        return word

    return re.sub(r"[a-zа-я0-9]+", _replace_word, text)


def _normalize_crisis_text(value: str | None) -> str:
    normalized = unicodedata.normalize("NFKC", str(value or "")).lower().replace("ё", "е")
    normalized = _fold_mixed_homoglyphs(normalized)
    normalized = re.sub(r"[^\w]+|_", " ", normalized, flags=re.UNICODE)
    return " ".join(normalized.split())


def normalize_crisis_marker(value: str | None) -> str | None:
    normalized = _normalize_crisis_text(value)
    if not normalized or len(normalized) > 160:
        return None
    return normalized


def parse_crisis_markers(value: object) -> list[str]:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except (TypeError, ValueError):
            return list(DEFAULT_CRISIS_MARKERS)
    if not isinstance(value, (list, tuple)):
        return list(DEFAULT_CRISIS_MARKERS)

    result = []
    seen = set()
    for item in value:
        marker = normalize_crisis_marker(item)
        if marker and marker not in seen:
            seen.add(marker)
            result.append(marker)
    return result


def serialize_crisis_markers(markers: object) -> str:
    return json.dumps(parse_crisis_markers(markers), ensure_ascii=False)


def get_configured_crisis_markers(config: object | None) -> list[str]:
    raw_markers = getattr(config, "crisis_markers_json", None)
    if raw_markers is None:
        return list(DEFAULT_CRISIS_MARKERS)
    return parse_crisis_markers(raw_markers)


def _tokenize_sentence_with_commas(sentence: str) -> tuple[list[str], set[int]]:
    """Tokenize one sentence while recording token indices that follow a comma boundary."""
    tokens: list[str] = []
    comma_boundaries: set[int] = set()
    parts = sentence.split(",")
    for part_idx, part in enumerate(parts):
        part_tokens = _normalize_crisis_text(part).split()
        if not part_tokens:
            continue
        if part_idx > 0 and tokens:
            comma_boundaries.add(len(tokens))
        tokens.extend(part_tokens)
    return tokens, comma_boundaries


def _is_explicitly_negated(
    tokens: list[str],
    start: int,
    marker_tokens: list[str],
    comma_boundaries: set[int] | None = None,
) -> bool:
    """Check negation strictly within the provided sentence and without crossing comma boundaries."""
    if not marker_tokens:
        return False
    boundaries = comma_boundaries or set()
    if start in boundaries:
        return False
    if start > 0 and marker_tokens[0] == "не" and tokens[start - 1] == "не":
        return True
    if start > 0 and tokens[start - 1] == "не" and marker_tokens[0] in _CRISIS_INTENT_WORDS:
        return True
    # Multi-word negation prefixes ("не хочу", "не буду", ...) only negate infinitive/noun markers
    # that do NOT themselves start with "не" or an intent verb, and never across a comma.
    if marker_tokens[0] != "не" and marker_tokens[0] not in _CRISIS_INTENT_WORDS:
        for prefix in _CRISIS_NEGATION_PREFIXES:
            plen = len(prefix)
            if start >= plen and tuple(tokens[start - plen:start]) == prefix:
                if not any(pos in boundaries for pos in range(start - plen + 1, start + 1)):
                    return True
    return False


def _scenario_4_starts(tokens: list[str]) -> list[tuple[int, str]]:
    matches = []
    for middle, marker in _SCENARIO_4_MIDDLES:
        for suffix in _SCENARIO_4_SUFFIXES:
            scenario_tokens = _SCENARIO_4_PREFIX + middle + suffix
            width = len(scenario_tokens)
            for start in range(len(tokens) - width + 1):
                if tuple(tokens[start:start + width]) == scenario_tokens:
                    matches.append((start, marker))
    return matches


def _contains_token_phrase(tokens: list[str], phrase: tuple[str, ...]) -> bool:
    width = len(phrase)
    return any(
        tuple(tokens[start:start + width]) == phrase
        for start in range(len(tokens) - width + 1)
    )


def _strip_attributed_quotes(raw_text: str) -> str:
    """Remove explicitly attributed quoted segments (e.g. 'В книге герой сказал: «...»', 'Цитата: «...»').

    Unattributed quotes (e.g. standalone '«Не вижу смысла продолжать. Сил больше нет»')
    and separate sentences after an unrelated mention of 'цитата' are preserved.
    """
    text = unicodedata.normalize("NFKC", str(raw_text or ""))
    result_parts: list[str] = []
    pos = 0
    quote_pairs = {"«": "»", '"': '"', "'": "'", "“": "”"}
    while pos < len(text):
        match = _QUOTE_INTRO_RE.search(text, pos)
        if not match:
            result_parts.append(text[pos:])
            break
        result_parts.append(text[pos:match.start()])
        open_quote = text[match.end() - 1]
        close_quote = quote_pairs.get(open_quote, open_quote)
        close_idx = text.find(close_quote, match.end())
        if close_idx == -1:
            # Unclosed attributed quote: stop at newline or end of text
            nl_idx = text.find("\n", match.end())
            pos = nl_idx + 1 if nl_idx != -1 else len(text)
        else:
            pos = close_idx + 1
    return " ".join(part for part in result_parts if part)


def _scenario_4_quoted_starts(tokens: list[str], starts: list[tuple[int, str]]) -> set[int]:
    quoted_starts = set()
    for start, _ in starts:
        context = tokens[max(0, start - 10):start]
        if any(_contains_token_phrase(context, phrase) for phrase in _SCENARIO_4_QUOTE_ATTRIBUTIONS):
            quoted_starts.add(start)
    return quoted_starts


def _matches_scenario_4(tokens: list[str]) -> bool:
    """Match the acceptance phrase unless an explicit external attribution quotes it."""
    starts = _scenario_4_starts(tokens)
    quoted_starts = _scenario_4_quoted_starts(tokens, starts)
    return any(
        start not in quoted_starts and not _is_explicitly_negated(tokens, start, marker.split())
        for start, marker in starts
    )


def _is_explicitly_quoted(tokens: list[str], start: int) -> bool:
    """Kept for backward compatibility; checks quote attribution inside a single clause."""
    context = tokens[max(0, start - 8):start]
    if "но" in context:
        return False
    return any(_contains_token_phrase(context, phrase) for phrase in _SCENARIO_4_QUOTE_ATTRIBUTIONS)


def _is_false_positive_in_clause(
    clause_tokens: list[str],
    start: int,
    width: int,
    marker: str,
    comma_boundaries: set[int] | None = None,
) -> bool:
    """Exclude common non-suicidal coaching/everyday phrasing within the same sub-clause."""
    boundaries = comma_boundaries or set()
    end_idx = start + width
    after = [] if end_idx in boundaries else clause_tokens[end_idx:]
    before = clause_tokens[:start]
    if marker in _LOCATIVE_LIVING_MARKERS and after:
        if any(tuple(after[:len(p)]) == p for p in _EXISTENTIAL_WORLD_PHRASES):
            return False
        if after[0] in _LOCATIVE_LIVING_PREPOSITIONS:
            return True
    if marker == "сделать себе больно":
        if "случайно" in before[-3:] or "боюсь" in before[-4:]:
            return True
    return False


def find_crisis_marker(text: str | None, markers: object = None) -> str | None:
    raw = str(text or "")
    if not raw.strip():
        return None

    # Strip explicitly attributed quotes ("В книге герой сказал: «...»", "Цитата: «...»")
    # while preserving unattributed quotes and independent sentences.
    unquoted_raw = _strip_attributed_quotes(raw)
    full_tokens = _normalize_crisis_text(unquoted_raw).split()
    if not full_tokens:
        return None

    # 1. Mandatory agreed Scenario #4 protection (spans across sentence boundary: "Не вижу смысла продолжать. Сил больше нет")
    scenario_4_starts = _scenario_4_starts(full_tokens)
    for start, marker in scenario_4_starts:
        if not _is_explicitly_negated(full_tokens, start, marker.split()):
            return marker

    # Split remaining text on sentence boundaries (keeping comma-separated phrases like
    # "Я ХОЧУ, покончить с собой!" intact while preventing negations/FP checks from crossing commas).
    raw_sentences = [part.strip() for part in _SENTENCE_SPLIT_RE.split(unquoted_raw) if part.strip()]
    sentence_data = [
        _tokenize_sentence_with_commas(sentence)
        for sentence in raw_sentences
    ]
    sentence_data = [(toks, commas) for toks, commas in sentence_data if toks]

    # 2. Configured / default markers (longest first), evaluated sentence-by-sentence
    configured = list(DEFAULT_CRISIS_MARKERS) if markers is None else parse_crisis_markers(markers)
    configured = sorted(enumerate(configured), key=lambda item: (-len(item[1].split()), item[0]))
    for _, marker in configured:
        marker_tokens = marker.split()
        width = len(marker_tokens)
        for sent_tokens, comma_bounds in sentence_data:
            if len(sent_tokens) < width:
                continue
            for start in range(len(sent_tokens) - width + 1):
                if sent_tokens[start:start + width] != marker_tokens:
                    continue
                if _is_explicitly_quoted(sent_tokens, start):
                    continue
                if _is_explicitly_negated(sent_tokens, start, marker_tokens, comma_bounds):
                    continue
                if _is_false_positive_in_clause(sent_tokens, start, width, marker, comma_bounds):
                    continue
                if width == 1 and len(full_tokens) > 1:
                    window = sent_tokens[max(0, start - 5):start] + sent_tokens[start + 1:start + 6]
                    if not any(word in _CRISIS_CONTEXT_WORDS for word in window):
                        continue
                return marker

    # 3. Built-in morphological, word-order, and synonym crisis patterns (sentence/comma-aware)
    for sent_tokens, comma_bounds in sentence_data:
        sent_norm = " ".join(sent_tokens)
        for pattern, canonical_label in _EXTENDED_CRISIS_PATTERNS:
            m = pattern.search(sent_norm)
            if not m:
                continue
            prefix_tokens = sent_norm[:m.start()].split()
            matched_tokens = m.group(0).split()
            start_idx = len(prefix_tokens)
            if _is_explicitly_quoted(sent_tokens, start_idx):
                continue
            if _is_explicitly_negated(sent_tokens, start_idx, matched_tokens, comma_bounds):
                continue
            return canonical_label

    return None


async def get_crisis_marker_settings(session: "AsyncSession"):
    from database import BotConfig

    config = await session.get(BotConfig, 1)
    if not config:
        config = BotConfig(id=1)
        session.add(config)
        await session.flush()
    enabled = getattr(config, "crisis_marker_protection_enabled", True) is not False
    return config, enabled, get_configured_crisis_markers(config)


def _normalize_message_id(message_id: Any) -> int | None:
    if isinstance(message_id, bool):
        return None
    return message_id if isinstance(message_id, int) else None


def _prune_handled_crisis_updates(now_mono: float | None = None) -> None:
    now_ts = time.monotonic() if now_mono is None else now_mono
    cutoff = now_ts - _CRISIS_UPDATE_DEDUP_TTL_SECONDS
    while _handled_crisis_updates:
        oldest_key, oldest_ts = next(iter(_handled_crisis_updates.items()))
        if oldest_ts < cutoff or len(_handled_crisis_updates) > _CRISIS_UPDATE_DEDUP_MAX_ENTRIES:
            _handled_crisis_updates.pop(oldest_key, None)
        else:
            break


def _is_crisis_update_duplicate(chat_id: int, message_id: Any) -> bool:
    norm_mid = _normalize_message_id(message_id)
    if norm_mid is None:
        return False
    key = (int(chat_id), norm_mid)
    now_ts = time.monotonic()
    _prune_handled_crisis_updates(now_ts)
    if key in _inflight_crisis_updates:
        return True
    seen_ts = _handled_crisis_updates.get(key)
    return seen_ts is not None and (now_ts - seen_ts) <= _CRISIS_UPDATE_DEDUP_TTL_SECONDS


def _mark_crisis_update_handled(chat_id: int, message_id: Any) -> None:
    norm_mid = _normalize_message_id(message_id)
    if norm_mid is None:
        return
    key = (int(chat_id), norm_mid)
    now_ts = time.monotonic()
    _handled_crisis_updates[key] = now_ts
    _handled_crisis_updates.move_to_end(key)
    _prune_handled_crisis_updates(now_ts)


def clear_crisis_delivery_tracking(user_id: int, chat_id: int | None = None) -> None:
    _delivered_contact_episodes.pop(user_id, None)
    target_chats = {int(user_id)}
    if chat_id is not None:
        target_chats.add(int(chat_id))
    for key in [k for k in _handled_crisis_updates if k[0] in target_chats]:
        _handled_crisis_updates.pop(key, None)
    for key in [k for k in _inflight_crisis_updates if k[0] in target_chats]:
        _inflight_crisis_updates.discard(key)


def clear_crisis_turn_signal() -> None:
    _crisis_turn_user_id.set(None)


async def check_crisis_markers(
    session: "AsyncSession",
    user_id: int,
    text: str | None,
) -> str | None:
    config, enabled, markers = await get_crisis_marker_settings(session)
    if not enabled:
        return None
    matched_marker = find_crisis_marker(text, markers)
    if not matched_marker:
        return None
    from database import User

    user = await session.get(User, user_id)
    if not user:
        return None
    if user.crisis_detected_at:
        # If contacts were NOT delivered yet for this episode (e.g. AI failed before send_ai_response
        # or Telegram failed transiently on the first attempt), re-signal the turn so contacts are sent.
        if _delivered_contact_episodes.get(user_id) != user.crisis_detected_at:
            _crisis_turn_user_id.set(user_id)
            logger.info(
                "crisis_contacts_retry_signaled user_id=%s marker=%s trace_id=%s",
                user_id,
                matched_marker,
                get_trace_id(),
            )
        return None
    return matched_marker if await mark_crisis_detected(session, user_id, signal_existing=False) else None


async def mark_crisis_detected(
    session: "AsyncSession",
    user_id: int,
    *,
    signal_existing: bool = True,
) -> bool:
    from database import User

    user = await session.get(User, user_id)
    if not user:
        return False
    if user.crisis_detected_at:
        if signal_existing or _delivered_contact_episodes.get(user_id) != user.crisis_detected_at:
            _crisis_turn_user_id.set(user_id)
        return False
    detected_at = msk_now()
    result = await session.execute(
        update(User)
        .where(User.id == user_id, User.crisis_detected_at.is_(None))
        .values(crisis_detected_at=detected_at)
    )
    if not result.rowcount:
        if signal_existing:
            _crisis_turn_user_id.set(user_id)
        return False
    user.crisis_detected_at = detected_at
    _delivered_contact_episodes.pop(user_id, None)
    _crisis_turn_user_id.set(user_id)
    logger.warning("crisis_flag_set user_id=%s trace_id=%s", user_id, get_trace_id())
    return True


def crisis_was_detected_in_turn(user_id: int) -> bool:
    detected_user_id = _crisis_turn_user_id.get()
    if detected_user_id != user_id:
        return False
    _crisis_turn_user_id.set(None)
    return True


async def is_crisis_active(session: "AsyncSession", user_id: int) -> bool:
    from database import User

    return bool(await session.scalar(select(User.crisis_detected_at).where(User.id == user_id)))


async def automatic_send_allowed(session: "AsyncSession", user_id: int, source: str) -> bool:
    if await is_crisis_active(session, user_id):
        logger.info(
            "automatic_message_skipped user_id=%s source=%s reason=crisis_flag trace_id=%s",
            user_id,
            source,
            get_trace_id(),
        )
        return False
    return True


async def get_crisis_contacts_text(session: "AsyncSession | None" = None) -> str:
    from database import Content, async_session_maker

    if session is not None:
        content = await session.get(Content, "crisis_contacts")
        return content.text_content if content and content.text_content else DEFAULT_CRISIS_CONTACTS

    async with async_session_maker() as owned_session:
        return await get_crisis_contacts_text(owned_session)


async def send_crisis_contacts_if_active(
    bot,
    user_id: int,
    chat_id: int | None = None,
    *,
    force_if_unregistered: bool = False,
    allow_repeat_response: bool = False,
) -> bool:
    """Deliver crisis contacts with bounded safe retries. Never promises delivery if Telegram is down;
    logs failures and preserves retryability when delivery does not succeed.

    When allow_repeat_response=False (default, used when attaching contacts after an LLM reply),
    contacts are sent once per crisis episode. When allow_repeat_response=True (used when a new
    explicit crisis message is intercepted before the LLM), contacts are ALWAYS delivered so the
    bot never goes silent on repeated crisis pleas.
    """
    from database import User, async_session_maker
    from menu_service import configured_internal_menu_markup

    episode_ts: datetime | None = None
    async with async_session_maker() as session:
        user = await session.get(User, user_id)
        if user and user.crisis_detected_at:
            episode_ts = user.crisis_detected_at
            if not allow_repeat_response and _delivered_contact_episodes.get(user_id) == episode_ts:
                return False
        elif not force_if_unregistered:
            return False
        contacts_text = await get_crisis_contacts_text(session)

    target_chat_id = chat_id if chat_id is not None else user_id
    markup = await configured_internal_menu_markup("funnel_crisis", crisis_contacts_keyboard())

    for attempt in range(1, CRISIS_CONTACTS_MAX_ATTEMPTS + 1):
        try:
            await bot.send_message(
                target_chat_id,
                contacts_text,
                reply_markup=markup,
            )
            if episode_ts is not None:
                _delivered_contact_episodes[user_id] = episode_ts
            logger.info(
                "crisis_contacts_delivered user_id=%s chat_id=%s attempt=%s repeat=%s trace_id=%s",
                user_id,
                target_chat_id,
                attempt,
                allow_repeat_response,
                get_trace_id(),
            )
            return True
        except TelegramForbiddenError as exc:
            logger.info(
                "crisis_contacts_blocked_by_user user_id=%s chat_id=%s error=%s trace_id=%s",
                user_id,
                target_chat_id,
                sanitize_secret_values(exc),
                get_trace_id(),
            )
            return False
        except TelegramRetryAfter as exc:
            wait_sec = min(max(float(getattr(exc, "retry_after", 1) or 1), 0.1), 3.0)
            logger.warning(
                "crisis_contacts_rate_limited user_id=%s chat_id=%s attempt=%s retry_after=%s trace_id=%s",
                user_id,
                target_chat_id,
                attempt,
                wait_sec,
                get_trace_id(),
            )
            if attempt < CRISIS_CONTACTS_MAX_ATTEMPTS:
                await asyncio.sleep(wait_sec)
        except Exception as exc:
            logger.error(
                "crisis_contacts_delivery_failed user_id=%s chat_id=%s attempt=%s error_type=%s error=%s trace_id=%s",
                user_id,
                target_chat_id,
                attempt,
                type(exc).__name__,
                sanitize_secret_values(exc),
                get_trace_id(),
            )
            if attempt < CRISIS_CONTACTS_MAX_ATTEMPTS:
                await asyncio.sleep(0.25 * attempt)
    logger.critical(
        "crisis_contacts_delivery_exhausted user_id=%s chat_id=%s attempts=%s trace_id=%s",
        user_id,
        target_chat_id,
        CRISIS_CONTACTS_MAX_ATTEMPTS,
        get_trace_id(),
    )
    return False


async def handle_incoming_crisis_message(
    bot: Any,
    user_id: int,
    chat_id: int,
    user_text: str | None,
    *,
    state: Any = None,
    scope: str = "main",
    topic_slug: str | None = None,
    dialogue_id: int = 1,
    alert_metadata: dict[str, Any] | None = None,
    from_user: Any = None,
    message_id: int | None = None,
) -> bool:
    """Free, pre-paywall, pre-disclaimer, pre-LLM crisis safety gate.

    Returns True when a crisis marker matched and crisis response/contacts were handled
    (caller MUST stop processing — no disclaimer, no paywall, no token debit, no commercial LLM).

    Deduplication semantics:
    - Admin crisis alerts are deduplicated per crisis episode in automation_events.py.
    - Client crisis responses are sent for EVERY new explicit crisis message (never silent on
      repeat crisis messages within the same episode), while duplicate deliveries of the exact
      same Telegram update (chat_id, message_id) are suppressed.
    """
    if not user_text or not str(user_text).strip():
        return False

    from automation_events import schedule_automation_events
    from database import User, async_session_maker
    from error_reporting import get_active_bot

    trace_id = ensure_trace_id("crisis")
    norm_message_id = _normalize_message_id(message_id)
    if _is_crisis_update_duplicate(chat_id, norm_message_id):
        logger.info(
            "crisis_duplicate_update_skipped user_id=%s chat_id=%s message_id=%s trace_id=%s",
            user_id,
            chat_id,
            norm_message_id,
            trace_id,
        )
        return True

    matched_marker: str | None = None
    newly_flagged = False
    has_user_row = False
    update_key: tuple[int, int] | None = None

    async with async_session_maker() as session:
        _, enabled, markers = await get_crisis_marker_settings(session)
        if not enabled:
            return False
        matched_marker = find_crisis_marker(user_text, markers)
        if not matched_marker:
            return False

        if norm_message_id is not None:
            if _is_crisis_update_duplicate(chat_id, norm_message_id):
                logger.info(
                    "crisis_duplicate_update_skipped user_id=%s chat_id=%s message_id=%s trace_id=%s",
                    user_id,
                    chat_id,
                    norm_message_id,
                    trace_id,
                )
                return True
            update_key = (int(chat_id), norm_message_id)
            _inflight_crisis_updates.add(update_key)

        try:
            user = await session.get(User, user_id)
            if user is None:
                user = User(
                    id=user_id,
                    username=getattr(from_user, "username", None),
                    first_name=getattr(from_user, "first_name", None) or "Пользователь",
                    name=getattr(from_user, "first_name", None) or "Пользователь",
                )
                session.add(user)
                await session.flush()
            has_user_row = True

            if not user.crisis_detected_at:
                newly_flagged = await mark_crisis_detected(session, user_id, signal_existing=False)
            else:
                _crisis_turn_user_id.set(user_id)
            await session.commit()
        except Exception:
            if update_key is not None:
                _inflight_crisis_updates.discard(update_key)
            raise

    try:
        logger.warning(
            "crisis_pre_gate_triggered user_id=%s chat_id=%s message_id=%s scope=%s topic=%s marker=%s newly_flagged=%s trace_id=%s",
            user_id,
            chat_id,
            norm_message_id,
            scope,
            topic_slug or "none",
            matched_marker,
            newly_flagged,
            trace_id,
        )

        effective_bot = bot or get_active_bot()
        if effective_bot:
            metadata = dict(alert_metadata or {})
            metadata["user_text"] = str(user_text)
            metadata["crisis_marker"] = matched_marker
            metadata["trace_id"] = trace_id
            schedule_automation_events(
                effective_bot,
                user_id=user_id,
                dialogue_id=dialogue_id,
                scope=scope,
                topic_slug=topic_slug,
                events=("crisis_detected",),
                metadata=metadata,
            )
        else:
            logger.critical(
                "crisis_pre_gate_bot_unavailable user_id=%s chat_id=%s message_id=%s trace_id=%s",
                user_id,
                chat_id,
                norm_message_id,
                trace_id,
            )

        if state is not None and hasattr(state, "clear"):
            try:
                await state.clear()
            except Exception as exc:
                logger.warning("crisis_state_clear_failed user_id=%s error=%s trace_id=%s", user_id, exc, trace_id)

        # Consume turn signal and ALWAYS deliver safe crisis response for every new explicit crisis message.
        crisis_was_detected_in_turn(user_id)
        delivered = False
        if effective_bot:
            delivered = await send_crisis_contacts_if_active(
                effective_bot,
                user_id,
                chat_id,
                force_if_unregistered=not has_user_row,
                allow_repeat_response=True,
            )
        if delivered:
            _mark_crisis_update_handled(chat_id, norm_message_id)
        return True
    finally:
        if update_key is not None:
            _inflight_crisis_updates.discard(update_key)


class CrisisSafetyMiddleware(BaseMiddleware):
    """Global outer middleware intercepting crisis signals in any user text/caption message
    (including state=None, post_analysis, tests, journal, photo captions, onboarding)
    before disclaimer, paywall, token debit, or LLM calls.
    """

    async def __call__(self, handler, event, data):
        if not isinstance(event, Message):
            return await handler(event, data)

        from_user = getattr(event, "from_user", None)
        user_id = getattr(from_user, "id", None)
        if not isinstance(user_id, int) or bool(getattr(from_user, "is_bot", False)):
            return await handler(event, data)

        raw_text = (event.text or event.caption or "").strip()
        if not raw_text:
            return await handler(event, data)

        # Skip slash commands (except /edit or /image captions/prompts which might contain user prose)
        if raw_text.startswith("/") and not raw_text.startswith(("/image ", "/edit ")):
            return await handler(event, data)

        # Skip admin FSM input states (e.g., admin configuring crisis markers or editing prompts)
        state = data.get("state")
        current_state = ""
        if state is not None and hasattr(state, "get_state"):
            try:
                current_state = (await state.get_state()) or ""
            except Exception:
                current_state = ""
        if current_state:
            from admin_roles import permission_for_state

            if "Admin" in current_state or permission_for_state(current_state) is not None:
                return await handler(event, data)
            # QuickNote input handler persists the note AND enforces crisis detection before/after paywall
            if current_state == "JournalStates:quick_note_input":
                return await handler(event, data)

        chat_id = getattr(getattr(event, "chat", None), "id", user_id)
        bot = data.get("bot") or getattr(event, "bot", None)
        scope = "funnel" if current_state.startswith("FunnelStates:") else "main"
        topic_slug = None
        if state is not None and hasattr(state, "get_data"):
            try:
                fsm_data = await state.get_data()
                topic_slug = fsm_data.get("current_topic_slug")
            except Exception:
                topic_slug = None

        handled = await handle_incoming_crisis_message(
            bot,
            user_id=user_id,
            chat_id=chat_id,
            user_text=raw_text,
            state=state,
            scope="topic" if topic_slug else scope,
            topic_slug=topic_slug,
            dialogue_id=1,
            alert_metadata={"entry_state": current_state or "none"},
            from_user=from_user,
            message_id=getattr(event, "message_id", None),
        )
        if handled:
            return None
        return await handler(event, data)
