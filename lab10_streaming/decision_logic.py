from __future__ import annotations

import re


GRADE_PATTERNS = (
    (
        "lead",
        re.compile(
            r"\b(?:team[\s-]*lead|tech[\s-]*lead|lead|тимлид\w*|"
            r"руководител\w*|лид\w*|начальник\w*)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "senior",
        re.compile(
            r"\b(?:senior|sen\w*|сеньор\w*|старш\w*|ведущ\w*|эксперт\w*)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "middle",
        re.compile(
            r"\b(?:middle|mid|мидл\w*|миддл\w*|средн\w*|уверенн\w*)\b",
            re.IGNORECASE,
        ),
    ),
    (
        "junior",
        re.compile(
            r"\b(?:junior|jun\w*|джун\w*|младш\w*|начинающ\w*|стажер\w*|"
            r"без\s+опыта)\b",
            re.IGNORECASE,
        ),
    ),
)

HYBRID_PATTERN = re.compile(
    r"\b(?:hybrid|гибрид\w*|смешанн\w+\s+формат)\b", re.IGNORECASE
)
REMOTE_PATTERN = re.compile(
    r"\b(?:remote|удален\w*|дистанционн\w*|из\s+дома|work\s+from\s+home|wfh)\b",
    re.IGNORECASE,
)
OFFICE_PATTERN = re.compile(
    r"\b(?:office|офис\w*|на\s+территории\s+компании)\b", re.IGNORECASE
)


def _normalize(text: str) -> str:
    return text.casefold().replace("ё", "е")


def classify_grade(text: str) -> str:
    normalized = _normalize(text)
    for grade, pattern in GRADE_PATTERNS:
        if pattern.search(normalized):
            return grade
    return "unknown"


def classify_work_format(text: str) -> str:
    normalized = _normalize(text)
    has_hybrid = HYBRID_PATTERN.search(normalized) is not None
    has_remote = REMOTE_PATTERN.search(normalized) is not None
    has_office = OFFICE_PATTERN.search(normalized) is not None

    if has_hybrid or (has_remote and has_office):
        return "гибрид"
    if has_remote:
        return "удалённо"
    if has_office:
        return "офис"
    return "не указано"
