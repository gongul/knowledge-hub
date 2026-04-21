"""민감한 정보가 로그에 노출되는 것을 방지하는 유틸리티."""
from __future__ import annotations

import re

_SENSITIVE_PATTERNS = [
    re.compile(r"(api_key\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(token\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(secret\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(password\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(Authorization\s*[=:]\s*)\S+", re.IGNORECASE),
    re.compile(r"(Bearer\s+)\S+", re.IGNORECASE),
]


def sanitize_error_message(error: Exception | str) -> str:
    """에러 메시지에서 민감한 값을 REDACTED로 치환.

    Args:
        error: Exception 객체 또는 문자열 메시지.

    Returns:
        민감한 정보가 제거된 문자열.
    """
    message = str(error)
    for pattern in _SENSITIVE_PATTERNS:
        message = pattern.sub(r"\g<1>***REDACTED***", message)
    return message
