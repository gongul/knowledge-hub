# ingestion/tests/unit/test_log_sanitizer.py
import pytest
from utils.log_sanitizer import sanitize_error_message


def test_sanitize_removes_api_key():
    """에러 메시지에서 api_key 값을 REDACTED로 교체."""
    msg = "Request failed: api_key=sk-abc123secretvalue timeout=30"
    result = sanitize_error_message(msg)
    assert "sk-abc123secretvalue" not in result
    assert "REDACTED" in result


def test_sanitize_removes_token():
    """에러 메시지에서 token 값을 REDACTED로 교체."""
    msg = "Auth error: token=ghp_mysecrettoken123 for repo org/repo"
    result = sanitize_error_message(msg)
    assert "ghp_mysecrettoken123" not in result
    assert "REDACTED" in result


def test_sanitize_removes_secret():
    """에러 메시지에서 secret 값을 REDACTED로 교체."""
    msg = "Webhook validation: secret=mysecretvalue123 mismatch"
    result = sanitize_error_message(msg)
    assert "mysecretvalue123" not in result
    assert "REDACTED" in result


def test_sanitize_keeps_non_sensitive_content():
    """민감하지 않은 내용은 유지."""
    msg = "Connection timeout: host=db.example.com port=5432 after 30s"
    result = sanitize_error_message(msg)
    assert "db.example.com" in result
    assert "timeout" in result


def test_sanitize_handles_empty_string():
    """빈 문자열 처리."""
    assert sanitize_error_message("") == ""


def test_sanitize_handles_exception_object():
    """Exception 객체도 처리."""
    exc = ValueError("api_key=sk-secretvalue123 is invalid")
    result = sanitize_error_message(exc)
    assert "sk-secretvalue123" not in result
    assert "REDACTED" in result
