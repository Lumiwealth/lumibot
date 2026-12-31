"""Linear-time fixed-point normalization for escaped PEM private/public keys.

Credential downloads from exchanges (such as Coinbase CDP EC private keys and
Kalshi RSA/Ed25519 keys) are frequently pasted from JSON or environment files
with single-escaped ``\\n``, double-escaped ``\\\\n``, ``\\r\\n``, surrounding
quotes, or nested JSON string encodings. This helper normalizes valid RFC 7468
PEM documents in strict O(n) time without backtracking regexes, while leaving
non-PEM secrets, oversized inputs, NUL-containing inputs, and malformed bodies
completely untouched.
"""

from __future__ import annotations

import base64
import re

_PEM_BEGIN_PREFIX = "-----BEGIN "
_PEM_END_PREFIX = "-----END "
_PEM_BOUNDARY_SUFFIX = "-----"
_BACKSLASH_RUN_RE = re.compile(r"\\+")
_MAX_PEM_SECRET_LENGTH = 32_768
_MAX_PEM_UNESCAPE_PASSES = 10


def _strip_matching_pem_quotes(text: str) -> str:
    """Peel one layer of matching outer quotes (plain or backslash-escaped) in O(n) time."""
    s = text.strip()
    if len(s) >= 2 and s[0] == s[-1] and s[0] in ('"', "'"):
        return s[1:-1]
    if len(s) >= 4 and s[0] == "\\" and s[-1] in ('"', "'"):
        quote = s[-1]
        bs_match = _BACKSLASH_RUN_RE.match(s)
        bs_count = bs_match.end() if bs_match is not None else 0
        if bs_count < len(s) and s[bs_count] == quote:
            prefix_len = bs_count + 1
            suffix = ("\\" * bs_count) + quote
            if len(s) >= 2 * prefix_len and s.endswith(suffix):
                return s[prefix_len : len(s) - len(suffix)]
    return text


def _unescape_pem_newlines_linear(text: str) -> str:
    """Unescape single/multi-escaped newline sequences and normalize line endings in O(n) time."""
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    if "\\" not in text:
        return text
    out: list[str] = []
    pos = 0
    n = len(text)
    for match in _BACKSLASH_RUN_RE.finditer(text):
        start, end = match.span()
        if start < pos:
            continue
        out.append(text[pos:start])
        if end < n:
            nxt = text[end]
            if nxt == "r":
                after_r = end + 1
                if after_r < n and text[after_r] == "\\":
                    next_bs = _BACKSLASH_RUN_RE.match(text, after_r)
                    if next_bs is not None and next_bs.end() < n and text[next_bs.end()] == "n":
                        out.append("\n")
                        pos = next_bs.end() + 1
                        continue
                if after_r < n and text[after_r] == "\n":
                    out.append("\n")
                    pos = after_r + 1
                    continue
                out.append("\n")
                pos = after_r
                continue
            if nxt == "n" or nxt == "\n":
                out.append("\n")
                pos = end + 1
                continue
        out.append(text[start:end])
        pos = end
    if pos < n:
        out.append(text[pos:])
    return "".join(out)


def _is_valid_pem_label(label: str) -> bool:
    """Strictly match uppercase ASCII words separated by single spaces (RFC 7468)."""
    if not label or label[0] == " " or label[-1] == " " or "  " in label:
        return False
    return all(("A" <= ch <= "Z") or ("0" <= ch <= "9") or ch == " " for ch in label)


def is_valid_pem_document(candidate: str) -> bool:
    """Return True only when ``candidate`` consists strictly of valid RFC 7468 PEM block(s)."""
    if not candidate or "\\" in candidate or "\x00" in candidate or "\r" in candidate:
        return False
    lines = candidate.split("\n")
    idx = 0
    total_lines = len(lines)
    blocks = 0
    while idx < total_lines:
        while idx < total_lines and lines[idx] == "":
            idx += 1
        if idx >= total_lines:
            break
        header = lines[idx]
        if not (header.startswith(_PEM_BEGIN_PREFIX) and header.endswith(_PEM_BOUNDARY_SUFFIX)):
            return False
        label = header[len(_PEM_BEGIN_PREFIX) : -len(_PEM_BOUNDARY_SUFFIX)]
        if not _is_valid_pem_label(label):
            return False
        expected_footer = f"{_PEM_END_PREFIX}{label}{_PEM_BOUNDARY_SUFFIX}"
        idx += 1
        body_lines: list[str] = []
        found_footer = False
        while idx < total_lines:
            line = lines[idx]
            if line == expected_footer:
                found_footer = True
                idx += 1
                break
            if not line or line.startswith("-----") or any(ch.isspace() for ch in line):
                return False
            body_lines.append(line)
            idx += 1
        if not found_footer or not body_lines:
            return False
        joined_body = "".join(body_lines)
        if len(joined_body) % 4 != 0:
            return False
        pad_idx = joined_body.find("=")
        if pad_idx != -1:
            pad_len = len(joined_body) - pad_idx
            if pad_len > 2 or pad_idx == 0 or joined_body[pad_idx:] != ("=" * pad_len):
                return False
        try:
            decoded = base64.b64decode(joined_body.encode("ascii"), validate=True)
        except (ValueError, UnicodeEncodeError):
            return False
        if not decoded:
            return False
        blocks += 1
    return blocks > 0


def normalize_pem_key(value):
    """Normalize an escaped PEM key string to canonical LF-delimited PEM, or return ``value`` untouched."""
    if not isinstance(value, str):
        return value
    if len(value) > _MAX_PEM_SECRET_LENGTH or "\x00" in value:
        return value
    if _PEM_BEGIN_PREFIX not in value or _PEM_END_PREFIX not in value:
        return value

    candidate = value
    for _ in range(_MAX_PEM_UNESCAPE_PASSES):
        previous = candidate
        stripped = candidate.strip()
        if len(stripped) >= 2 and stripped.startswith('"') and stripped.endswith('"'):
            import json

            try:
                decoded = json.loads(stripped)
            except ValueError:
                decoded = None
            if isinstance(decoded, str):
                if "\x00" in decoded or len(decoded) > _MAX_PEM_SECRET_LENGTH:
                    return value
                candidate = decoded
                if candidate != previous:
                    continue
        candidate = _strip_matching_pem_quotes(candidate)
        candidate = _unescape_pem_newlines_linear(candidate).strip()
        if "\x00" in candidate or len(candidate) > _MAX_PEM_SECRET_LENGTH:
            return value
        if candidate == previous:
            break

    if not is_valid_pem_document(candidate):
        return value
    return f"{candidate}\n"
