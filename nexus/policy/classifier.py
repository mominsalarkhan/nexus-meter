"""Data classification (lightweight, Sprint 1 version).

Regex/heuristic pass over outbound prompt text to tag each call with a
sensitivity level: pii > confidential > code > public. The classification
is attached to the usage event and fed to the policy engine — this is what
makes rules like "no PII to external models" enforceable at the proxy.

Post-MVP: replace/augment with the NLP classifier (CAP 5640 work) for
context-aware detection. Keep this regex layer as the fast pre-filter.
"""
import re

# Order matters: first match wins, listed most-sensitive first.
_PATTERNS: list[tuple[str, re.Pattern]] = [
    ("pii", re.compile(
        r"\b\d{3}-\d{2}-\d{4}\b"                       # SSN
        r"|\b(?:\d[ -]?){13,16}\b"                     # card-like number runs
        r"|\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b"  # email
        r"|\b\(?\d{3}\)?[ .-]?\d{3}[ .-]?\d{4}\b"      # US phone
    )),
    ("confidential", re.compile(
        r"\b(confidential|proprietary|internal only|do not distribute"
        r"|attorney.client|privileged|m&a|term sheet|nda)\b",
        re.IGNORECASE,
    )),
    ("code", re.compile(
        r"\b(def |class |import |function\s*\(|=>|#include|SELECT\s+.+\s+FROM)\b"
    )),
]


def classify_text(text: str) -> str:
    if not text:
        return "unclassified"
    for label, pattern in _PATTERNS:
        if pattern.search(text):
            return label
    return "public"


def classify_request(provider: str, body: dict) -> str:
    """Extract prompt text from an OpenAI/Anthropic request body and classify.
    Only the outbound prompt is inspected, in memory, and never persisted."""
    chunks: list[str] = []
    for message in body.get("messages", []):
        content = message.get("content")
        if isinstance(content, str):
            chunks.append(content)
        elif isinstance(content, list):  # multimodal blocks
            chunks.extend(
                block.get("text", "") for block in content if isinstance(block, dict)
            )
    if isinstance(body.get("system"), str):  # anthropic system prompt
        chunks.append(body["system"])
    if isinstance(body.get("prompt"), str):  # legacy completions
        chunks.append(body["prompt"])
    return classify_text("\n".join(chunks))
