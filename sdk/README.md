# nexus-sdk

Drop-in governed clients for OpenAI and Anthropic. Your code looks exactly
like the provider SDK you already use — but every call is identity-resolved,
classified, policy-checked, and metered by NEXUS.

## Install

```bash
pip install nexus-sdk[anthropic]   # or [openai], or [all]
```

## Use

```python
from nexus_sdk import NexusAnthropic

client = NexusAnthropic(
    nexus_key="nx-...",                      # your NEXUS virtual key
    base_url="https://nexus.yourco.com",     # your NEXUS deployment
    tags={"project": "support-bot"},         # optional cost-attribution tags
)

msg = client.messages.create(
    model="claude-sonnet-4-6",
    max_tokens=200,
    messages=[{"role": "user", "content": "Summarize this ticket..."}],
)
print(msg.content[0].text)
```

That's it. No base-URL juggling, no header wiring. The returned object is a
real `anthropic.Anthropic` client, so streaming, tool use, and every other
feature work unchanged.

OpenAI is symmetric:

```python
from nexus_sdk import NexusOpenAI

client = NexusOpenAI(nexus_key="nx-...", base_url="https://nexus.yourco.com")
resp = client.chat.completions.create(
    model="gpt-4o-mini",
    messages=[{"role": "user", "content": "hello"}],
)
```

## Per-call tags

Tags set on the client apply to every call. To tag a single call, pass
`extra_headers` (supported by both provider SDKs):

```python
client.messages.create(
    model="claude-sonnet-4-6",
    max_tokens=100,
    messages=[...],
    extra_headers={"x-nexus-tag-feature": "title-generation"},
)
```

These land in the usage event's `tags`, giving you per-workflow cost
attribution in the NEXUS dashboards.