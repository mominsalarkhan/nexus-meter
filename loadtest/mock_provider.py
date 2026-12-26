"""Fake OpenAI server for load tests. Costs nothing and answers instantly,
so the numbers measure NEXUS and not a real model.

Send the header x-mock-delay-ms to simulate a slow model, or x-mock-tokens to
set how many output tokens the answer claims to have used.
"""
import asyncio
import json

REPLY = {
    "id": "chatcmpl-mock",
    "object": "chat.completion",
    "model": "gpt-4o-mini",
    "choices": [{"index": 0, "finish_reason": "stop",
                 "message": {"role": "assistant", "content": "hello"}}],
    "usage": {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30},
}
BODY = json.dumps(REPLY).encode()
HEADERS = [(b"content-type", b"application/json"),
           (b"content-length", str(len(BODY)).encode())]


async def app(scope, receive, send):
    if scope["type"] == "lifespan":
        while True:
            message = await receive()
            await send({"type": message["type"] + ".complete"})
            if message["type"] == "lifespan.shutdown":
                return
    while (await receive()).get("more_body"):
        pass
    asked = dict(scope["headers"])
    body, headers = BODY, HEADERS
    if b"x-mock-tokens" in asked:
        tokens = int(asked[b"x-mock-tokens"])
        usage = {"prompt_tokens": 20, "completion_tokens": tokens, "total_tokens": 20 + tokens}
        body = json.dumps({**REPLY, "usage": usage}).encode()
        headers = [HEADERS[0], (b"content-length", str(len(body)).encode())]
    delay = asked.get(b"x-mock-delay-ms")
    if delay:
        await asyncio.sleep(int(delay) / 1000)
    await send({"type": "http.response.start", "status": 200, "headers": headers})
    await send({"type": "http.response.body", "body": body})
