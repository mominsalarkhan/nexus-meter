"""Fake OpenAI server for load tests. Costs nothing and answers instantly,
so the numbers measure NEXUS and not a real model.

Send the header x-mock-delay-ms to simulate a slow model.
"""
import asyncio
import json

BODY = json.dumps({
    "id": "chatcmpl-mock",
    "object": "chat.completion",
    "model": "gpt-4o-mini",
    "choices": [{"index": 0, "finish_reason": "stop",
                 "message": {"role": "assistant", "content": "hello"}}],
    "usage": {"prompt_tokens": 20, "completion_tokens": 10, "total_tokens": 30},
}).encode()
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
    delay = dict(scope["headers"]).get(b"x-mock-delay-ms")
    if delay:
        await asyncio.sleep(int(delay) / 1000)
    await send({"type": "http.response.start", "status": 200, "headers": HEADERS})
    await send({"type": "http.response.body", "body": BODY})
