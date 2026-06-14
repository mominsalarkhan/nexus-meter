from nexus_sdk import NexusAnthropic

client = NexusAnthropic(
    nexus_key="nx-5TkurKkbCwowNnHomqAPrTqytxZeD9BpyTL90A3yn0Q",
    base_url="http://localhost:8080",
    tags={"project": "sdk-demo", "feature": "smoke-test"},
)

msg = client.messages.create(
    model="claude-sonnet-4-6",
    max_tokens=30,
    messages=[{"role": "user", "content": "say hi in 3 words"}],
)
print("Claude says:", msg.content[0].text)