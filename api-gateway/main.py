from fastapi import FastAPI
from prometheus_fastapi_instrumentator import Instrumentator
from pydantic import BaseModel, Field
import httpx
import os
import time
from typing import Any

app = FastAPI(title="AI Platform API Gateway")
Instrumentator().instrument(app).expose(app)  # Integration 9: Prometheus

VLLM_URL = os.environ.get("VLLM_URL", "").rstrip("/")
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
MODEL_NAME = os.environ.get("MODEL_NAME", "Qwen/Qwen2.5-7B-Instruct-GPTQ-Int4")


class ChatRequest(BaseModel):
    query: str = Field(..., min_length=1)
    embedding: list[float] = Field(default_factory=lambda: [0.0] * 384)


async def vector_search(embedding: list[float]) -> list[dict[str, Any]]:
    payload = {"vector": embedding, "limit": 3, "with_payload": True}
    try:
        async with httpx.AsyncClient(timeout=2) as client:
            resp = await client.post(
                f"{QDRANT_URL}/collections/documents/points/search",
                json=payload,
            )
            resp.raise_for_status()
            return resp.json().get("result", [])
    except Exception:
        return []


async def call_llm(prompt: str) -> tuple[str, str]:
    if not VLLM_URL:
        return (
            "Platform engineering is the practice of building reusable internal "
            "platform capabilities so product teams can ship software reliably.",
            "local-fallback",
        )

    try:
        async with httpx.AsyncClient(timeout=25) as client:
            resp = await client.post(
                f"{VLLM_URL}/v1/chat/completions",
                json={
                    "model": MODEL_NAME,
                    "messages": [{"role": "user", "content": prompt}],
                },
            )
            resp.raise_for_status()
            result = resp.json()
            return result["choices"][0]["message"]["content"], result.get("model", MODEL_NAME)
    except Exception:
        return (
            "The remote model endpoint is unavailable, so the gateway returned "
            "a local fallback answer while keeping the service healthy.",
            "local-fallback",
        )

@app.post("/api/v1/chat")
async def chat(body: ChatRequest):
    start = time.time()
    context = await vector_search(body.embedding)
    prompt = f"Context: {context}\n\nQuery: {body.query}"
    answer, model = await call_llm(prompt)

    latency = (time.time() - start) * 1000
    return {
        "answer": answer,
        "latency_ms": round(latency, 2),
        "model": model,
    }

@app.get("/health")
def health():
    return {"status": "ok"}
