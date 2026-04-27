"""FastAPI server for the HR Intelligence Agent with a chat UI."""

import json
import logging
import os
import uuid
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import HTMLResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from langchain_core.messages import HumanMessage
from pydantic import BaseModel

from agent_server.agent import create_hr_agent
from agent_server.memory import init_lakebase_config, lakebase_context, run_lakebase_setup

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO)

LAKEBASE_CONFIG = init_lakebase_config()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize Lakebase memory tables on startup."""
    try:
        await run_lakebase_setup(LAKEBASE_CONFIG)
        logger.info("Lakebase memory initialized successfully")
    except Exception as e:
        logger.warning("Failed to initialize Lakebase memory: %s", e)
    yield


app = FastAPI(title="Workday HR Intelligence Agent", lifespan=lifespan)

# Serve static files (chat UI)
static_dir = os.path.join(os.path.dirname(__file__), "..", "static")
if os.path.isdir(static_dir):
    app.mount("/static", StaticFiles(directory=static_dir), name="static")


class ChatRequest(BaseModel):
    message: str
    thread_id: Optional[str] = None
    user_id: Optional[str] = "demo-user"


class ChatResponse(BaseModel):
    response: str
    thread_id: str
    user_id: str


@app.get("/", response_class=HTMLResponse)
async def root():
    """Serve the chat UI."""
    index_path = os.path.join(static_dir, "index.html")
    if os.path.exists(index_path):
        with open(index_path) as f:
            return HTMLResponse(content=f.read())
    return HTMLResponse(content="<h1>HR Intelligence Agent</h1><p>Static files not found.</p>")


@app.post("/chat", response_model=ChatResponse)
async def chat(request: ChatRequest):
    """Process a chat message and return the agent's response."""
    thread_id = request.thread_id or str(uuid.uuid4())
    user_id = request.user_id or "demo-user"

    config: dict[str, Any] = {
        "configurable": {
            "thread_id": thread_id,
            "user_id": user_id,
        }
    }

    try:
        async with lakebase_context(LAKEBASE_CONFIG) as (checkpointer, store):
            config["configurable"]["store"] = store
            agent = await create_hr_agent(store=store, checkpointer=checkpointer)

            result = await agent.ainvoke(
                {
                    "messages": [HumanMessage(content=request.message)],
                },
                config,
            )

            response_text = result["messages"][-1].content
            return ChatResponse(
                response=response_text,
                thread_id=thread_id,
                user_id=user_id,
            )
    except Exception as e:
        logger.error("Chat error: %s", e, exc_info=True)
        raise HTTPException(status_code=500, detail=str(e)) from e


@app.post("/chat/stream")
async def chat_stream(request: ChatRequest):
    """Stream the agent's response as Server-Sent Events."""
    thread_id = request.thread_id or str(uuid.uuid4())
    user_id = request.user_id or "demo-user"

    config: dict[str, Any] = {
        "configurable": {
            "thread_id": thread_id,
            "user_id": user_id,
        }
    }

    async def event_generator():
        try:
            async with lakebase_context(LAKEBASE_CONFIG) as (checkpointer, store):
                config["configurable"]["store"] = store
                agent = await create_hr_agent(store=store, checkpointer=checkpointer)

                async for event in agent.astream(
                    {"messages": [HumanMessage(content=request.message)]},
                    config,
                    stream_mode="messages",
                ):
                    if hasattr(event[0], "content") and event[0].content:
                        data = json.dumps({
                            "content": event[0].content,
                            "thread_id": thread_id,
                        })
                        yield f"data: {data}\n\n"

                yield f"data: {json.dumps({'done': True, 'thread_id': thread_id})}\n\n"
        except Exception as e:
            yield f"data: {json.dumps({'error': str(e)})}\n\n"

    return StreamingResponse(event_generator(), media_type="text/event-stream")


@app.get("/health")
async def health():
    return {"status": "healthy", "service": "hr-intelligence-agent"}
