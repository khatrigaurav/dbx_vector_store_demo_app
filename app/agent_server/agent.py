"""HR Intelligence Agent — LangGraph agent with Lakebase-backed memory."""

import logging
import os
from datetime import datetime
from typing import Any, Sequence, TypedDict

from databricks_langchain import ChatDatabricks
from langchain.agents import create_agent
from langchain_core.messages import AnyMessage
from langchain_core.tools import tool
from langgraph.graph.message import add_messages
from langgraph.store.base import BaseStore
from typing_extensions import Annotated

from agent_server.hr_tools import get_all_tools
from agent_server.memory import memory_tools
from agent_server.prompts import SYSTEM_PROMPT

logger = logging.getLogger(__name__)

LLM_ENDPOINT = os.getenv("LLM_ENDPOINT", "databricks-claude-sonnet-4-5")


@tool
def get_current_time() -> str:
    """Get the current date and time."""
    return datetime.now().isoformat()


class HRAgentState(TypedDict, total=False):
    messages: Annotated[Sequence[AnyMessage], add_messages]
    custom_inputs: dict[str, Any]
    custom_outputs: dict[str, Any]


async def create_hr_agent(store: BaseStore, checkpointer=None):
    """Create the HR Intelligence Agent with all tools and memory."""
    tools = [get_current_time] + get_all_tools() + memory_tools()

    model = ChatDatabricks(endpoint=LLM_ENDPOINT)

    return create_agent(
        model=model,
        tools=tools,
        system_prompt=SYSTEM_PROMPT,
        checkpointer=checkpointer,
        store=store,
        state_schema=HRAgentState,
    )
