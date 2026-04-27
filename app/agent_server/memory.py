"""Memory utilities for the HR agent — short-term and long-term memory backed by Lakebase."""

import json
import logging
import os
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Optional

from databricks_langchain import AsyncCheckpointSaver, AsyncDatabricksStore
from langchain_core.runnables import RunnableConfig
from langchain_core.tools import tool
from langgraph.store.base import BaseStore

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class LakebaseConfig:
    autoscaling_endpoint: Optional[str]
    embedding_endpoint: str = "databricks-gte-large-en"
    embedding_dims: int = 1024


def init_lakebase_config() -> LakebaseConfig:
    endpoint = os.getenv("LAKEBASE_AUTOSCALING_ENDPOINT")
    if not endpoint:
        raise ValueError(
            "LAKEBASE_AUTOSCALING_ENDPOINT is required. "
            "Set it in app.yaml as a valueFrom: postgres resource."
        )
    embedding_endpoint = os.getenv("DATABRICKS_EMBEDDING_ENDPOINT", "databricks-gte-large-en")
    return LakebaseConfig(
        autoscaling_endpoint=endpoint,
        embedding_endpoint=embedding_endpoint,
    )


@asynccontextmanager
async def lakebase_context(config: LakebaseConfig):
    """Yield (checkpointer, store) for short-term and long-term memory."""
    async with AsyncCheckpointSaver(
        autoscaling_endpoint=config.autoscaling_endpoint,
    ) as checkpointer, AsyncDatabricksStore(
        autoscaling_endpoint=config.autoscaling_endpoint,
        embedding_endpoint=config.embedding_endpoint,
        embedding_dims=config.embedding_dims,
    ) as store:
        yield checkpointer, store


async def run_lakebase_setup(config: LakebaseConfig) -> None:
    """Create memory tables in Lakebase if they don't exist."""
    async with lakebase_context(config) as (checkpointer, store):
        await checkpointer.setup()
        await store.setup()
    logger.info("Lakebase memory tables initialized")


def memory_tools():
    """Return the long-term memory tools for the agent."""

    @tool
    async def get_user_memory(query: str, config: RunnableConfig) -> str:
        """Search for relevant information about the user from long-term memory.
        Use this to recall preferences, role, department, and past insights."""
        user_id = config.get("configurable", {}).get("user_id", "unknown")
        store: Optional[BaseStore] = config.get("configurable", {}).get("store")
        if not store:
            return "Memory not available — store not configured."

        namespace = ("user_memories", user_id.replace(".", "-"))
        results = await store.asearch(namespace, query=query, limit=5)

        if not results:
            return "No memories found for this user."

        items = [f"- [{item.key}]: {json.dumps(item.value)}" for item in results]
        return f"Found {len(results)} relevant memories:\n" + "\n".join(items)

    @tool
    async def save_user_memory(memory_key: str, memory_data_json: str, config: RunnableConfig) -> str:
        """Save information about the user to long-term memory.
        memory_key: short descriptive key (e.g., 'role', 'department', 'preference')
        memory_data_json: JSON object with the data"""
        user_id = config.get("configurable", {}).get("user_id", "unknown")
        store: Optional[BaseStore] = config.get("configurable", {}).get("store")
        if not store:
            return "Cannot save — store not configured."

        namespace = ("user_memories", user_id.replace(".", "-"))
        try:
            data = json.loads(memory_data_json)
            if not isinstance(data, dict):
                return f"Failed: memory_data must be a JSON object, not {type(data).__name__}"
            await store.aput(namespace, memory_key, data)
            return f"Saved memory '{memory_key}' for user."
        except json.JSONDecodeError as e:
            return f"Failed: Invalid JSON — {e}"

    @tool
    async def delete_user_memory(memory_key: str, config: RunnableConfig) -> str:
        """Delete a specific memory from the user's long-term memory."""
        user_id = config.get("configurable", {}).get("user_id", "unknown")
        store: Optional[BaseStore] = config.get("configurable", {}).get("store")
        if not store:
            return "Cannot delete — store not configured."

        namespace = ("user_memories", user_id.replace(".", "-"))
        await store.adelete(namespace, memory_key)
        return f"Deleted memory '{memory_key}'."

    return [get_user_memory, save_user_memory, delete_user_memory]
