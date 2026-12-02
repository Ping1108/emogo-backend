"""MongoDB connection (PyMongo's native async client).

The database handle lives in `state` so tests can swap in a fake one.
"""

import os

from pymongo import AsyncMongoClient


class _State:
    client = None
    database = None


state = _State()


def connect() -> None:
    uri = os.environ.get("MONGODB_URI")
    if not uri:
        raise RuntimeError(
            "MONGODB_URI is not set. Put your MongoDB Atlas connection string in "
            "the environment (Render dashboard -> Environment, or a local .env)."
        )
    state.client = AsyncMongoClient(uri, tz_aware=True, serverSelectionTimeoutMS=10_000)
    state.database = state.client[os.environ.get("MONGODB_DB", "emogo")]


async def close() -> None:
    if state.client is not None:
        await state.client.close()
        state.client = None
        state.database = None


def database():
    return state.database
