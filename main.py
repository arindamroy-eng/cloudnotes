import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import queue
import threading
import time
from typing import List, Optional, Set

from cassandra.cluster import Cluster, Session
from cassandra.concurrent import execute_concurrent_with_args
from fastapi import FastAPI, HTTPException, Query, status
from pydantic import BaseModel, Field
import redis.asyncio as aioredis  # Async Redis client
import uuid6


# ==========================================
# 1. CONFIGURATION & MODELS
# ==========================================

SCYLLA_NODES = ["localhost"]
REDIS_URL = "redis://localhost:6379/0"
KEYSPACE = "cloud_notes"

WORKER_THREAD_COUNT = 4
BATCH_SIZE = 100
BATCH_FLUSH_INTERVAL = 0.05
CACHE_TTL_SECONDS = 86400  # 24 Hours TTL


class CreateNoteRequest(BaseModel):
    user_id: str
    title: str = Field(..., max_length=200)
    content: str


@dataclass
class NoteRecord:
    user_id: str
    note_id: str
    user_id_str: str
    title: str
    content: str
    created_at: datetime


# System Resources
note_queue: queue.Queue[NoteRecord] = queue.Queue(maxsize=50_000)
db_session: Session = None
redis_client: aioredis.Redis = None


# ==========================================
# 2. SCYLLADB WORKER LOGIC
# ==========================================

def scylla_worker(worker_id: int, stop_event: threading.Event):
    prepared_stmt = db_session.prepare(
        f"""
        INSERT INTO {KEYSPACE}.user_notes (user_id, note_id, user_id_str, title, content, created_at, is_deleted)
        VALUES (?, ?, ?, ?, ?, ?, false)
        """
    )

    batch_buffer: List[NoteRecord] = []
    last_flush_time = time.time()

    while not (stop_event.is_set() and note_queue.empty()):
        try:
            note = note_queue.get(timeout=0.01)
            batch_buffer.append(note)
            note_queue.task_done()
        except queue.Empty:
            pass

        time_since_last_flush = time.time() - last_flush_time

        if len(batch_buffer) >= BATCH_SIZE or (batch_buffer and time_since_last_flush >= BATCH_FLUSH_INTERVAL):
            flush_batch_to_scylla(db_session, prepared_stmt, batch_buffer)
            batch_buffer.clear()
            last_flush_time = time.time()


def flush_batch_to_scylla(session: Session, prepared_stmt, notes: List[NoteRecord]):
    try:
        params_list = [(uuid6.UUID(n.user_id), uuid6.UUID(n.note_id), n.user_id_str, n.title, n.content, n.created_at) for n in notes]
        execute_concurrent_with_args(
            session,
            prepared_stmt,
            params_list,
            concurrency=50,
            raise_on_first_error=True
        )
    except Exception as e:
        print(f"[DB Error] Batch write failure: {e}")


# ==========================================
# 3. FASTAPI LIFECYCLE & APP SETUP
# ==========================================

stop_workers_event = threading.Event()
worker_threads: List[threading.Thread] = []


@asynccontextmanager
async def lifespan(app: FastAPI):
    global db_session, redis_client

    # A. Connect ScyllaDB
    cluster = Cluster(SCYLLA_NODES)
    db_session = cluster.connect()
    
    db_session.execute(f"""
        CREATE KEYSPACE IF NOT EXISTS {KEYSPACE}
        WITH replication = {{'class': 'NetworkTopologyStrategy', 'replication_factor': 1}};
    """)
    db_session.execute(f"""
        CREATE TABLE IF NOT EXISTS {KEYSPACE}.user_notes (
            user_id       uuid,
            note_id       uuid,
            user_id_str text STATIC,
            title         text,
            content       text,
            created_at    timestamp,
            is_deleted    boolean,
            PRIMARY KEY ((user_id), note_id)
        ) WITH CLUSTERING ORDER BY (note_id DESC);
    """)

    # B. Connect Redis
    redis_client = aioredis.from_url(REDIS_URL, decode_responses=True)

    # C. Start Background Workers
    for i in range(WORKER_THREAD_COUNT):
        t = threading.Thread(target=scylla_worker, args=(i, stop_workers_event), daemon=True)
        t.start()
        worker_threads.append(t)

    yield

    # D. Shutdown
    stop_workers_event.set()
    for t in worker_threads:
        t.join()
    await redis_client.close()
    cluster.shutdown()


app = FastAPI(title="Cloud Notes API (Scylla + Redis)", lifespan=lifespan)


# ==========================================
# 4. WRITE & READ PATH ENDPOINTS
# ==========================================
import uuid
APP_NAMESPACE = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")

def get_user_uuid(user_input: str) -> uuid.UUID:
    try:
        return uuid.UUID(user_input)
    except ValueError:
        return uuid.uuid5(APP_NAMESPACE, user_input)

@app.post("/v1/notes", status_code=status.HTTP_202_ACCEPTED)
async def create_note(request: CreateNoteRequest):
    """
    WRITE PATH:
    1. Generates time-sortable UUIDv7 ID.
    2. Enqueues note to worker memory queue.
    3. Invalidates cached user notes index in Redis.
    """

    user_uuid = get_user_uuid(request.user_id)
    user_uuid_str = str(user_uuid)
    note_id = str(uuid6.uuid7())
    now_utc = datetime.now(timezone.utc)

    record = NoteRecord(
        user_id=user_uuid_str,
        note_id=note_id,
        user_id_str=request.user_id,
        title=request.title,
        content=request.content,
        created_at=now_utc
    )

    try:
        note_queue.put_nowait(record)
    except queue.Full:
        raise HTTPException(status_code=503, detail="Server overloaded")

    # Invalidate user list cache so the next GET fetch reloads fresh data from DB
    cache_list_key = f"user:{user_uuid_str}:notes_list"
    await redis_client.delete(cache_list_key)

    return {
        "status": "accepted",
        "note_id": note_id,
        "user_uuid": user_uuid_str,
        "created_at": now_utc.isoformat()
    }


@app.get("/v1/notes")
async def list_notes(user_id: str, limit: int = Query(default=20, le=100)):
    """
    READ PATH 1 (Collection Lookup):
    Uses Cache-Aside strategy to get latest notes for a user_id.
    """
    # 1. Convert input handle ('Arindam1' or UUID) to deterministic UUID
    user_uuid = get_user_uuid(user_id)
    user_uuid_str = str(user_uuid)

    cache_list_key = f"user:{user_uuid_str}:notes_list"

    # 1. Check Redis Cache
    cached_data = await redis_client.get(cache_list_key)
    if cached_data:
        return {"source": "cache", "data": json.loads(cached_data)}

    # 2. Cache Miss: Query ScyllaDB
    query = f"""
        SELECT note_id, user_id_str, title, content, created_at
        FROM {KEYSPACE}.user_notes
        WHERE user_id = ? AND is_deleted = false
        LIMIT ?
        ALLOW FILTERING
    """
    prepared_stmt = db_session.prepare(query)
    rows = db_session.execute(prepared_stmt, (user_uuid, limit))

    notes = []
    for r in rows:
        notes.append({
            "note_id": str(r.note_id),
            "user_id_str": r.user_id_str if r.user_id_str else user_id,
            "title": r.title,
            "content": r.content,
            "created_at": r.created_at.isoformat()
        })

    # 3. Populate Redis Cache
    if notes:
        await redis_client.setex(
            cache_list_key,
            CACHE_TTL_SECONDS,
            json.dumps(notes)
        )

    return {"source": "database", "data": notes}


@app.get("/v1/notes/{user_id}/{note_id}")
async def get_note_by_id(user_id: str, note_id: str):
    """
    READ PATH 2 (Single Note Lookup):
    Uses Cache-Aside strategy to get single note body.
    """
    cache_item_key = f"note:{note_id}"

    # 1. Check Redis Cache
    cached_data = await redis_client.get(cache_item_key)
    if cached_data:
        return {"source": "cache", "data": json.loads(cached_data)}

    # 2. Cache Miss: Query ScyllaDB
    query = f"""
        SELECT note_id, title, content, created_at 
        FROM {KEYSPACE}.user_notes 
        WHERE user_id = ? AND note_id = ?
    """
    prepared_stmt = db_session.prepare(query)
    row = db_session.execute(
        prepared_stmt, 
        (uuid6.UUID(user_id), uuid6.UUID(note_id))
    ).one()

    if not row:
        raise HTTPException(status_code=404, detail="Note not found")

    note_data = {
        "note_id": str(row.note_id),
        "title": row.title,
        "content": row.content,
        "created_at": row.created_at.isoformat()
    }

    # 3. Populate Redis Cache
    await redis_client.setex(
        cache_item_key,
        CACHE_TTL_SECONDS,
        json.dumps(note_data)
    )

    return {"source": "database", "data": note_data}


# ==========================================
# LIST USERS ENDPOINT
# ==========================================

@app.get("/v1/users")
async def list_user_ids(limit: int = Query(default=50, le=100)):
    """
    Retrieves user UUID partition keys along with their original raw handle string.
    """
    query = f"SELECT DISTINCT user_id, user_id_str FROM {KEYSPACE}.user_notes LIMIT ?"
    
    try:
        prepared_stmt = db_session.prepare(query)
        rows = db_session.execute(prepared_stmt, (limit,))
        
        users = [
            {
                "user_uuid": str(r.user_id),
                "user_id_str": r.user_id_str if r.user_id_str else str(r.user_id)
            }
            for r in rows if r.user_id
        ]

        return {
            "count": len(users),
            "users": users
        }

    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Failed to retrieve users: {str(e)}"
        )