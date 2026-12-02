import sqlite3
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Annotated

from fastapi import BackgroundTasks, FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse
from pydantic import BaseModel, StringConstraints

ROOT = Path(__file__).resolve().parent
DB_FILE = ROOT / "pulseboard.db"
Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=255)]


@contextmanager
def database(write=False):
    db = sqlite3.connect(DB_FILE)
    db.row_factory = sqlite3.Row
    try:
        with db:
            db.execute("PRAGMA foreign_keys = ON")
            db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            yield db
    finally:
        db.close()


@asynccontextmanager
async def lifespan(app):
    with database(write=True) as db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS boards (
                id INTEGER PRIMARY KEY, name TEXT NOT NULL UNIQUE, description TEXT
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS columns (
                id INTEGER PRIMARY KEY, name TEXT NOT NULL,
                board_id INTEGER NOT NULL REFERENCES boards(id)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                id INTEGER PRIMARY KEY, title TEXT NOT NULL, description TEXT,
                priority TEXT, assignee TEXT,
                column_id INTEGER NOT NULL REFERENCES columns(id)
            )
        """)

        for table in ("boards", "tasks"):
            fields = {row["name"] for row in db.execute(f"PRAGMA table_info({table})")}
            if "description" not in fields:
                db.execute(f"ALTER TABLE {table} ADD COLUMN description TEXT")
    yield


app = FastAPI(lifespan=lifespan)
clients: set[WebSocket] = set()


class NamedItem(BaseModel):
    name: Name


class NewBoard(NamedItem):
    description: str = ""


class TaskMove(BaseModel):
    column_id: int


class TaskInput(TaskMove):
    title: Name
    description: str = ""
    priority: Name = "Medium"
    assignee: Name = "Unassigned"


def require(db, sql, values, label):
    row = db.execute(sql, values).fetchone()
    if row is None:
        raise HTTPException(404, f"{label} not found.")
    return row


async def refresh_clients():
    for client in tuple(clients):
        try:
            await client.send_text("refresh")
        except (OSError, RuntimeError, WebSocketDisconnect):
            clients.discard(client)


@app.get("/", include_in_schema=False)
def home():
    return FileResponse(ROOT / "index.html")


@app.get("/api/workspace")
def workspace(board_id: int | None = None):
    with database() as db:
        boards = [dict(row) for row in db.execute("SELECT * FROM boards ORDER BY id")]
        board = next(
            (item for item in boards if item["id"] == board_id),
            boards[0] if boards else None,
        )
        columns = []
        if board is not None:
            columns = [
                dict(row)
                for row in db.execute(
                    "SELECT * FROM columns WHERE board_id = ? ORDER BY id", (board["id"],)
                )
            ]
            by_id = {column["id"]: column for column in columns}
            for column in columns:
                column["tasks"] = []
            for task in db.execute("""
                SELECT tasks.* FROM tasks JOIN columns ON columns.id = tasks.column_id
                WHERE columns.board_id = ? ORDER BY tasks.id
            """, (board["id"],)):
                by_id[task["column_id"]]["tasks"].append(dict(task))
        return {"boards": boards, "board": board, "columns": columns}


@app.post("/api/boards", status_code=201)
def add_board(data: NewBoard, background: BackgroundTasks):
    with database(write=True) as db:
        if db.execute("SELECT id FROM boards WHERE name = ?", (data.name,)).fetchone():
            raise HTTPException(409, "A board with this name already exists.")
        cursor = db.execute(
            "INSERT INTO boards (name, description) VALUES (?, ?)",
            (data.name, data.description),
        )
        board_id = cursor.lastrowid
        db.executemany(
            "INSERT INTO columns (name, board_id) VALUES (?, ?)",
            [(name, board_id) for name in ("To Do", "In Progress", "Done")],
        )
    background.add_task(refresh_clients)
    return {"id": board_id}


@app.delete("/api/boards/{board_id}", status_code=204)
def delete_board(board_id: int, background: BackgroundTasks):
    with database(write=True) as db:
        require(db, "SELECT id FROM boards WHERE id = ?", (board_id,), "Board")
        db.execute(
            "DELETE FROM tasks WHERE column_id IN (SELECT id FROM columns WHERE board_id = ?)",
            (board_id,),
        )
        db.execute("DELETE FROM columns WHERE board_id = ?", (board_id,))
        db.execute("DELETE FROM boards WHERE id = ?", (board_id,))
    background.add_task(refresh_clients)


@app.post("/api/boards/{board_id}/columns", status_code=201)
def add_column(board_id: int, data: NamedItem, background: BackgroundTasks):
    with database(write=True) as db:
        require(db, "SELECT id FROM boards WHERE id = ?", (board_id,), "Board")
        db.execute("INSERT INTO columns (name, board_id) VALUES (?, ?)", (data.name, board_id))
    background.add_task(refresh_clients)
    return {"ok": True}


@app.delete("/api/columns/{column_id}", status_code=204)
def delete_column(column_id: int, background: BackgroundTasks):
    with database(write=True) as db:
        require(db, "SELECT id FROM columns WHERE id = ?", (column_id,), "Column")
        db.execute("DELETE FROM tasks WHERE column_id = ?", (column_id,))
        db.execute("DELETE FROM columns WHERE id = ?", (column_id,))
    background.add_task(refresh_clients)


@app.post("/api/tasks", status_code=201)
def add_task(data: TaskInput, background: BackgroundTasks):
    with database(write=True) as db:
        require(db, "SELECT id FROM columns WHERE id = ?", (data.column_id,), "Column")
        cursor = db.execute("""
            INSERT INTO tasks (title, description, priority, assignee, column_id)
            VALUES (:title, :description, :priority, :assignee, :column_id)
        """, data.model_dump())
        task_id = cursor.lastrowid
    background.add_task(refresh_clients)
    return {"id": task_id}


def validate_move(db, task_id, column_id):
    task = require(db, """
        SELECT columns.board_id FROM tasks JOIN columns ON columns.id = tasks.column_id
        WHERE tasks.id = ?
    """, (task_id,), "Task")
    column = require(db, "SELECT board_id FROM columns WHERE id = ?", (column_id,), "Column")
    if task["board_id"] != column["board_id"]:
        raise HTTPException(422, "Choose a column on the same board.")


@app.put("/api/tasks/{task_id}", status_code=204)
def edit_task(task_id: int, data: TaskInput, background: BackgroundTasks):
    with database(write=True) as db:
        validate_move(db, task_id, data.column_id)
        db.execute("""
            UPDATE tasks SET title = :title, description = :description, priority = :priority,
                assignee = :assignee, column_id = :column_id WHERE id = :id
        """, {**data.model_dump(), "id": task_id})
    background.add_task(refresh_clients)


@app.patch("/api/tasks/{task_id}", status_code=204)
def move_task(task_id: int, data: TaskMove, background: BackgroundTasks):
    with database(write=True) as db:
        validate_move(db, task_id, data.column_id)
        db.execute("UPDATE tasks SET column_id = ? WHERE id = ?", (data.column_id, task_id))
    background.add_task(refresh_clients)


@app.delete("/api/tasks/{task_id}", status_code=204)
def delete_task(task_id: int, background: BackgroundTasks):
    with database(write=True) as db:
        if not db.execute("DELETE FROM tasks WHERE id = ?", (task_id,)).rowcount:
            raise HTTPException(404, "Task not found.")
    background.add_task(refresh_clients)


@app.websocket("/ws")
async def live_updates(socket: WebSocket):
    await socket.accept()
    clients.add(socket)
    try:
        while True:
            await socket.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        clients.discard(socket)
        