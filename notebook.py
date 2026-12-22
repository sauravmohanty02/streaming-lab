"""The payment service's notebook: planned payments, kept in a file on disk."""

import sqlite3   # a small database that lives in one file; comes with Python


def open_notebook(path="payments.db"):
    db = sqlite3.connect(path)
    db.execute("""
        CREATE TABLE IF NOT EXISTS notes (
            order_id TEXT PRIMARY KEY,
            due_ms   INTEGER,
            payment  TEXT,
            sent     INTEGER DEFAULT 0
        )
    """)
    db.commit()
    return db


def save_note(db, order_id, due_ms, payment):
    """Write one note. Returns False if this order already has one."""
    cursor = db.execute(
        "INSERT OR IGNORE INTO notes (order_id, due_ms, payment) VALUES (?, ?, ?)",
        (order_id, due_ms, payment),
    )
    db.commit()
    return cursor.rowcount == 1


def due_notes(db, now_ms):
    """Every unsent payment whose time has come, earliest first."""
    return db.execute(
        "SELECT order_id, payment FROM notes WHERE sent = 0 AND due_ms <= ? ORDER BY due_ms",
        (now_ms,),
    ).fetchall()


def mark_sent(db, order_id):
    db.execute("UPDATE notes SET sent = 1 WHERE order_id = ?", (order_id,))
    db.commit()


def count_waiting(db):
    return db.execute(
        "SELECT COUNT(*) FROM notes WHERE sent = 0 AND due_ms IS NOT NULL"
    ).fetchone()[0]
