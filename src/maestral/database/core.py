"""
This model defines our core SQLite database interface.
"""

from __future__ import annotations

import sqlite3
import weakref
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any


class Database:
    """Wrapper around sqlite3.Connection with atomic transactions."""

    _TX_SENTINEL_TABLE = "_maestral_tx_sentinel"

    def __init__(self, connection: sqlite3.Connection) -> None:
        connection.row_factory = sqlite3.Row
        self.connection = connection
        self._tx_depth = 0
        self._tx_started = False
        self._tx_seq = 0
        self._active_tx_id: int | None = None
        self._sentinel_ready = False
        self._rollback_callbacks: list[weakref.WeakMethod[Callable[[], None]]] = []

    def register_rollback_callback(self, callback: Callable[[], None]) -> None:
        """Registers a bound-method callback invoked whenever an outer transaction rolls back."""
        self._rollback_callbacks.append(weakref.WeakMethod(callback))

    def _invoke_rollback_callbacks(self) -> None:
        alive: list[weakref.WeakMethod[Callable[[], None]]] = []
        for cb_ref in self._rollback_callbacks:
            cb = cb_ref()
            if cb is not None:
                cb()
                alive.append(cb_ref)
        self._rollback_callbacks = alive

    def _ensure_tx_sentinel_table(self) -> None:
        if self._sentinel_ready:
            return
        try:
            self.connection.execute(
                f"CREATE TEMP TABLE IF NOT EXISTS {self._TX_SENTINEL_TABLE} "
                "(tx_id INTEGER PRIMARY KEY)"
            )
            self._sentinel_ready = True
        except sqlite3.OperationalError:
            self._sentinel_ready = False

    def _arm_tx_guard(self) -> None:
        if not self.connection.in_transaction:
            self._ensure_tx_sentinel_table()
            self.connection.execute("BEGIN")
        self._tx_started = True
        if self._sentinel_ready:
            self._tx_seq += 1
            tx_id = self._tx_seq
            try:
                self.connection.execute(
                    f"INSERT INTO temp.{self._TX_SENTINEL_TABLE} (tx_id) VALUES (?)",
                    (tx_id,),
                )
                self._active_tx_id = tx_id
            except sqlite3.OperationalError:
                self._active_tx_id = None

    def _clear_tx_sentinel(self) -> None:
        if self._sentinel_ready and self._active_tx_id is not None:
            try:
                self.connection.execute(
                    f"DELETE FROM temp.{self._TX_SENTINEL_TABLE} WHERE tx_id = ?",
                    (self._active_tx_id,),
                )
            except sqlite3.OperationalError:
                pass
            self._active_tx_id = None

    def check_transaction_state(self, *, reestablish: bool = False) -> None:
        """
        Non-destructively detects whether an active outer transaction was externally
        rolled back (even if direct ``connection.execute(...)`` opened a fresh
        implicit transaction afterwards), without creating or releasing savepoints
        or interfering with caller savepoints or active cursors.
        """
        if self._tx_depth <= 0 or not self._tx_started:
            return

        terminated = not self.connection.in_transaction
        if not terminated and self._sentinel_ready and self._active_tx_id is not None:
            try:
                row = self.connection.execute(
                    f"SELECT 1 FROM temp.{self._TX_SENTINEL_TABLE} WHERE tx_id = ?",
                    (self._active_tx_id,),
                ).fetchone()
                if row is None:
                    terminated = True
            except sqlite3.OperationalError:
                terminated = True

        if terminated:
            self._tx_started = False
            self._active_tx_id = None
            self._invoke_rollback_callbacks()
            if reestablish:
                self._arm_tx_guard()

    def close(self) -> None:
        """Closes the SQL connection."""
        self.connection.close()

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Groups multiple DDL/DML statements into a single atomic SQLite transaction."""
        if self._tx_depth > 0:
            self._tx_depth += 1
            try:
                yield
            finally:
                self._tx_depth -= 1
            return

        self._tx_depth = 1
        started_tx = False
        self._tx_started = False
        self._active_tx_id = None
        try:
            if not self.connection.in_transaction:
                self._arm_tx_guard()
                started_tx = True
            yield
            self.check_transaction_state(reestablish=False)
            if started_tx:
                if self.connection.in_transaction:
                    self._clear_tx_sentinel()
                    self.connection.execute("COMMIT")
                else:
                    # Transaction was manually terminated (e.g. direct ROLLBACK)
                    # inside the context block; invalidate ORM caches defensively.
                    self._invoke_rollback_callbacks()
        except BaseException:
            if started_tx and self.connection.in_transaction:
                try:
                    self.connection.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
            self._invoke_rollback_callbacks()
            raise
        finally:
            if started_tx and self.connection.in_transaction:
                try:
                    self.connection.execute("ROLLBACK")
                except sqlite3.Error:
                    pass
                self._invoke_rollback_callbacks()
            self._active_tx_id = None
            self._tx_started = False
            self._tx_depth = 0

    def execute(self, sql: str, *args: Any) -> sqlite3.Cursor:
        """
        Creates a cursor and executes the given SQL statement.

        :param sql: SQL statement to execute.
        :param args: Parameters to substitute for placeholders in SQL statement.
        :returns: The created cursor.
        """
        is_rollback = sql.lstrip().upper().startswith("ROLLBACK")
        if self._tx_depth > 0:
            if not is_rollback:
                if self._tx_started:
                    self.check_transaction_state(reestablish=True)
                elif not self.connection.in_transaction:
                    # Transaction was previously terminated (e.g. manual ROLLBACK);
                    # explicitly re-establish transaction ownership before DDL/DML.
                    self._arm_tx_guard()
                else:
                    self._arm_tx_guard()
            cursor = self.connection.execute(sql, args)
            if is_rollback:
                # Only clear sentinel/caches on full ROLLBACK (not ROLLBACK TO savepoint).
                upper_sql = sql.lstrip().upper()
                if not upper_sql.startswith("ROLLBACK TO"):
                    self._tx_started = False
                    self._active_tx_id = None
                self._invoke_rollback_callbacks()
            return cursor
        if self.connection.in_transaction:
            cursor = self.connection.execute(sql, args)
        else:
            with self.connection:
                cursor = self.connection.execute(sql, args)
        if is_rollback:
            self._invoke_rollback_callbacks()
        return cursor

    def executescript(self, script: str) -> None:
        """
        Creates a cursor and executes the given SQL script.

        :param script: SQL script to execute.
        :returns: The created cursor.
        """
        with self.connection:
            self.connection.cursor().executescript(script)
