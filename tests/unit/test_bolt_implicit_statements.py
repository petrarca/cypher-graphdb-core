"""Implicit statements on the Bolt transports, and Memgraph's index DDL, while a transaction is open.

pymgclient switches autocommit only between transactions (``cannot change autocommit property while
in a transaction``): during one, an implicit statement runs on a connection of its own. Memgraph's
index DDL cannot run beside an open transaction at all and is refused before it runs.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

import mgclient
import pytest

from cypher_graphdb import TransactionOpenError
from cypher_graphdb.backends.bolt.pymgclient_transport import PymgclientTransport

pytestmark = pytest.mark.unit

_PARAMS = {"host": "mg", "port": 7687, "username": "u", "password": "p"}


def _connection(status: int, rows: list[tuple] | None = None) -> MagicMock:
    conn = MagicMock()
    conn.status = status
    conn.autocommit = False
    conn.cursor.return_value.fetchall.return_value = rows or []
    return conn


def test_outside_a_transaction_the_connection_itself_runs_it_in_autocommit():
    conn = _connection(mgclient.CONN_STATUS_READY, [("label", "A", "x", 0)])
    transport = PymgclientTransport(conn, _PARAMS)

    with patch.object(mgclient, "connect") as connect:
        assert transport.run_implicit("SHOW INDEX INFO") == [("label", "A", "x", 0)]

    connect.assert_not_called()
    conn.cursor.return_value.execute.assert_called_once_with("SHOW INDEX INFO", {})
    assert conn.autocommit is False  # restored


def test_during_a_transaction_a_connection_of_its_own_runs_it():
    conn = _connection(mgclient.CONN_STATUS_IN_TRANSACTION)
    aside = _connection(mgclient.CONN_STATUS_READY, [("label", "A", "x", 0)])
    transport = PymgclientTransport(conn, _PARAMS)

    with patch.object(mgclient, "connect", return_value=aside) as connect:
        assert transport.run_implicit("SHOW INDEX INFO") == [("label", "A", "x", 0)]

    connect.assert_called_once_with(**_PARAMS)
    assert aside.autocommit is True
    aside.close.assert_called_once()
    conn.cursor.assert_not_called()  # the open transaction is left as it is
    assert conn.autocommit is False


def test_the_side_connection_is_closed_when_the_statement_fails():
    conn = _connection(mgclient.CONN_STATUS_IN_TRANSACTION)
    aside = _connection(mgclient.CONN_STATUS_READY)
    aside.cursor.return_value.execute.side_effect = mgclient.DatabaseError("boom")
    transport = PymgclientTransport(conn, _PARAMS)

    with patch.object(mgclient, "connect", return_value=aside), pytest.raises(mgclient.DatabaseError):
        transport.run_implicit("SHOW INDEX INFO")

    aside.close.assert_called_once()


def test_in_transaction_follows_the_connection_status():
    assert PymgclientTransport(_connection(mgclient.CONN_STATUS_IN_TRANSACTION)).in_transaction is True
    assert PymgclientTransport(_connection(mgclient.CONN_STATUS_READY)).in_transaction is False


def _memgraph(in_transaction: bool):
    from cypher_graphdb.backends.memgraph.memgraphdb import MemgraphDB

    db = MemgraphDB.__new__(MemgraphDB)
    db._connection = MagicMock()
    db._connection.in_transaction = in_transaction
    return db


@pytest.mark.parametrize("ddl", ["create_property_index", "drop_index"])
def test_memgraph_refuses_index_ddl_while_a_transaction_is_open(ddl):
    db = _memgraph(in_transaction=True)

    with pytest.raises(TransactionOpenError, match=r"CREATE INDEX ON :A\(x\)|DROP INDEX ON :A\(x\)"):
        getattr(db, ddl)("A", "x")

    db._connection.run_implicit.assert_not_called()


def test_memgraph_runs_index_ddl_with_no_transaction_open():
    db = _memgraph(in_transaction=False)

    db.create_property_index("A", "x", "y")

    assert [c.args[0] for c in db._connection.run_implicit.call_args_list] == ["CREATE INDEX ON :A(x)", "CREATE INDEX ON :A(y)"]
