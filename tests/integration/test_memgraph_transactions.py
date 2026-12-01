"""Memgraph on a connection not in autocommit: catalog queries and index DDL beside an open transaction.

Memgraph runs neither inside an explicit transaction. A catalog query runs in an implicit transaction
of its own and leaves the open one as it is; index DDL needs the storage to itself and is refused
with ``TransactionOpenError`` until the transaction ends. Runs on the transport
``CGDB_MEMGRAPH_TRANSPORT`` names, as the rest of the Memgraph suite.
"""

from __future__ import annotations

import os

import pytest

from cypher_graphdb import CypherGraphDB, TransactionOpenError

pytestmark = [pytest.mark.integration, pytest.mark.integration_memgraph]


@pytest.fixture
def tx_db(memgraph_container):
    """A connection not in autocommit: every statement joins one transaction until commit or rollback."""
    db = CypherGraphDB(
        backend="memgraph",
        connect_params={
            "host": memgraph_container["host"],
            "port": memgraph_container["port"],
            "read_only": False,
            "autocommit": False,
            "transport": os.environ.get("CGDB_MEMGRAPH_TRANSPORT", "pymgclient"),
        },
    )
    db.execute("MATCH (n:_TxProbe) DETACH DELETE n")
    db.commit()
    yield db
    db.rollback()
    for label, prop in db.indexed_properties():
        if label == "_TxProbe":
            db.drop_index(label, prop)
    db.execute("MATCH (n:_TxProbe) DETACH DELETE n")
    db.commit()
    db.disconnect()


def _count(db: CypherGraphDB) -> int:
    return db.execute("MATCH (n:_TxProbe) RETURN count(n)")[0][0]


def test_the_index_catalog_is_read_beside_an_open_write_transaction(tx_db):
    tx_db.execute("CREATE (:_TxProbe {key: 'a'})")

    assert ("_TxProbe", "key") not in tx_db.indexed_properties()

    tx_db.commit()  # the write was neither committed nor ended by the catalog query
    assert _count(tx_db) == 1


def test_the_open_transaction_still_rolls_back_after_a_catalog_query(tx_db):
    tx_db.execute("CREATE (:_TxProbe {key: 'a'})")
    tx_db.list_indexes()
    tx_db.rollback()

    assert _count(tx_db) == 0


def test_a_read_then_a_catalog_query(tx_db):
    """A read opens a transaction too, on a connection not in autocommit."""
    _count(tx_db)
    tx_db.indexed_properties()
    tx_db.indexed_properties()


def test_index_ddl_is_refused_while_a_transaction_is_open(tx_db):
    _count(tx_db)

    with pytest.raises(TransactionOpenError, match="commit or roll back first"):
        tx_db.create_property_index("_TxProbe", "key")
    with pytest.raises(TransactionOpenError):
        tx_db.drop_index("_TxProbe", "key")


def test_index_ddl_runs_once_the_transaction_ended(tx_db):
    tx_db.execute("CREATE (:_TxProbe {key: 'a'})")
    tx_db.commit()

    tx_db.create_property_index("_TxProbe", "key")
    assert ("_TxProbe", "key") in tx_db.indexed_properties()
    tx_db.drop_index("_TxProbe", "key")
    assert ("_TxProbe", "key") not in tx_db.indexed_properties()
