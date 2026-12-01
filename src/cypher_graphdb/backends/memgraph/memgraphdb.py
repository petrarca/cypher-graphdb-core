"""Memgraph: the Memgraph dialect of the Bolt backends.

One database (``memgraph``); indexes one per property (``CREATE INDEX ON :Label(prop)``), listed by
``SHOW INDEX INFO``; DDL and settings in implicit transactions. Speaks Bolt through pymgclient
(default: faster on large reads) or the Neo4j driver (``?transport=neo4j``: per-transaction
timeouts, metadata, routing).

Example:
    >>> db = CypherGraphDB(backend="memgraph", connect_url="bolt://localhost:7687")
"""

from __future__ import annotations

from loguru import logger

from cypher_graphdb.backends.bolt.backend import BoltBackend
from cypher_graphdb.exceptions import TransactionOpenError
from cypher_graphdb.statistics import GraphObjectType, IndexInfo, IndexType


class MemgraphDB(BoltBackend):
    """The Memgraph dialect."""

    name = "MEMGRAPH"
    transports = ("pymgclient", "neo4j")
    default_graph = "memgraph"

    def _after_connect(self) -> None:
        """pymgclient cannot send a transaction timeout: the default goes to the server (``query.timeout``, server-wide)."""
        if self._query_timeout_s and self.transport == "pymgclient":
            timeout_ms = int(self._query_timeout_s * 1000)
            self._run_implicit(f"SET DATABASE SETTING 'query.timeout' TO '{timeout_ms}'")
            logger.debug("Memgraph query timeout set to {}ms (server-wide)", timeout_ms)

    def graphs(self) -> list[str]:
        return ["memgraph"]

    def create_graph(self, graph_name: str | None = None) -> None:
        raise NotImplementedError("Memgraph doesn't support multiple graphs, only the default 'memgraph' graph is available.")

    def drop_graph(self, graph_name: str | None = None) -> None:
        raise NotImplementedError("Memgraph doesn't support dropping graphs, only the default 'memgraph' graph is available.")

    def graph_exists(self, graph_name: str | None = None) -> bool:
        return graph_name == "memgraph"

    def create_property_index(self, label: str, *property_names: str) -> None:
        """One index per property; a label index without properties. ``TransactionOpenError`` while a transaction is open."""
        for prop in property_names or (None,):
            self._run_index_ddl(f"CREATE INDEX ON :{label}({prop})" if prop else f"CREATE INDEX ON :{label}")
        logger.debug("Property index(es) created for label '{}' in Memgraph", label)

    def drop_index(self, label: str, *property_names: str) -> None:
        """Raises ``TransactionOpenError`` while a transaction is open."""
        for prop in property_names or (None,):
            self._run_index_ddl(f"DROP INDEX ON :{label}({prop})" if prop else f"DROP INDEX ON :{label}")
        logger.debug("Index(es) dropped for label '{}' in Memgraph", label)

    def _run_index_ddl(self, statement: str) -> None:
        """Index DDL needs the storage to itself: it fails inside a transaction and beside one, so it is refused first."""
        if self._conn.in_transaction:
            raise TransactionOpenError(
                f"Memgraph cannot run '{statement}' while the connection has a transaction open: commit or roll back first"
            )
        self._run_implicit(statement)

    def list_indexes(self, include_internal: bool = False) -> list[IndexInfo]:  # noqa: ARG002 -- all of Memgraph's are user-created
        # SHOW INDEX INFO: (index type, label or edge type, property or properties or None, count)
        return [_index_info(*row) for row in self._run_implicit("SHOW INDEX INFO")]


# Memgraph's index type -> what it is on, and its kind. "label+property" is keyed on its
# properties, "label" on none; a type not listed here (point, ...) is OTHER, its own name
# in ``details`` -- never mistaken for an index an equality lookup can use.
_INDEX_KINDS: dict[str, tuple[GraphObjectType, IndexType]] = {
    "label": (GraphObjectType.NODE, IndexType.PROPERTY),
    "label+property": (GraphObjectType.NODE, IndexType.PROPERTY),
    "edge-type": (GraphObjectType.EDGE, IndexType.PROPERTY),
    "edge-type+property": (GraphObjectType.EDGE, IndexType.PROPERTY),
    "text": (GraphObjectType.NODE, IndexType.FULLTEXT),
    "vector": (GraphObjectType.NODE, IndexType.VECTOR),
}


def _index_info(index_type: str, label: str, properties: str | list[str] | None, count: int) -> IndexInfo:
    """One SHOW INDEX INFO row, normalized. Memgraph reports one property as a list or as a bare string."""
    props = [properties] if isinstance(properties, str) else list(properties) if properties else None
    object_type, kind = _INDEX_KINDS.get(str(index_type), (GraphObjectType.NODE, IndexType.OTHER))
    return IndexInfo(
        label=label,
        object_type=object_type,
        property_names=props,
        index_type=kind,
        index_name=f"{label}_{'_'.join(props)}" if props else label,
        details={"memgraph_index_type": index_type, "count": count},
    )
