"""Native embedded Relate graph database adapter for Cognee."""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections.abc import Mapping
from datetime import date, datetime
from enum import Enum
from pathlib import Path
from typing import Any
from uuid import UUID

from cognee.exceptions import CogneeValidationError
from cognee.infrastructure.databases.graph.graph_db_interface import (
    EdgeData,
    GraphDBInterface,
    NodeData,
)
from cognee.infrastructure.databases.graph.graph_db_interface import (
    Node as GraphNode,
)
from cognee.infrastructure.databases.provenance import (
    EdgeDeleteData,
    EdgeIdentity,
    NodeDeleteData,
    get_dataset_id_from_source_ref_key,
    get_pipeline_run_id_from_source_run_ref,
    get_source_ref_key_from_source_run_ref,
)
from cognee.infrastructure.databases.provenance.source_ref_state import (
    coerce_run_uuid,
    provenance_after_attach,
    provenance_after_remove,
    provenance_attach_inputs,
)
from cognee.infrastructure.engine import DataPoint
from cognee.modules.engine.utils import generate_edge_object_id
from cognee.modules.storage.utils import JSONEncoder
from cognee.shared.logging_utils import get_logger

from ._session import RelateStore

logger = get_logger("RelateAdapter")

BASE_LABEL = "__Node__"
DEFAULT_NODE_LABEL = "Node"
DEFAULT_EDGE_LABEL = "relationship"
DEFAULT_DATABASE = "cognee"
RELATE_STORAGE_PATH_ENV = "RELATE_STORAGE_PATH"

PROVENANCE_COLUMNS = (
    "source_ref_keys",
    "source_dataset_ids",
    "source_run_ids",
    "source_run_refs",
)
_PROVENANCE_KEY_SET = frozenset(PROVENANCE_COLUMNS)

_WRITE_QUERY_RE = re.compile(
    r"\b(CREATE|MERGE|SET|DELETE|DETACH|REMOVE|DROP)\b",
    re.IGNORECASE,
)
_STRING_OR_COMMENT_RE = re.compile(
    r"//[^\n]*|/\*.*?\*/|'(?:\\.|[^'\\])*'|\"(?:\\.|[^\"\\])*\"",
    re.DOTALL,
)
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_LABEL_SAFE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_:-]*$")


def _now_ms() -> int:
    return int(time.time() * 1000)


def _to_plain_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        return {str(k): _to_plain_value(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_to_plain_value(item) for item in value]
    return value


def _strip_provenance(properties: Mapping[str, Any] | None) -> dict[str, Any]:
    if not properties:
        return {}
    return {
        str(k): _to_plain_value(v) for k, v in properties.items() if k not in _PROVENANCE_KEY_SET
    }


def _strip_url_scheme(url: str) -> str:
    for prefix in ("relate://", "file://"):
        if url.startswith(prefix):
            return url[len(prefix) :]
    return url


def _default_storage_dir() -> Path:
    env_dir = os.environ.get(RELATE_STORAGE_PATH_ENV, "").strip()
    if env_dir:
        return Path(env_dir)
    try:
        from cognee.base_config import get_base_config

        return Path(get_base_config().system_root_directory) / "databases" / "relate"
    except Exception:
        return Path.cwd() / ".cognee_system" / "databases" / "relate"


def _is_write_query(query: str) -> bool:
    stripped = _STRING_OR_COMMENT_RE.sub(" ", query)
    return bool(_WRITE_QUERY_RE.search(stripped))


def _sanitize_label(label: str | None, fallback: str) -> str:
    candidate = (label or "").strip()
    if not candidate:
        return fallback
    if not _LABEL_SAFE_RE.fullmatch(candidate):
        cleaned = re.sub(r"[^A-Za-z0-9_]", "_", candidate)
        if not cleaned or cleaned[0].isdigit():
            cleaned = f"_{cleaned}"
        return cleaned
    return candidate


def _validate_identifier(name: str, kind: str = "attribute") -> str:
    if not isinstance(name, str) or not _IDENTIFIER_RE.fullmatch(name):
        raise ValueError(f"Invalid {kind} name: {name!r}")
    return name


class RelateAdapter(GraphDBInterface):
    """Native embedded Relate backend implementing Cognee's ``GraphDBInterface``."""

    BASE_LABEL = BASE_LABEL
    DEFAULT_NODE_LABEL = DEFAULT_NODE_LABEL
    DEFAULT_EDGE_LABEL = DEFAULT_EDGE_LABEL

    supports_cypher_queries: bool = True
    supports_per_row_source_refs: bool = False
    supports_incremental_chunk_updates: bool = True

    def __init__(
        self,
        graph_database_url: str | None = None,
        graph_database_username: str | None = None,
        graph_database_password: str | None = None,
        graph_database_port: int | None = None,
        graph_database_key: str | None = None,
        database_name: str | None = None,
        **kwargs: Any,
    ) -> None:
        self.graph_database_url = graph_database_url
        self.graph_database_username = graph_database_username
        self.graph_database_password = graph_database_password
        self.graph_database_port = graph_database_port
        self.graph_database_key = graph_database_key
        self.database_name = database_name or DEFAULT_DATABASE
        self.store_path = self._resolve_store_path(graph_database_url, self.database_name)

        self._store: RelateStore | None = None
        self._initialized: bool = False
        self._open_lock: asyncio.Lock | None = None
        self._open_lock_loop: asyncio.AbstractEventLoop | None = None

    @staticmethod
    def _resolve_store_path(graph_database_url: str | None, database_name: str) -> str:
        raw_url = _strip_url_scheme((graph_database_url or "").strip())
        if raw_url in {":memory:", "memory"}:
            return ":memory:"
        if raw_url:
            path = Path(raw_url)
            if path.suffix == ".relate":
                return str(path)
            return str(path / f"{database_name}.relate")
        return str(_default_storage_dir() / f"{database_name}.relate")

    def _get_open_lock(self) -> asyncio.Lock:
        loop = asyncio.get_running_loop()
        if self._open_lock is None or self._open_lock_loop is not loop:
            self._open_lock = asyncio.Lock()
            self._open_lock_loop = loop
        return self._open_lock

    def _store_exists_on_disk(self) -> bool:
        if self.store_path == ":memory:":
            return self._store is not None
        return Path(self.store_path).exists()

    async def _get_store(self, *, create: bool) -> RelateStore | None:
        async with self._get_open_lock():
            if (
                self._store is not None
                and self.store_path != ":memory:"
                and not Path(self.store_path).exists()
            ):
                await self._store.close()
                self._store = None
                self._initialized = False

            if not create and not self._store_exists_on_disk():
                return None

            if self._store is None:
                if self.store_path != ":memory:":
                    Path(self.store_path).parent.mkdir(parents=True, exist_ok=True)
                opened: RelateStore = await RelateStore.open(self.store_path)
                self._store = opened

            if create and not self._initialized:
                await self._store.execute(
                    f"CREATE CONSTRAINT IF NOT EXISTS FOR (n:`{BASE_LABEL}`) REQUIRE n.id IS UNIQUE"
                )
                self._initialized = True

            return self._store

    async def initialize(self) -> None:
        """Provision the underlying Relate store and uniqueness constraint."""
        await self._get_store(create=True)

    async def close(self) -> None:
        """Close the Relate store on its owner thread and release its writer lock."""
        async with self._get_open_lock():
            if self._store is not None:
                await self._store.close()
                self._store = None
                self._initialized = False

    def serialize_properties(self, properties: dict[str, Any] | None = None) -> dict[str, Any]:
        """Convert property values into Relate-compatible scalars or homogeneous scalar lists."""
        if not properties:
            return {}
        serialized: dict[str, Any] = {}
        for key, value in properties.items():
            if value is None:
                continue
            serialized[key] = self._serialize_value(value)
        return serialized

    def _serialize_value(self, value: Any) -> Any:
        if isinstance(value, UUID):
            return str(value)
        if isinstance(value, Enum):
            return value.value
        if isinstance(value, datetime):
            return round(value.timestamp() * 1000)
        if isinstance(value, date):
            return value.isoformat()
        if isinstance(value, dict):
            return json.dumps(value, cls=JSONEncoder)
        if isinstance(value, (list, tuple)):
            converted = [
                str(item)
                if isinstance(item, UUID)
                else item.value
                if isinstance(item, Enum)
                else item
                for item in value
            ]
            if not converted:
                return []
            first_type = type(converted[0])
            if first_type in (str, int, float, bool) and all(
                type(item) is first_type for item in converted
            ):
                return converted
            return json.dumps(list(value), cls=JSONEncoder)
        if isinstance(value, (str, int, float, bool)):
            return value
        return json.dumps(value, cls=JSONEncoder)

    @staticmethod
    def _deserialize_node(
        props: Mapping[str, Any] | None, *, strip_provenance: bool = True
    ) -> dict[str, Any]:
        out = (
            _strip_provenance(props)
            if strip_provenance
            else {str(k): _to_plain_value(v) for k, v in (props or {}).items()}
        )
        metadata = out.get("metadata")
        if isinstance(metadata, str):
            try:
                parsed = json.loads(metadata)
                if isinstance(parsed, dict):
                    out["metadata"] = parsed
            except (json.JSONDecodeError, TypeError):
                pass
        return out

    @staticmethod
    def _deserialize_edge(
        props: Mapping[str, Any] | None, *, strip_provenance: bool = True
    ) -> dict[str, Any]:
        if strip_provenance:
            return _strip_provenance(props)
        return {str(k): _to_plain_value(v) for k, v in (props or {}).items()}

    async def is_empty(self) -> bool:
        store = await self._get_store(create=False)
        if store is None:
            return True
        result = await store.execute(f"RETURN EXISTS {{ MATCH (n:`{BASE_LABEL}`) }} AS node_exists")
        if not result.rows:
            return True
        return not bool(result.rows[0]["node_exists"])

    async def query(self, query: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        is_write = _is_write_query(query)
        store = await self._get_store(create=is_write)
        if store is None:
            return []
        result = await store.execute(query, params or {})
        return [{str(k): _to_plain_value(v) for k, v in record.items()} for record in result.rows]

    async def has_node(self, node_id: str) -> bool:
        store = await self._get_store(create=False)
        if store is None:
            return False
        result = await store.execute(
            f"MATCH (n:`{BASE_LABEL}`) WHERE n.id = $node_id RETURN COUNT(n) > 0 AS node_exists",
            {"node_id": str(node_id)},
        )
        return bool(result.rows and result.rows[0]["node_exists"])

    async def add_node(
        self, node: DataPoint | str, properties: dict[str, Any] | None = None
    ) -> None:
        if isinstance(node, str):
            props = dict(properties or {})
            props.setdefault("id", node)
            label = str(props.get("type") or DEFAULT_NODE_LABEL)
            await self._upsert_nodes([(node, label, props)])
            return
        await self.add_nodes([node])

    async def add_nodes(
        self,
        nodes: list[GraphNode] | list[DataPoint],
        source_ref_key: str | None = None,
        pipeline_run_id: str | None = None,
    ) -> None:
        if source_ref_key is not None:
            provenance_attach_inputs(source_ref_key, pipeline_run_id)
        if not nodes:
            return

        prepared: list[tuple[str, str, dict[str, Any]]] = []
        for node in nodes:
            if hasattr(node, "model_dump"):
                raw = node.model_dump()
                fallback_label = type(node).__name__
            elif isinstance(node, tuple) and len(node) == 2:
                node_id, raw_props = node
                raw = dict(raw_props or {})
                raw.setdefault("id", str(node_id))
                fallback_label = DEFAULT_NODE_LABEL
            else:
                raw = dict(node)  # type: ignore[arg-type]
                fallback_label = DEFAULT_NODE_LABEL

            node_id = str(raw.get("id", ""))
            raw["id"] = node_id
            label = str(raw.get("type") or fallback_label)
            prepared.append((node_id, label, raw))

        await self._upsert_nodes(
            prepared, source_ref_key=source_ref_key, pipeline_run_id=pipeline_run_id
        )

    async def _upsert_nodes(
        self,
        entries: list[tuple[str, str, dict[str, Any]]],
        *,
        source_ref_key: str | None = None,
        pipeline_run_id: str | None = None,
    ) -> None:
        deduped: dict[str, dict[str, Any]] = {}
        for node_id, raw_label, raw_props in entries:
            props = _strip_provenance(self.serialize_properties(raw_props))
            props["id"] = node_id
            if isinstance(props.get("belongs_to_set"), list):
                props["belongs_to_set"] = list(dict.fromkeys(props["belongs_to_set"]))
            label = _sanitize_label(raw_label, DEFAULT_NODE_LABEL)
            existing = deduped.get(node_id)
            if existing is not None:
                old_tags = existing["properties"].get("belongs_to_set")
                new_tags = props.get("belongs_to_set")
                if old_tags is not None or new_tags is not None:
                    props["belongs_to_set"] = list(
                        dict.fromkeys(list(old_tags or []) + list(new_tags or []))
                    )
            deduped[node_id] = {
                "node_id": node_id,
                "label": label,
                "properties": props,
            }

        batch = list(deduped.values())
        if not batch:
            return

        store = await self._get_store(create=True)
        assert store is not None
        now = _now_ms()

        upsert_query = f"""
        UNWIND $nodes AS node
        MERGE (n:`{BASE_LABEL}` {{id: node.node_id}})
        WITH n, node,
             n.belongs_to_set AS kept_bts,
             n.created_at AS kept_created_at,
             n.source_ref_keys AS kept_srk,
             n.source_dataset_ids AS kept_sdi,
             n.source_run_ids AS kept_sri,
             n.source_run_refs AS kept_srr
        SET n = node.properties,
            n.updated_at = $now,
            n.created_at = coalesce(node.properties.created_at, kept_created_at, $now),
            n.belongs_to_set = CASE
                WHEN kept_bts IS NULL AND node.properties.belongs_to_set IS NULL THEN null
                ELSE [x IN coalesce(kept_bts, [])
                      WHERE NOT x IN coalesce(node.properties.belongs_to_set, [])]
                     + coalesce(node.properties.belongs_to_set, [])
            END,
            n.source_ref_keys = kept_srk,
            n.source_dataset_ids = kept_sdi,
            n.source_run_ids = kept_sri,
            n.source_run_refs = kept_srr
        WITH n, node.label AS label
        SET n:$(label)
        """

        async with store.transaction() as tx:
            await tx.execute(upsert_query, {"nodes": batch, "now": now})
            if source_ref_key is not None:
                ids = [entry["node_id"] for entry in batch]
                current = await self._read_node_provenance_tx(tx, ids)
                prov_batch = []
                for node_id, (keys, run_refs) in current.items():
                    cols = provenance_after_attach(
                        keys, run_refs, [source_ref_key], pipeline_run_id
                    )
                    prov_batch.append(
                        {
                            "id": node_id,
                            "refs": cols.source_ref_keys,
                            "datasets": cols.source_dataset_ids,
                            "runs": cols.source_run_ids,
                            "run_refs": cols.source_run_refs,
                        }
                    )
                await self._write_node_provenance_tx(tx, prov_batch)

    async def extract_node(self, node_id: str) -> NodeData | None:
        return await self.get_node(node_id)

    async def extract_nodes(self, node_ids: list[str]) -> list[NodeData]:
        return await self.get_nodes(node_ids)

    async def get_node(self, node_id: str) -> NodeData | None:
        store = await self._get_store(create=False)
        if store is None:
            return None
        result = await store.execute(
            f"MATCH (n:`{BASE_LABEL}` {{id: $node_id}}) RETURN properties(n) AS properties",
            {"node_id": str(node_id)},
        )
        if not result.rows:
            return None
        return self._deserialize_node(result.rows[0]["properties"])

    async def get_nodes(self, node_ids: list[str]) -> list[NodeData]:
        if not node_ids:
            return []
        store = await self._get_store(create=False)
        if store is None:
            return []
        result = await store.execute(
            f"""
            UNWIND $node_ids AS id
            MATCH (n:`{BASE_LABEL}` {{id: id}})
            RETURN properties(n) AS properties
            """,
            {"node_ids": [str(nid) for nid in node_ids]},
        )
        return [self._deserialize_node(record["properties"]) for record in result.rows]

    async def update_node(self, node_id: str, values: dict[str, Any]) -> bool:
        if not isinstance(node_id, str) or not node_id or not values:
            return False
        store = await self._get_store(create=False)
        if store is None:
            return False
        serialized = {
            k: (None if v is None else self._serialize_value(v))
            for k, v in values.items()
            if k not in _PROVENANCE_KEY_SET
        }
        if not serialized:
            return False
        result = await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}` {{id: $node_id}})
            SET n += $values, n.updated_at = $now
            RETURN n.id AS id
            """,
            {"node_id": node_id, "values": serialized, "now": _now_ms()},
        )
        return bool(result.rows)

    async def update_chunk_index(self, chunk_indexes: dict[str, int]) -> None:
        if not chunk_indexes:
            return
        store = await self._get_store(create=False)
        if store is None:
            return
        rows = [
            {"id": str(node_id), "chunk_index": int(index)}
            for node_id, index in chunk_indexes.items()
        ]
        await store.execute(
            f"""
            UNWIND $rows AS row
            MATCH (n:`{BASE_LABEL}` {{id: row.id}})
            SET n.chunk_index = row.chunk_index, n.updated_at = $now
            """,
            {"rows": rows, "now": _now_ms()},
        )

    async def delete_node(self, node_id: str) -> None:
        await self.delete_nodes([node_id])

    async def delete_nodes(self, node_ids: list[str]) -> None:
        if not node_ids:
            return
        store = await self._get_store(create=False)
        if store is None:
            return
        unique_ids = list(dict.fromkeys(str(nid) for nid in node_ids))
        await store.execute(
            f"""
            UNWIND $node_ids AS id
            MATCH (n:`{BASE_LABEL}` {{id: id}})
            DETACH DELETE n
            """,
            {"node_ids": unique_ids},
        )

    async def remove_belongs_to_set_tags(
        self,
        tags: list[str],
        node_ids: list[str] | None = None,
    ) -> None:
        if not tags or (node_ids is not None and not node_ids):
            return
        store = await self._get_store(create=False)
        if store is None:
            return

        id_filter = "AND n.id IN $node_ids" if node_ids is not None else ""
        node_scope = "WHERE n.id IN $node_ids" if node_ids is not None else ""
        edge_kw = "AND" if node_ids is not None else "WHERE"
        params: dict[str, Any] = {"tags": [str(tag) for tag in tags]}
        if node_ids is not None:
            params["node_ids"] = [str(nid) for nid in node_ids]

        async with store.transaction() as tx:
            await tx.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)
                WHERE any(tag IN $tags WHERE tag IN coalesce(n.belongs_to_set, []))
                {id_filter}
                SET n.belongs_to_set = [x IN n.belongs_to_set WHERE NOT x IN $tags]
                """,
                params,
            )
            await tx.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)-[r:belongs_to_set]->(ns:NodeSet)
                {node_scope}
                {edge_kw} ns.name IN $tags
                DELETE r
                """,
                params,
            )

    async def has_edge(
        self,
        source_id: str | UUID,
        target_id: str | UUID,
        relationship_name: str,
    ) -> bool:
        store = await self._get_store(create=False)
        if store is None:
            return False
        result = await store.execute(
            f"""
            MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
            WHERE a.id = $source_id AND b.id = $target_id AND type(r) = $rel_name
            RETURN COUNT(r) > 0 AS edge_exists
            """,
            {
                "source_id": str(source_id),
                "target_id": str(target_id),
                "rel_name": str(relationship_name),
            },
        )
        return bool(result.rows and result.rows[0]["edge_exists"])

    async def has_edges(self, edges: list[EdgeData]) -> list[tuple[str, str, str]]:
        if not edges:
            return []
        store = await self._get_store(create=False)
        if store is None:
            return []
        edge_params = [
            {
                "from_node": str(edge[0]),
                "to_node": str(edge[1]),
                "relationship_name": str(edge[2]),
            }
            for edge in edges
        ]
        result = await store.execute(
            f"""
            UNWIND $edges AS edge
            MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
            WHERE a.id = edge.from_node
              AND b.id = edge.to_node
              AND type(r) = edge.relationship_name
            RETURN edge.from_node AS from_node,
                   edge.to_node AS to_node,
                   edge.relationship_name AS relationship_name
            """,
            {"edges": edge_params},
        )
        return list(
            dict.fromkeys(
                (
                    str(row["from_node"]),
                    str(row["to_node"]),
                    str(row["relationship_name"]),
                )
                for row in result.rows
            )
        )

    async def add_edge(
        self,
        source_id: str | UUID,
        target_id: str | UUID,
        relationship_name: str,
        properties: dict[str, Any] | None = None,
    ) -> None:
        await self.add_edges(
            [(str(source_id), str(target_id), relationship_name, properties or {})]
        )

    async def add_edges(
        self,
        edges: list[EdgeData] | list[tuple[str, str, str, dict[str, Any] | None]],
        source_ref_key: str | None = None,
        pipeline_run_id: str | None = None,
    ) -> None:
        if source_ref_key is not None:
            provenance_attach_inputs(source_ref_key, pipeline_run_id)
        if not edges:
            return

        deduped: dict[tuple[str, str, str], dict[str, Any]] = {}
        for edge in edges:
            src_id, tgt_id, rel_name, raw_props = edge[0], edge[1], edge[2], edge[3]
            source_id = str(src_id)
            target_id = str(tgt_id)
            relationship_name = _sanitize_label(str(rel_name), DEFAULT_EDGE_LABEL)
            serialized = _strip_provenance(self.serialize_properties(raw_props or {}))
            serialized["source_node_id"] = source_id
            serialized["target_node_id"] = target_id
            serialized["relationship_name"] = relationship_name
            edge_object_id = str(
                serialized.get("edge_object_id")
                or generate_edge_object_id(source_id, target_id, relationship_name)
            )
            serialized["edge_object_id"] = edge_object_id
            deduped[(source_id, target_id, relationship_name)] = {
                "from_node": source_id,
                "to_node": target_id,
                "relationship_name": relationship_name,
                "properties": serialized,
            }

        batch = list(deduped.values())
        if not batch:
            return

        store = await self._get_store(create=True)
        assert store is not None
        now = _now_ms()

        upsert_query = f"""
        UNWIND $edges AS edge
        MATCH (from_node:`{BASE_LABEL}` {{id: edge.from_node}})
        MATCH (to_node:`{BASE_LABEL}` {{id: edge.to_node}})
        MERGE (from_node)-[rel:$(edge.relationship_name)]->(to_node)
        WITH rel, edge,
             rel.created_at AS kept_created_at,
             rel.source_ref_keys AS kept_srk,
             rel.source_dataset_ids AS kept_sdi,
             rel.source_run_ids AS kept_sri,
             rel.source_run_refs AS kept_srr
        SET rel = edge.properties,
            rel.updated_at = $now,
            rel.created_at = coalesce(kept_created_at, $now),
            rel.source_ref_keys = kept_srk,
            rel.source_dataset_ids = kept_sdi,
            rel.source_run_ids = kept_sri,
            rel.source_run_refs = kept_srr
        """

        async with store.transaction() as tx:
            await tx.execute(upsert_query, {"edges": batch, "now": now})
            if source_ref_key is not None:
                edge_ids = [
                    EdgeIdentity(
                        source_id=row["from_node"],
                        target_id=row["to_node"],
                        relationship_name=row["relationship_name"],
                    )
                    for row in batch
                ]
                current = await self._read_edge_provenance_tx(tx, edge_ids)
                prov_batch = []
                for identity, (keys, run_refs) in current.items():
                    cols = provenance_after_attach(
                        keys, run_refs, [source_ref_key], pipeline_run_id
                    )
                    prov_batch.append(
                        {
                            "s": identity.source_id,
                            "t": identity.target_id,
                            "rel": identity.relationship_name,
                            "refs": cols.source_ref_keys,
                            "datasets": cols.source_dataset_ids,
                            "runs": cols.source_run_ids,
                            "run_refs": cols.source_run_refs,
                        }
                    )
                await self._write_edge_provenance_tx(tx, prov_batch)

    async def get_edges(self, node_id: str | UUID) -> list[tuple[str, str, dict[str, Any]]]:
        store = await self._get_store(create=False)
        if store is None:
            return []
        anchor = str(node_id)
        result = await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}` {{id: $node_id}})-[r]-(m:`{BASE_LABEL}`)
            RETURN m.id AS other_id, type(r) AS rel_type
            """,
            {"node_id": anchor},
        )
        seen: dict[tuple[str, str, str], None] = {}
        for row in result.rows:
            seen[(anchor, str(row["other_id"]), str(row["rel_type"]))] = None
        return [(first, second, {"relationship_name": rel}) for first, second, rel in seen]

    async def get_predecessors(
        self, node_id: str | UUID, edge_label: str | None = None
    ) -> list[NodeData]:
        store = await self._get_store(create=False)
        if store is None:
            return []
        if edge_label is not None:
            result = await store.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)<-[r]-(m:`{BASE_LABEL}`)
                WHERE n.id = $node_id AND type(r) = $edge_label
                RETURN properties(m) AS properties
                """,
                {"node_id": str(node_id), "edge_label": str(edge_label)},
            )
        else:
            result = await store.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)<-[r]-(m:`{BASE_LABEL}`)
                WHERE n.id = $node_id
                RETURN properties(m) AS properties
                """,
                {"node_id": str(node_id)},
            )
        return [self._deserialize_node(row["properties"]) for row in result.rows]

    async def get_successors(
        self, node_id: str | UUID, edge_label: str | None = None
    ) -> list[NodeData]:
        store = await self._get_store(create=False)
        if store is None:
            return []
        if edge_label is not None:
            result = await store.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)-[r]->(m:`{BASE_LABEL}`)
                WHERE n.id = $node_id AND type(r) = $edge_label
                RETURN properties(m) AS properties
                """,
                {"node_id": str(node_id), "edge_label": str(edge_label)},
            )
        else:
            result = await store.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)-[r]->(m:`{BASE_LABEL}`)
                WHERE n.id = $node_id
                RETURN properties(m) AS properties
                """,
                {"node_id": str(node_id)},
            )
        return [self._deserialize_node(row["properties"]) for row in result.rows]

    async def get_neighbors(self, node_id: str | UUID) -> list[NodeData]:
        store = await self._get_store(create=False)
        if store is None:
            return []
        result = await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}` {{id: $node_id}})--(m:`{BASE_LABEL}`)
            RETURN DISTINCT properties(m) AS properties
            """,
            {"node_id": str(node_id)},
        )
        return [self._deserialize_node(row["properties"]) for row in result.rows]

    get_neighbours = get_neighbors

    async def get_connections(
        self, node_id: str | UUID
    ) -> list[tuple[NodeData, dict[str, Any], NodeData]]:
        store = await self._get_store(create=False)
        if store is None:
            return []
        anchor = str(node_id)
        async with store.transaction() as tx:
            incoming = await tx.execute(
                f"""
                MATCH (nbr:`{BASE_LABEL}`)-[r]->(n:`{BASE_LABEL}` {{id: $node_id}})
                RETURN properties(nbr) AS source_props,
                       type(r) AS rel_type,
                       properties(r) AS rel_props,
                       properties(n) AS target_props
                """,
                {"node_id": anchor},
            )
            outgoing = await tx.execute(
                f"""
                MATCH (n:`{BASE_LABEL}` {{id: $node_id}})-[r]->(nbr:`{BASE_LABEL}`)
                RETURN properties(n) AS source_props,
                       type(r) AS rel_type,
                       properties(r) AS rel_props,
                       properties(nbr) AS target_props
                """,
                {"node_id": anchor},
            )

        connections: list[tuple[NodeData, dict[str, Any], NodeData]] = []
        seen_self_loops: set[str] = set()
        for row in incoming.rows:
            src_props = self._deserialize_node(row["source_props"])
            tgt_props = self._deserialize_node(row["target_props"])
            rel_type = str(row["rel_type"])
            edge_props = {
                **self._deserialize_edge(row["rel_props"]),
                "relationship_name": rel_type,
            }
            if src_props.get("id") == anchor and tgt_props.get("id") == anchor:
                seen_self_loops.add(rel_type)
            connections.append((src_props, edge_props, tgt_props))

        for row in outgoing.rows:
            src_props = self._deserialize_node(row["source_props"])
            tgt_props = self._deserialize_node(row["target_props"])
            rel_type = str(row["rel_type"])
            if (
                src_props.get("id") == anchor
                and tgt_props.get("id") == anchor
                and rel_type in seen_self_loops
            ):
                continue
            edge_props = {
                **self._deserialize_edge(row["rel_props"]),
                "relationship_name": rel_type,
            }
            connections.append((src_props, edge_props, tgt_props))

        return connections

    async def remove_connection_to_predecessors_of(
        self, node_ids: list[str], edge_label: str
    ) -> None:
        if not node_ids:
            return
        store = await self._get_store(create=False)
        if store is None:
            return
        await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}`)<-[r]-(m:`{BASE_LABEL}`)
            WHERE n.id IN $node_ids AND type(r) = $edge_label
            DELETE r
            """,
            {"node_ids": [str(nid) for nid in node_ids], "edge_label": str(edge_label)},
        )

    async def remove_connection_to_successors_of(
        self, node_ids: list[str], edge_label: str
    ) -> None:
        if not node_ids:
            return
        store = await self._get_store(create=False)
        if store is None:
            return
        await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}`)-[r]->(m:`{BASE_LABEL}`)
            WHERE n.id IN $node_ids AND type(r) = $edge_label
            DELETE r
            """,
            {"node_ids": [str(nid) for nid in node_ids], "edge_label": str(edge_label)},
        )

    async def delete_graph(self) -> None:
        store = await self._get_store(create=False)
        if store is None:
            return
        await store.execute("MATCH (n) DETACH DELETE n")

    async def get_graph_data(self) -> tuple[list[GraphNode], list[EdgeData]]:
        store = await self._get_store(create=False)
        if store is None:
            return [], []
        async with store.transaction() as tx:
            node_res = await tx.execute(
                f"MATCH (n:`{BASE_LABEL}`) RETURN n.id AS id, properties(n) AS properties"
            )
            edge_res = await tx.execute(
                f"""
                MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
                RETURN a.id AS source, b.id AS target, type(r) AS type, properties(r) AS properties
                """
            )
        nodes: list[GraphNode] = [
            (str(row["id"]), self._deserialize_node(row["properties"])) for row in node_res.rows
        ]
        edges: list[EdgeData] = [
            (
                str(row["source"]),
                str(row["target"]),
                str(row["type"]),
                self._deserialize_edge(row["properties"]),
            )
            for row in edge_res.rows
        ]
        return nodes, edges

    async def get_model_independent_graph_data(self):
        store = await self._get_store(create=False)
        if store is None:
            return ([{"nodes": []}], [{"elements": []}])
        async with store.transaction() as tx:
            node_res = await tx.execute(
                f"MATCH (n:`{BASE_LABEL}`) RETURN properties(n) AS properties"
            )
            edge_res = await tx.execute(
                f"""
                MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
                RETURN a.id AS source, type(r) AS type, b.id AS target
                """
            )
        nodes = [self._deserialize_node(row["properties"]) for row in node_res.rows]
        elements = [
            [str(row["source"]), str(row["type"]), str(row["target"])] for row in edge_res.rows
        ]
        return ([{"nodes": nodes}], [{"elements": elements}])

    async def get_id_filtered_graph_data(
        self, target_ids: list[str]
    ) -> tuple[list[GraphNode], list[EdgeData]]:
        if not target_ids:
            return [], []
        if not all(isinstance(target_id, str) for target_id in target_ids):
            raise CogneeValidationError("target_ids must be a list of strings")

        store = await self._get_store(create=False)
        if store is None:
            return [], []

        unique_targets = list(dict.fromkeys(target_ids))
        async with store.transaction() as tx:
            seed_res = await tx.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)
                WHERE n.id IN $target_ids
                RETURN n.id AS id, properties(n) AS properties
                """,
                {"target_ids": unique_targets},
            )
            if not seed_res.rows:
                return [], []
            edge_res = await tx.execute(
                f"""
                MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
                WHERE a.id IN $target_ids OR b.id IN $target_ids
                RETURN properties(a) AS a_props,
                       properties(b) AS b_props,
                       a.id AS source,
                       b.id AS target,
                       type(r) AS type,
                       properties(r) AS properties
                """,
                {"target_ids": unique_targets},
            )

        nodes_dict: dict[str, GraphNode] = {
            str(row["id"]): (str(row["id"]), self._deserialize_node(row["properties"]))
            for row in seed_res.rows
        }
        edges: list[EdgeData] = []
        for row in edge_res.rows:
            a_props = self._deserialize_node(row["a_props"])
            b_props = self._deserialize_node(row["b_props"])
            src = str(row["source"])
            tgt = str(row["target"])
            nodes_dict.setdefault(src, (src, a_props))
            nodes_dict.setdefault(tgt, (tgt, b_props))
            edges.append(
                (src, tgt, str(row["type"]), self._deserialize_edge(row["properties"])),
            )
        return list(nodes_dict.values()), edges

    async def get_filtered_graph_data(
        self, attribute_filters: list[dict[str, list[str | int]]]
    ) -> tuple[list[GraphNode], list[EdgeData]]:
        if not attribute_filters or not attribute_filters[0]:
            return await self.get_graph_data()

        store = await self._get_store(create=False)
        if store is None:
            return [], []

        filters = attribute_filters[0]
        params: dict[str, Any] = {}
        n_clauses: list[str] = []
        m_clauses: list[str] = []
        for index, (attribute, values) in enumerate(filters.items()):
            safe_attr = _validate_identifier(attribute, "attribute")
            param_name = f"val_{index}"
            params[param_name] = list(values)
            if not params[param_name]:
                return [], []
            n_clauses.append(f"n.`{safe_attr}` IN ${param_name}")
            m_clauses.append(f"m.`{safe_attr}` IN ${param_name}")

        n_where = " AND ".join(n_clauses)
        m_where = " AND ".join(m_clauses)

        async with store.transaction() as tx:
            node_res = await tx.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)
                WHERE {n_where}
                RETURN n.id AS id, properties(n) AS properties
                """,
                params,
            )
            edge_res = await tx.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)-[r]->(m:`{BASE_LABEL}`)
                WHERE {n_where} AND {m_where}
                RETURN n.id AS source, m.id AS target, type(r) AS type, properties(r) AS properties
                """,
                params,
            )

        nodes = [
            (str(row["id"]), self._deserialize_node(row["properties"])) for row in node_res.rows
        ]
        edges = [
            (
                str(row["source"]),
                str(row["target"]),
                str(row["type"]),
                self._deserialize_edge(row["properties"]),
            )
            for row in edge_res.rows
        ]
        return nodes, edges

    async def get_nodeset_subgraph(
        self,
        node_type: type[Any],
        node_name: list[str],
        node_name_filter_operator: str = "OR",
    ) -> tuple[list[GraphNode], list[EdgeData]]:
        if not node_name:
            return [], []
        store = await self._get_store(create=False)
        if store is None:
            return [], []

        label = _sanitize_label(getattr(node_type, "__name__", str(node_type)), DEFAULT_NODE_LABEL)
        names = [str(name) for name in node_name]

        async with store.transaction() as tx:
            seed_res = await tx.execute(
                f"""
                MATCH (n:`{label}`)
                WHERE n.name IN $names
                RETURN n.id AS id, properties(n) AS properties
                """,
                {"names": names},
            )
            if not seed_res.rows:
                return [], []

            seeds: dict[str, GraphNode] = {
                str(row["id"]): (str(row["id"]), self._deserialize_node(row["properties"]))
                for row in seed_res.rows
            }
            seed_ids = list(seeds)

            nbr_res = await tx.execute(
                f"""
                MATCH (p:`{BASE_LABEL}`)-[r]-(nbr:`{BASE_LABEL}`)
                WHERE p.id IN $seed_ids
                RETURN p.id AS seed_id, nbr.id AS nbr_id, properties(nbr) AS nbr_props
                """,
                {"seed_ids": seed_ids},
            )

            neighbour_seeds: dict[str, set[str]] = {}
            neighbour_props: dict[str, dict[str, Any]] = {}
            for row in nbr_res.rows:
                seed_id = str(row["seed_id"])
                nbr_id = str(row["nbr_id"])
                if nbr_id in seeds:
                    continue
                neighbour_seeds.setdefault(nbr_id, set()).add(seed_id)
                if nbr_id not in neighbour_props:
                    neighbour_props[nbr_id] = self._deserialize_node(row["nbr_props"])

            if node_name_filter_operator == "AND":
                seed_set = set(seeds)
                wanted = {
                    nid for nid, connected in neighbour_seeds.items() if connected == seed_set
                }
            else:
                wanted = set(neighbour_seeds)

            selected: dict[str, GraphNode] = dict(seeds)
            for nid in wanted:
                selected[nid] = (nid, neighbour_props[nid])

            selected_ids = list(selected)
            edge_res = await tx.execute(
                f"""
                MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
                WHERE a.id IN $ids AND b.id IN $ids
                RETURN a.id AS source, b.id AS target, type(r) AS type, properties(r) AS properties
                """,
                {"ids": selected_ids},
            )

        edges: list[EdgeData] = [
            (
                str(row["source"]),
                str(row["target"]),
                str(row["type"]),
                self._deserialize_edge(row["properties"]),
            )
            for row in edge_res.rows
        ]
        return list(selected.values()), edges

    async def get_neighborhood(
        self,
        node_ids: list[str],
        depth: int = 1,
        edge_types: list[str] | None = None,
    ) -> tuple[list[GraphNode], list[EdgeData]]:
        if not node_ids:
            return [], []
        store = await self._get_store(create=False)
        if store is None:
            return [], []

        seed_ids = [str(nid) for nid in node_ids]
        async with store.transaction() as tx:
            if depth > 0:
                if edge_types:
                    path_query = f"""
                    MATCH path = (seed:`{BASE_LABEL}`)-[*1..{int(depth)}]-(nbr:`{BASE_LABEL}`)
                    WHERE seed.id IN $node_ids
                      AND ALL(r IN relationships(path) WHERE type(r) IN $edge_types)
                    RETURN DISTINCT nbr.id AS nid
                    """
                    path_params: dict[str, Any] = {
                        "node_ids": seed_ids,
                        "edge_types": [str(t) for t in edge_types],
                    }
                else:
                    path_query = f"""
                    MATCH (seed:`{BASE_LABEL}`)-[*1..{int(depth)}]-(nbr:`{BASE_LABEL}`)
                    WHERE seed.id IN $node_ids
                    RETURN DISTINCT nbr.id AS nid
                    """
                    path_params = {"node_ids": seed_ids}

                nbr_res = await tx.execute(path_query, path_params)
                neighbor_ids = [str(row["nid"]) for row in nbr_res.rows if row.get("nid")]
                all_ids = list(dict.fromkeys(seed_ids + neighbor_ids))
            else:
                all_ids = list(dict.fromkeys(seed_ids))

            node_res = await tx.execute(
                f"""
                MATCH (n:`{BASE_LABEL}`)
                WHERE n.id IN $ids
                RETURN n.id AS id, properties(n) AS properties
                """,
                {"ids": all_ids},
            )
            nodes = [
                (str(row["id"]), self._deserialize_node(row["properties"])) for row in node_res.rows
            ]
            if not nodes:
                return [], []

            existing_ids = [nid for nid, _ in nodes]
            edge_res = await tx.execute(
                f"""
                MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
                WHERE a.id IN $ids AND b.id IN $ids
                RETURN a.id AS source, b.id AS target, type(r) AS type, properties(r) AS properties
                """,
                {"ids": existing_ids},
            )

        edges: list[EdgeData] = [
            (
                str(row["source"]),
                str(row["target"]),
                str(row["type"]),
                self._deserialize_edge(row["properties"]),
            )
            for row in edge_res.rows
        ]
        return nodes, edges

    async def get_disconnected_nodes(self) -> list[str]:
        store = await self._get_store(create=False)
        if store is None:
            return []
        result = await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}`)
            WHERE NOT EXISTS {{ MATCH (n)--(:`{BASE_LABEL}`) }}
            RETURN n.id AS id
            """
        )
        return [str(row["id"]) for row in result.rows if row.get("id") is not None]

    async def get_graph_metrics(self, include_optional: bool = False) -> dict[str, Any]:
        nodes, edges = await self.get_graph_data()
        num_nodes = len(nodes)
        num_edges = len(edges)
        mean_degree = (2 * num_edges) / num_nodes if num_nodes > 0 else 0
        edge_density = num_edges / (num_nodes * (num_nodes - 1)) if num_nodes > 1 else 0

        adjacency: dict[str, set[str]] = {str(node_id): set() for node_id, _ in nodes}
        for source_id, target_id, _rel, _props in edges:
            src, tgt = str(source_id), str(target_id)
            adjacency.setdefault(src, set()).add(tgt)
            adjacency.setdefault(tgt, set()).add(src)

        visited: set[str] = set()
        component_sizes: list[int] = []
        for start in adjacency:
            if start in visited:
                continue
            stack = [start]
            size = 0
            while stack:
                current = stack.pop()
                if current in visited:
                    continue
                visited.add(current)
                size += 1
                stack.extend(adjacency[current] - visited)
            component_sizes.append(size)

        metrics: dict[str, Any] = {
            "num_nodes": num_nodes,
            "num_edges": num_edges,
            "mean_degree": mean_degree,
            "edge_density": edge_density,
            "num_connected_components": len(component_sizes),
            "sizes_of_connected_components": component_sizes,
        }

        if not include_optional:
            metrics.update(
                {
                    "num_selfloops": -1,
                    "diameter": -1,
                    "avg_shortest_path_length": -1,
                    "avg_clustering": -1,
                }
            )
            return metrics

        num_selfloops = sum(1 for src, tgt, _r, _p in edges if str(src) == str(tgt))
        all_pairs: list[int] = []
        for start in adjacency:
            dist = {start: 0}
            queue = [start]
            head = 0
            while head < len(queue):
                current = queue[head]
                head += 1
                next_d = dist[current] + 1
                for nbr in adjacency[current]:
                    if nbr not in dist:
                        dist[nbr] = next_d
                        queue.append(nbr)
            all_pairs.extend(d for dst, d in dist.items() if dst != start)

        diameter = max(all_pairs) if all_pairs else -1
        avg_shortest_path_length = sum(all_pairs) / len(all_pairs) if all_pairs else -1

        clustering_values: list[float] = []
        for node_id, neighbors in adjacency.items():
            non_self = [nbr for nbr in neighbors if nbr != node_id]
            k = len(non_self)
            if k < 2:
                clustering_values.append(0.0)
                continue
            links = 0
            for i in range(k):
                for j in range(i + 1, k):
                    if non_self[j] in adjacency.get(non_self[i], set()):
                        links += 1
            clustering_values.append(links / (k * (k - 1) / 2))

        avg_clustering = (
            sum(clustering_values) / len(clustering_values) if clustering_values else 0.0
        )

        metrics.update(
            {
                "num_selfloops": num_selfloops,
                "diameter": diameter,
                "avg_shortest_path_length": avg_shortest_path_length,
                "avg_clustering": avg_clustering,
            }
        )
        return metrics

    async def get_entity_type_names(self, entity_ids: list[str]) -> dict[str, str]:
        if not entity_ids:
            return {}
        store = await self._get_store(create=False)
        if store is None:
            return {}
        result = await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}`)-[:is_a]->(t:`{BASE_LABEL}`)
            WHERE n.id IN $ids AND t.type = 'EntityType'
            RETURN n.id AS id, t.name AS name
            """,
            {"ids": [str(entity_id) for entity_id in entity_ids]},
        )
        return {str(row["id"]): str(row["name"]) for row in result.rows if row.get("name")}

    # ------------------------------------------------------------------
    # Feedback weights, truth state & triplet batching
    # ------------------------------------------------------------------

    @staticmethod
    def _non_empty_string_ids(ids: Any) -> list[str]:
        return [identity for identity in ids if isinstance(identity, str) and identity]

    async def get_node_feedback_weights(self, node_ids: list[str]) -> dict[str, float]:
        valid = self._non_empty_string_ids(node_ids)
        if not valid:
            return {}
        store = await self._get_store(create=False)
        if store is None:
            return {}
        result = await store.execute(
            f"""
            UNWIND $node_ids AS node_id
            MATCH (n:`{BASE_LABEL}` {{id: node_id}})
            RETURN n.id AS node_id, coalesce(n.feedback_weight, $default_weight) AS feedback_weight
            """,
            {"node_ids": valid, "default_weight": 0.5},
        )
        return {
            str(row["node_id"]): float(row["feedback_weight"])
            for row in result.rows
            if row.get("node_id") is not None
        }

    async def set_node_feedback_weights(
        self, node_feedback_weights: dict[str, float]
    ) -> dict[str, bool]:
        if not node_feedback_weights:
            return {}
        items = [
            {"node_id": nid, "feedback_weight": float(weight)}
            for nid, weight in node_feedback_weights.items()
            if isinstance(nid, str) and nid
        ]
        updated: set[str] = set()
        if items:
            store = await self._get_store(create=False)
            if store is not None:
                result = await store.execute(
                    f"""
                    UNWIND $items AS item
                    MATCH (n:`{BASE_LABEL}` {{id: item.node_id}})
                    SET n.feedback_weight = item.feedback_weight, n.updated_at = $now
                    RETURN n.id AS node_id
                    """,
                    {"items": items, "now": _now_ms()},
                )
                updated = {
                    str(row["node_id"]) for row in result.rows if row.get("node_id") is not None
                }
        return {nid: nid in updated for nid in node_feedback_weights}

    async def get_edge_feedback_weights(self, edge_object_ids: list[str]) -> dict[str, float]:
        valid = self._non_empty_string_ids(edge_object_ids)
        if not valid:
            return {}
        store = await self._get_store(create=False)
        if store is None:
            return {}
        result = await store.execute(
            f"""
            UNWIND $edge_object_ids AS edge_object_id
            MATCH (:`{BASE_LABEL}`)-[r]->(:`{BASE_LABEL}`)
            WHERE r.edge_object_id = edge_object_id
            RETURN r.edge_object_id AS edge_object_id,
                   coalesce(r.feedback_weight, $default_weight) AS feedback_weight
            """,
            {"edge_object_ids": valid, "default_weight": 0.5},
        )
        return {
            str(row["edge_object_id"]): float(row["feedback_weight"])
            for row in result.rows
            if row.get("edge_object_id") is not None
        }

    async def set_edge_feedback_weights(
        self, edge_feedback_weights: dict[str, float]
    ) -> dict[str, bool]:
        if not edge_feedback_weights:
            return {}
        items = [
            {"edge_object_id": eid, "feedback_weight": float(weight)}
            for eid, weight in edge_feedback_weights.items()
            if isinstance(eid, str) and eid
        ]
        updated: set[str] = set()
        if items:
            store = await self._get_store(create=False)
            if store is not None:
                result = await store.execute(
                    f"""
                    UNWIND $items AS item
                    MATCH (:`{BASE_LABEL}`)-[r]->(:`{BASE_LABEL}`)
                    WHERE r.edge_object_id = item.edge_object_id
                    SET r.feedback_weight = item.feedback_weight, r.updated_at = $now
                    RETURN r.edge_object_id AS edge_object_id
                    """,
                    {"items": items, "now": _now_ms()},
                )
                updated = {
                    str(row["edge_object_id"])
                    for row in result.rows
                    if row.get("edge_object_id") is not None
                }
        return {eid: eid in updated for eid in edge_feedback_weights}

    async def get_node_truth_state(self, node_ids: list[str]) -> dict[str, dict[str, Any]]:
        valid = self._non_empty_string_ids(node_ids)
        if not valid:
            return {}
        result: dict[str, dict[str, Any]] = {}
        for node in await self.get_nodes(valid):
            node_id = node.get("id")
            if not isinstance(node_id, str):
                continue
            alignment = node.get("truth_alignment", [])
            epoch = node.get("truth_epoch")
            try:
                truth_epoch = int(epoch) if epoch is not None else None
            except (TypeError, ValueError):
                truth_epoch = None
            result[node_id] = {
                "truth_alignment": list(alignment) if isinstance(alignment, (list, tuple)) else [],
                "truth_epoch": truth_epoch,
            }
        return result

    async def set_node_truth_state(
        self, node_truth_state: dict[str, dict[str, Any]]
    ) -> dict[str, bool]:
        if not node_truth_state:
            return {}
        items: list[dict[str, Any]] = []
        for nid, state in node_truth_state.items():
            if not isinstance(nid, str) or not nid:
                continue
            alignment = [str(item) for item in (state.get("truth_alignment") or [])]
            raw_epoch = state.get("truth_epoch")
            truth_epoch = int(raw_epoch) if raw_epoch is not None else None
            items.append(
                {
                    "node_id": nid,
                    "truth_alignment": alignment,
                    "truth_epoch": truth_epoch,
                }
            )
        updated: set[str] = set()
        if items:
            store = await self._get_store(create=False)
            if store is not None:
                result = await store.execute(
                    f"""
                    UNWIND $items AS item
                    MATCH (n:`{BASE_LABEL}` {{id: item.node_id}})
                    SET n.truth_alignment = item.truth_alignment,
                        n.truth_epoch = coalesce(item.truth_epoch, n.truth_epoch),
                        n.updated_at = $now
                    RETURN n.id AS node_id
                    """,
                    {"items": items, "now": _now_ms()},
                )
                updated = {
                    str(row["node_id"]) for row in result.rows if row.get("node_id") is not None
                }
        return {nid: nid in updated for nid in node_truth_state}

    async def get_triplets_batch(self, offset: int, limit: int) -> list[dict[str, Any]]:
        if offset < 0:
            raise ValueError(f"Offset must be non-negative, got {offset}")
        if limit < 0:
            raise ValueError(f"Limit must be non-negative, got {limit}")
        if limit == 0:
            return []
        store = await self._get_store(create=False)
        if store is None:
            return []
        result = await store.execute(
            f"""
            MATCH (start_node:`{BASE_LABEL}`)-[relationship]->(end_node:`{BASE_LABEL}`)
            RETURN properties(start_node) AS start_node,
                   type(relationship) AS relationship_name,
                   properties(relationship) AS relationship_properties,
                   properties(end_node) AS end_node
            ORDER BY start_node.id, end_node.id, type(relationship)
            SKIP $offset LIMIT $limit
            """,
            {"offset": int(offset), "limit": int(limit)},
        )
        triplets: list[dict[str, Any]] = []
        for row in result.rows:
            rel_props = self._deserialize_edge(row["relationship_properties"])
            rel_props.setdefault("relationship_name", str(row["relationship_name"]))
            triplets.append(
                {
                    "start_node": self._deserialize_node(row["start_node"]),
                    "relationship_properties": rel_props,
                    "end_node": self._deserialize_node(row["end_node"]),
                }
            )
        return triplets

    # ------------------------------------------------------------------
    # Graph provenance (Cognee 1.6.1 15-method contract)
    # ------------------------------------------------------------------

    @staticmethod
    def _edge_identity_row(edge: EdgeIdentity) -> dict[str, str]:
        return {
            "s": str(edge.source_id),
            "t": str(edge.target_id),
            "rel": str(edge.relationship_name),
        }

    @staticmethod
    def _indexed_fields_from_properties(properties: dict[str, Any]) -> list[str]:
        metadata = properties.get("metadata")
        if isinstance(metadata, str):
            try:
                metadata = json.loads(metadata)
            except (json.JSONDecodeError, TypeError):
                metadata = {}
        if isinstance(metadata, dict):
            return list(metadata.get("index_fields") or [])
        return []

    async def _read_node_provenance_tx(
        self, tx: Any, node_ids: list[str]
    ) -> dict[str, tuple[list[str], list[str]]]:
        result = await tx.execute(
            f"""
            MATCH (n:`{BASE_LABEL}`) WHERE n.id IN $ids
            RETURN n.id AS id,
                   coalesce(n.source_ref_keys, []) AS keys,
                   coalesce(n.source_run_refs, []) AS run_refs
            """,
            {"ids": [str(nid) for nid in node_ids]},
        )
        return {
            str(row["id"]): ([str(x) for x in row["keys"]], [str(x) for x in row["run_refs"]])
            for row in result.rows
        }

    async def _write_node_provenance_tx(self, tx: Any, batch: list[dict[str, Any]]) -> None:
        if not batch:
            return
        await tx.execute(
            f"""
            UNWIND $batch AS row
            MATCH (n:`{BASE_LABEL}`) WHERE n.id = row.id
            SET n.source_ref_keys = row.refs,
                n.source_dataset_ids = row.datasets,
                n.source_run_ids = row.runs,
                n.source_run_refs = row.run_refs
            """,
            {"batch": batch},
        )

    async def _read_edge_provenance_tx(
        self, tx: Any, edges: list[EdgeIdentity]
    ) -> dict[EdgeIdentity, tuple[list[str], list[str]]]:
        edge_params = [self._edge_identity_row(edge) for edge in edges]
        result = await tx.execute(
            f"""
            UNWIND $edges AS e
            MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
            WHERE a.id = e.s AND b.id = e.t AND type(r) = e.rel
            RETURN a.id AS s, b.id AS t, type(r) AS rel,
                   coalesce(r.source_ref_keys, []) AS keys,
                   coalesce(r.source_run_refs, []) AS run_refs
            """,
            {"edges": edge_params},
        )
        out: dict[EdgeIdentity, tuple[list[str], list[str]]] = {}
        for row in result.rows:
            edge = EdgeIdentity(
                source_id=str(row["s"]),
                target_id=str(row["t"]),
                relationship_name=str(row["rel"]),
            )
            out[edge] = ([str(x) for x in row["keys"]], [str(x) for x in row["run_refs"]])
        return out

    async def _write_edge_provenance_tx(self, tx: Any, batch: list[dict[str, Any]]) -> None:
        if not batch:
            return
        await tx.execute(
            f"""
            UNWIND $batch AS row
            MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
            WHERE a.id = row.s AND b.id = row.t AND type(r) = row.rel
            SET r.source_ref_keys = row.refs,
                r.source_dataset_ids = row.datasets,
                r.source_run_ids = row.runs,
                r.source_run_refs = row.run_refs
            """,
            {"batch": batch},
        )

    async def attach_node_source_refs(
        self,
        node_ids: list[str],
        source_ref_keys: list[str],
        pipeline_run_id: str | None = None,
    ) -> None:
        if not node_ids or not source_ref_keys:
            return
        add_keys = [str(k) for k in source_ref_keys]
        for key in add_keys:
            get_dataset_id_from_source_ref_key(key)
        if pipeline_run_id is not None:
            coerce_run_uuid(pipeline_run_id)

        store = await self._get_store(create=False)
        if store is None:
            return
        unique_ids = list(dict.fromkeys(str(nid) for nid in node_ids))
        async with store.transaction() as tx:
            current = await self._read_node_provenance_tx(tx, unique_ids)
            batch = []
            for nid, (keys, run_refs) in current.items():
                cols = provenance_after_attach(keys, run_refs, add_keys, pipeline_run_id)
                batch.append(
                    {
                        "id": nid,
                        "refs": cols.source_ref_keys,
                        "datasets": cols.source_dataset_ids,
                        "runs": cols.source_run_ids,
                        "run_refs": cols.source_run_refs,
                    }
                )
            await self._write_node_provenance_tx(tx, batch)

    async def attach_edge_source_refs(
        self,
        edges: list[EdgeIdentity],
        source_ref_keys: list[str],
        pipeline_run_id: str | None = None,
    ) -> None:
        if not edges or not source_ref_keys:
            return
        add_keys = [str(k) for k in source_ref_keys]
        for key in add_keys:
            get_dataset_id_from_source_ref_key(key)
        if pipeline_run_id is not None:
            coerce_run_uuid(pipeline_run_id)

        store = await self._get_store(create=False)
        if store is None:
            return
        unique_edges = list(dict.fromkeys(edges))
        async with store.transaction() as tx:
            current = await self._read_edge_provenance_tx(tx, unique_edges)
            batch = []
            for edge, (keys, run_refs) in current.items():
                cols = provenance_after_attach(keys, run_refs, add_keys, pipeline_run_id)
                batch.append(
                    {
                        **self._edge_identity_row(edge),
                        "refs": cols.source_ref_keys,
                        "datasets": cols.source_dataset_ids,
                        "runs": cols.source_run_ids,
                        "run_refs": cols.source_run_refs,
                    }
                )
            await self._write_edge_provenance_tx(tx, batch)

    async def remove_node_source_refs(
        self,
        node_ids: list[str],
        source_ref_keys: list[str],
    ) -> None:
        if not node_ids or not source_ref_keys:
            return
        store = await self._get_store(create=False)
        if store is None:
            return
        remove_keys = [str(k) for k in source_ref_keys]
        unique_ids = list(dict.fromkeys(str(nid) for nid in node_ids))
        async with store.transaction() as tx:
            current = await self._read_node_provenance_tx(tx, unique_ids)
            batch = []
            for nid, (keys, run_refs) in current.items():
                cols = provenance_after_remove(keys, run_refs, remove_keys)
                batch.append(
                    {
                        "id": nid,
                        "refs": cols.source_ref_keys,
                        "datasets": cols.source_dataset_ids,
                        "runs": cols.source_run_ids,
                        "run_refs": cols.source_run_refs,
                    }
                )
            await self._write_node_provenance_tx(tx, batch)

    async def remove_edge_source_refs(
        self,
        edges: list[EdgeIdentity],
        source_ref_keys: list[str],
    ) -> None:
        if not edges or not source_ref_keys:
            return
        store = await self._get_store(create=False)
        if store is None:
            return
        remove_keys = [str(k) for k in source_ref_keys]
        unique_edges = list(dict.fromkeys(edges))
        async with store.transaction() as tx:
            current = await self._read_edge_provenance_tx(tx, unique_edges)
            batch = []
            for edge, (keys, run_refs) in current.items():
                cols = provenance_after_remove(keys, run_refs, remove_keys)
                batch.append(
                    {
                        **self._edge_identity_row(edge),
                        "refs": cols.source_ref_keys,
                        "datasets": cols.source_dataset_ids,
                        "runs": cols.source_run_ids,
                        "run_refs": cols.source_run_refs,
                    }
                )
            await self._write_edge_provenance_tx(tx, batch)

    async def delete_edge_triples(self, edges: list[EdgeIdentity]) -> None:
        if not edges:
            return
        store = await self._get_store(create=False)
        if store is None:
            return
        edge_params = [self._edge_identity_row(edge) for edge in dict.fromkeys(edges)]
        await store.execute(
            f"""
            UNWIND $edges AS e
            MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
            WHERE a.id = e.s AND b.id = e.t AND type(r) = e.rel
            DELETE r
            """,
            {"edges": edge_params},
        )

    async def get_node_delete_data(self, node_ids: list[str]) -> dict[str, NodeDeleteData]:
        if not node_ids:
            return {}
        store = await self._get_store(create=False)
        if store is None:
            return {}
        result = await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}`) WHERE n.id IN $ids
            RETURN n.id AS id, properties(n) AS properties,
                   coalesce(n.source_ref_keys, []) AS srk,
                   coalesce(n.source_dataset_ids, []) AS sdi,
                   coalesce(n.source_run_ids, []) AS sri,
                   coalesce(n.source_run_refs, []) AS srr
            """,
            {"ids": [str(nid) for nid in node_ids]},
        )
        out: dict[str, NodeDeleteData] = {}
        for row in result.rows:
            raw_props = row["properties"] or {}
            node_id = str(row["id"])
            out[node_id] = NodeDeleteData(
                node_id=node_id,
                node_type=str(raw_props.get("type") or ""),
                indexed_fields=self._indexed_fields_from_properties(raw_props),
                node_properties=self._deserialize_node(raw_props),
                source_ref_keys=[str(x) for x in row["srk"]],
                source_dataset_ids=[str(x) for x in row["sdi"]],
                source_run_ids=[str(x) for x in row["sri"]],
                source_run_refs=[str(x) for x in row["srr"]],
            )
        return out

    async def get_edge_delete_data(
        self, edges: list[EdgeIdentity]
    ) -> dict[EdgeIdentity, EdgeDeleteData]:
        if not edges:
            return {}
        store = await self._get_store(create=False)
        if store is None:
            return {}

        from cognee.modules.graph.utils.prepare_edges_for_storage import get_edge_retrieval_text

        edge_params = [self._edge_identity_row(edge) for edge in dict.fromkeys(edges)]
        result = await store.execute(
            f"""
            UNWIND $edges AS e
            MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
            WHERE a.id = e.s AND b.id = e.t AND type(r) = e.rel
            RETURN a.id AS s, b.id AS t, type(r) AS rel, properties(r) AS properties,
                   coalesce(r.source_ref_keys, []) AS srk,
                   coalesce(r.source_dataset_ids, []) AS sdi,
                   coalesce(r.source_run_ids, []) AS sri,
                   coalesce(r.source_run_refs, []) AS srr
            """,
            {"edges": edge_params},
        )
        out: dict[EdgeIdentity, EdgeDeleteData] = {}
        for row in result.rows:
            edge = EdgeIdentity(
                source_id=str(row["s"]),
                target_id=str(row["t"]),
                relationship_name=str(row["rel"]),
            )
            props = self._deserialize_edge(row["properties"])
            edge_text = get_edge_retrieval_text(props.get("edge_text"), edge.relationship_name)
            out[edge] = EdgeDeleteData(
                edge=edge,
                edge_text=edge_text,
                edge_properties=props,
                source_ref_keys=[str(x) for x in row["srk"]],
                source_dataset_ids=[str(x) for x in row["sdi"]],
                source_run_ids=[str(x) for x in row["sri"]],
                source_run_refs=[str(x) for x in row["srr"]],
            )
        return out

    async def find_nodes_by_source_ref(self, source_ref_key: str) -> list[str]:
        store = await self._get_store(create=False)
        if store is None:
            return []
        result = await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}`)
            WHERE $token IN coalesce(n.source_ref_keys, [])
            RETURN n.id AS id
            """,
            {"token": str(source_ref_key)},
        )
        return [str(row["id"]) for row in result.rows]

    async def find_edges_by_source_ref(self, source_ref_key: str) -> list[EdgeIdentity]:
        store = await self._get_store(create=False)
        if store is None:
            return []
        result = await store.execute(
            f"""
            MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
            WHERE $token IN coalesce(r.source_ref_keys, [])
            RETURN a.id AS s, b.id AS t, type(r) AS rel
            """,
            {"token": str(source_ref_key)},
        )
        return [
            EdgeIdentity(
                source_id=str(row["s"]),
                target_id=str(row["t"]),
                relationship_name=str(row["rel"]),
            )
            for row in result.rows
        ]

    async def find_node_source_refs_by_dataset(self, dataset_id: str) -> dict[str, list[str]]:
        store = await self._get_store(create=False)
        if store is None:
            return {}
        result = await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}`)
            WHERE $token IN coalesce(n.source_dataset_ids, [])
            RETURN n.id AS id, coalesce(n.source_ref_keys, []) AS keys
            """,
            {"token": str(dataset_id)},
        )
        out: dict[str, list[str]] = {}
        for row in result.rows:
            owned = [
                str(key)
                for key in row["keys"]
                if str(get_dataset_id_from_source_ref_key(str(key))) == str(dataset_id)
            ]
            if owned:
                out[str(row["id"])] = owned
        return out

    async def find_edge_source_refs_by_dataset(
        self, dataset_id: str
    ) -> dict[EdgeIdentity, list[str]]:
        store = await self._get_store(create=False)
        if store is None:
            return {}
        result = await store.execute(
            f"""
            MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
            WHERE $token IN coalesce(r.source_dataset_ids, [])
            RETURN a.id AS s, b.id AS t, type(r) AS rel, coalesce(r.source_ref_keys, []) AS keys
            """,
            {"token": str(dataset_id)},
        )
        out: dict[EdgeIdentity, list[str]] = {}
        for row in result.rows:
            owned = [
                str(key)
                for key in row["keys"]
                if str(get_dataset_id_from_source_ref_key(str(key))) == str(dataset_id)
            ]
            if owned:
                edge = EdgeIdentity(
                    source_id=str(row["s"]),
                    target_id=str(row["t"]),
                    relationship_name=str(row["rel"]),
                )
                out[edge] = owned
        return out

    async def find_node_source_refs_by_pipeline_run(
        self, pipeline_run_id: str
    ) -> dict[str, list[str]]:
        store = await self._get_store(create=False)
        if store is None:
            return {}
        result = await store.execute(
            f"""
            MATCH (n:`{BASE_LABEL}`)
            WHERE $token IN coalesce(n.source_run_ids, [])
            RETURN n.id AS id, coalesce(n.source_run_refs, []) AS run_refs
            """,
            {"token": str(pipeline_run_id)},
        )
        out: dict[str, list[str]] = {}
        for row in result.rows:
            contributed = [
                get_source_ref_key_from_source_run_ref(str(ref))
                for ref in row["run_refs"]
                if str(get_pipeline_run_id_from_source_run_ref(str(ref))) == str(pipeline_run_id)
            ]
            if contributed:
                out[str(row["id"])] = contributed
        return out

    async def find_edge_source_refs_by_pipeline_run(
        self, pipeline_run_id: str
    ) -> dict[EdgeIdentity, list[str]]:
        store = await self._get_store(create=False)
        if store is None:
            return {}
        result = await store.execute(
            f"""
            MATCH (a:`{BASE_LABEL}`)-[r]->(b:`{BASE_LABEL}`)
            WHERE $token IN coalesce(r.source_run_ids, [])
            RETURN a.id AS s, b.id AS t, type(r) AS rel,
                   coalesce(r.source_run_refs, []) AS run_refs
            """,
            {"token": str(pipeline_run_id)},
        )
        out: dict[EdgeIdentity, list[str]] = {}
        for row in result.rows:
            contributed = [
                get_source_ref_key_from_source_run_ref(str(ref))
                for ref in row["run_refs"]
                if str(get_pipeline_run_id_from_source_run_ref(str(ref))) == str(pipeline_run_id)
            ]
            if contributed:
                edge = EdgeIdentity(
                    source_id=str(row["s"]),
                    target_id=str(row["t"]),
                    relationship_name=str(row["rel"]),
                )
                out[edge] = contributed
        return out

    async def set_graph_metadata(self, metadata: dict[str, str]) -> None:
        if not metadata:
            return
        store = await self._get_store(create=True)
        assert store is not None
        rows = [{"k": str(key), "v": str(value)} for key, value in metadata.items()]
        await store.execute(
            """
            UNWIND $rows AS row
            MERGE (m:GraphMetadata {key: row.k})
            SET m.value = row.v
            """,
            {"rows": rows},
        )

    async def get_graph_metadata(self) -> dict[str, str]:
        store = await self._get_store(create=False)
        if store is None:
            return {}
        result = await store.execute(
            "MATCH (m:GraphMetadata) RETURN m.key AS key, m.value AS value"
        )
        return {str(row["key"]): str(row["value"]) for row in result.rows}
