"""
data_lineage.py — Column-level data lineage graph across source systems.

Builds a directed acyclic graph (DAG) tracking how data flows from
50+ source systems through staging, transformation, and mart layers.
Used for impact analysis, GDPR data mapping, and data trust scoring.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set

import networkx as nx


@dataclass
class LineageNode:
    """Represents a column in the lineage graph."""
    node_id: str           # "{system}.{table}.{column}"
    system: str
    table_name: str
    column_name: str
    pii_tagged: bool = False
    gdpr_scope: bool = False
    data_type: Optional[str] = None


@dataclass
class LineageEdge:
    """Represents a transformation between two columns."""
    source_id: str
    target_id: str
    transformation: str    # "copy" | "mask" | "aggregate" | "derive" | "join"
    sql_expression: Optional[str] = None


class DataLineageGraph:
    """
    Column-level lineage graph for tracking data flows across source systems.

    Enables:
    - Impact analysis: find all downstream columns affected by a source change
    - GDPR mapping: trace all PII columns through the pipeline
    - Data trust scoring: validate that masking is applied before mart layer
    - Audit reporting: generate full provenance for compliance audits

    Example:
        graph = DataLineageGraph()
        graph.add_node(LineageNode("kafka.events.user_email", "kafka", "events", "user_email", pii_tagged=True))
        graph.add_node(LineageNode("staging.stg_events.user_email_masked", "staging", "stg_events", "user_email_masked"))
        graph.add_edge(LineageEdge("kafka.events.user_email", "staging.stg_events.user_email_masked", "mask"))
        masked = graph.pii_masked_before_mart("kafka.events.user_email")
    """

    def __init__(self) -> None:
        self._graph: nx.DiGraph = nx.DiGraph()
        self._nodes: Dict[str, LineageNode] = {}

    def add_node(self, node: LineageNode) -> None:
        self._nodes[node.node_id] = node
        self._graph.add_node(
            node.node_id,
            system=node.system,
            table=node.table_name,
            column=node.column_name,
            pii_tagged=node.pii_tagged,
            gdpr_scope=node.gdpr_scope,
        )

    def add_edge(self, edge: LineageEdge) -> None:
        if edge.source_id not in self._nodes:
            raise ValueError(f"Source node not found: {edge.source_id}")
        if edge.target_id not in self._nodes:
            raise ValueError(f"Target node not found: {edge.target_id}")
        self._graph.add_edge(
            edge.source_id,
            edge.target_id,
            transformation=edge.transformation,
            sql_expression=edge.sql_expression,
        )

    def upstream(self, node_id: str) -> List[str]:
        """All ancestors of a node (what feeds into it)."""
        return list(nx.ancestors(self._graph, node_id))

    def downstream(self, node_id: str) -> List[str]:
        """All descendants of a node (what it feeds into)."""
        return list(nx.descendants(self._graph, node_id))

    def pii_nodes(self) -> List[LineageNode]:
        return [n for n in self._nodes.values() if n.pii_tagged]

    def gdpr_scope_nodes(self) -> List[LineageNode]:
        return [n for n in self._nodes.values() if n.gdpr_scope]

    def pii_masked_before_mart(self, pii_node_id: str) -> bool:
        """
        Returns True if a masking transformation is applied to the PII column
        before it reaches any mart-layer node.
        """
        for target in self.downstream(pii_node_id):
            target_node = self._nodes.get(target)
            if not target_node:
                continue
            if target_node.system == "mart":
                # Check the edge transformation
                path = nx.shortest_path(self._graph, pii_node_id, target)
                for i in range(len(path) - 1):
                    edge_data = self._graph.edges[path[i], path[i + 1]]
                    if edge_data.get("transformation") == "mask":
                        return True
                return False
        return True  # No mart nodes downstream — not a concern

    def impact_analysis(self, source_node_id: str) -> Dict[str, List[str]]:
        """Find all columns impacted by a change to the source node."""
        downstream = self.downstream(source_node_id)
        by_system: Dict[str, List[str]] = {}
        for nid in downstream:
            node = self._nodes.get(nid)
            if node:
                by_system.setdefault(node.system, []).append(nid)
        return by_system

    def lineage_report(self) -> Dict[str, object]:
        return {
            "total_nodes": len(self._nodes),
            "total_edges": self._graph.number_of_edges(),
            "pii_columns": len(self.pii_nodes()),
            "gdpr_scope_columns": len(self.gdpr_scope_nodes()),
            "systems": list({n.system for n in self._nodes.values()}),
            "is_dag": nx.is_directed_acyclic_graph(self._graph),
        }
