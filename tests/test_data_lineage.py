"""Tests for DataLineageGraph — column-level lineage tracking."""
import pytest
from data_governance.data_lineage import DataLineageGraph, LineageNode, LineageEdge


@pytest.fixture
def graph():
    g = DataLineageGraph()
    # kafka.events.user_email → staging.stg_events.user_email_masked (mask)
    g.add_node(LineageNode(
        "kafka.events.user_email", "kafka", "events", "user_email",
        pii_tagged=True, gdpr_scope=True
    ))
    g.add_node(LineageNode(
        "staging.stg_events.user_email_masked", "staging", "stg_events", "user_email_masked"
    ))
    g.add_node(LineageNode(
        "mart.fact_events.user_email_masked", "mart", "fact_events", "user_email_masked"
    ))
    g.add_edge(LineageEdge(
        "kafka.events.user_email",
        "staging.stg_events.user_email_masked",
        transformation="mask",
    ))
    g.add_edge(LineageEdge(
        "staging.stg_events.user_email_masked",
        "mart.fact_events.user_email_masked",
        transformation="copy",
    ))
    return g


def test_pii_nodes_detected(graph):
    pii = graph.pii_nodes()
    assert len(pii) == 1
    assert pii[0].node_id == "kafka.events.user_email"


def test_gdpr_scope_nodes(graph):
    gdpr = graph.gdpr_scope_nodes()
    assert any(n.node_id == "kafka.events.user_email" for n in gdpr)


def test_downstream_reaches_mart(graph):
    ds = graph.downstream("kafka.events.user_email")
    assert "mart.fact_events.user_email_masked" in ds


def test_upstream_of_mart_includes_kafka(graph):
    us = graph.upstream("mart.fact_events.user_email_masked")
    assert "kafka.events.user_email" in us


def test_pii_masked_before_mart_passes(graph):
    assert graph.pii_masked_before_mart("kafka.events.user_email") is True


def test_pii_not_masked_fails():
    g = DataLineageGraph()
    g.add_node(LineageNode("kafka.events.email", "kafka", "events", "email", pii_tagged=True))
    g.add_node(LineageNode("mart.facts.email", "mart", "facts", "email"))
    g.add_edge(LineageEdge("kafka.events.email", "mart.facts.email", transformation="copy"))
    assert g.pii_masked_before_mart("kafka.events.email") is False


def test_impact_analysis_groups_by_system(graph):
    impact = graph.impact_analysis("kafka.events.user_email")
    assert "staging" in impact
    assert "mart" in impact


def test_lineage_report_is_dag(graph):
    report = graph.lineage_report()
    assert report["is_dag"] is True
    assert report["total_nodes"] == 3
    assert report["total_edges"] == 2
    assert report["pii_columns"] == 1


def test_add_edge_missing_source_raises():
    g = DataLineageGraph()
    g.add_node(LineageNode("target", "mart", "t", "col"))
    with pytest.raises(ValueError, match="Source node not found"):
        g.add_edge(LineageEdge("nonexistent", "target", "copy"))


def test_add_edge_missing_target_raises():
    g = DataLineageGraph()
    g.add_node(LineageNode("source", "kafka", "s", "col"))
    with pytest.raises(ValueError, match="Target node not found"):
        g.add_edge(LineageEdge("source", "nonexistent", "copy"))
