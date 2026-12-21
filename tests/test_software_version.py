"""The converter records the versions of the software that produced the stats.

Each software is a prov:SoftwareAgent with rdfs:label, schema:name and
schema:softwareVersion, the pattern PyNIDM 5 writes and queries
(sparql_get_export_provenance). The nidm:ANTS agent carries --ants-version
and every --software-version NAME=VERSION is an agent of its own. Without the
options the converter writes no version at all rather than a guess.
"""
import pytest
from rdflib import Graph, Literal, RDF, URIRef, XSD

from ants_seg_to_nidm._pynidm import Constants
from conftest import run_main

SOFTWARE_VERSION = URIRef("https://schema.org/softwareVersion")
SCHEMA_NAME = URIRef("https://schema.org/name")
HTTP_SCHEMA = "http://schema.org/"
RDFS_LABEL = URIRef("http://www.w3.org/2000/01/rdf-schema#label")
ANTS = URIRef(Constants.ANTS)
NEURO_SOFT = URIRef(str(Constants.NIDM_NEUROIMAGING_ANALYSIS_SOFTWARE))
SOFTWARE_AGENT = URIRef("http://www.w3.org/ns/prov#SoftwareAgent")
QUALIFIED = URIRef("http://www.w3.org/ns/prov#qualifiedAssociation")
PROV_AGENT = URIRef("http://www.w3.org/ns/prov#agent")
HAD_ROLE = URIRef("http://www.w3.org/ns/prov#hadRole")
WAS_ASSOCIATED_WITH = URIRef("http://www.w3.org/ns/prov#wasAssociatedWith")
NIDM_SOFTWARE_VERSION_0122 = URIRef("http://purl.org/nidash/nidm#NIDM_0000122")


def _convert(monkeypatch, tmp_path, stats_files, *extra, nidm_in=None):
    out = tmp_path / "out" / "nidm.ttl"
    argv = ["-f", stats_files, "-subjid", "sub-0050002", "-o", str(out), *extra]
    if nidm_in is not None:
        argv += ["--nidm", str(nidm_in), "--forcenidm"]
    assert run_main(monkeypatch, argv) == 0
    graph = Graph()
    graph.parse(str(out), format="turtle")
    return graph


def _ants_agents(graph):
    return list(graph.subjects(NEURO_SOFT, ANTS))


def _agents_named(graph, name):
    return [a for a in graph.subjects(SCHEMA_NAME, None)
            if (a, SCHEMA_NAME, Literal(name)) in graph]


def _versions(graph, agent):
    return sorted(str(o) for o in graph.objects(agent, SOFTWARE_VERSION))


def test_versions_are_recorded_on_the_software_agents(monkeypatch, tmp_path, stats_files):
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", "2.5.4",
                     "--software-version", "ANTsPy=0.6.1",
                     "--software-version", "FireANTs=1.5.0",
                     "--software-version", "ants-nidm_bidsapp=0.2.3")

    (ants_agent,) = _ants_agents(graph)
    assert _versions(graph, ants_agent) == ["2.5.4"]
    assert (ants_agent, RDFS_LABEL, Literal("ANTs")) in graph
    agents = {ants_agent}
    for name, version in [("ANTsPy", "0.6.1"), ("FireANTs", "1.5.0"),
                          ("ants-nidm_bidsapp", "0.2.3")]:
        (agent,) = _agents_named(graph, name)
        assert (agent, RDF.type, SOFTWARE_AGENT) in graph
        assert (agent, RDFS_LABEL, Literal(name)) in graph
        assert _versions(graph, agent) == [version]
        agents.add(agent)
    activity = next(graph.subjects(QUALIFIED, None))
    assert agents <= set(graph.objects(activity, WAS_ASSOCIATED_WITH))
    # nidm:NIDM_0000122 is not written; PyNIDM 5 reads schema:softwareVersion
    assert list(graph.subject_objects(NIDM_SOFTWARE_VERSION_0122)) == []


def test_only_the_ants_agent_carries_the_analysis_software_role(monkeypatch, tmp_path, stats_files):
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", "2.5.4",
                     "--software-version", "ANTsPy=0.6.1",
                     "--software-version", "ants-nidm_bidsapp=0.2.3")
    activity = next(graph.subjects(QUALIFIED, None))
    with_role = [graph.value(b, PROV_AGENT) for b in graph.objects(activity, QUALIFIED)
                 if (b, HAD_ROLE, NEURO_SOFT) in graph]
    (ants_agent,) = _ants_agents(graph)
    assert with_role == [ants_agent]


def test_pynidm5_export_provenance_pattern_finds_the_versions(monkeypatch, tmp_path, stats_files):
    """PyNIDM 5's sparql_get_export_provenance, without the startedAtTime
    clause: the stats activity has no recorded start time and none is invented."""
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", "2.5.4",
                     "--software-version", "FireANTs=1.5.0")
    rows = graph.query("""
        PREFIX prov: <http://www.w3.org/ns/prov#>
        PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
        PREFIX schema: <https://schema.org/>
        SELECT ?label ?software ?version WHERE {
          ?entity prov:wasGeneratedBy ?activity .
          ?activity prov:wasAssociatedWith ?agent ; rdfs:label ?label .
          ?agent rdf:type prov:SoftwareAgent ;
                 rdfs:label ?software ; schema:softwareVersion ?version .
        }""")
    assert {(str(r.software), str(r.version)) for r in rows} == {
        ("ANTs", "2.5.4"), ("FireANTs", "1.5.0")}
    derivative = graph.query("""
        PREFIX prov: <http://www.w3.org/ns/prov#>
        PREFIX schema: <https://schema.org/>
        SELECT ?software ?version WHERE {
          ?act prov:qualifiedAssociation ?assoc . ?assoc prov:agent ?agent .
          ?agent rdf:type prov:SoftwareAgent ; schema:name ?software .
          OPTIONAL { ?agent schema:softwareVersion ?version }
        }""")
    assert ("ANTs", "2.5.4") in {(str(r.software), str(r.version)) for r in derivative}


def test_no_version_is_written_when_none_is_given(monkeypatch, tmp_path, stats_files):
    graph = _convert(monkeypatch, tmp_path, stats_files)

    assert len(_ants_agents(graph)) == 1
    assert list(graph.subject_objects(SOFTWARE_VERSION)) == []


def test_only_the_given_version_is_written(monkeypatch, tmp_path, stats_files):
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", "2.5.4")

    assert [str(o) for o in graph.objects(None, SOFTWARE_VERSION)] == ["2.5.4"]


@pytest.mark.parametrize("bad", ["", "   ", "unknown", "Unknown", "0.14.1\nx", "1\r2"])
def test_degenerate_versions_are_ignored_with_a_warning(monkeypatch, tmp_path, stats_files, bad):
    with pytest.warns(UserWarning, match="not a version string"):
        graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", bad,
                         "--software-version", f"ANTsPy={bad}")

    assert list(graph.subject_objects(SOFTWARE_VERSION)) == []
    assert _agents_named(graph, "ANTsPy") == []


def test_surrounding_whitespace_is_stripped(monkeypatch, tmp_path, stats_files):
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", " 2.5.4 \n",
                     "--software-version", "ANTsPy= 0.6.1 ")

    assert sorted(str(o) for o in graph.objects(None, SOFTWARE_VERSION)) == ["0.6.1", "2.5.4"]


def test_a_malformed_software_version_is_a_usage_error(monkeypatch, tmp_path, stats_files, capsys):
    code = run_main(monkeypatch, ["-f", stats_files, "-subjid", "sub-1",
                                  "-o", str(tmp_path / "o" / "n.ttl"),
                                  "--software-version", "ANTsPy"])
    assert code == 2
    assert "expected NAME=VERSION, got 'ANTsPy'" in capsys.readouterr().err


def _input_with_agents(tmp_path, version, plain=False, schema=None):
    graph = Graph()
    ants = URIRef("http://iri.nidash.org/old-ants-agent")
    app = URIRef("http://iri.nidash.org/old-app-agent")
    graph.add((ants, RDF.type, SOFTWARE_AGENT))
    graph.add((ants, NEURO_SOFT, ANTS))
    graph.add((app, RDF.type, SOFTWARE_AGENT))
    name_p, version_p = ((SCHEMA_NAME, SOFTWARE_VERSION) if schema is None else
                         (URIRef(schema + "name"), URIRef(schema + "softwareVersion")))
    graph.add((app, name_p, Literal("ants-nidm_bidsapp")))
    if version:
        literal = Literal(version) if plain else Literal(version, datatype=XSD.string)
        graph.add((ants, version_p, literal))
        graph.add((app, version_p, literal))
    path = tmp_path / "input.ttl"
    graph.serialize(destination=str(path), format="turtle")
    return path, ants, app


def test_existing_agents_with_another_version_are_not_given_a_second_version(
        monkeypatch, tmp_path, stats_files):
    nidm_in, old_ants, old_app = _input_with_agents(tmp_path, "0.5.0")
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", "2.5.4",
                     "--software-version", "ants-nidm_bidsapp=0.2.3", nidm_in=nidm_in)

    assert _versions(graph, old_ants) == ["0.5.0"]
    assert _versions(graph, old_app) == ["0.5.0"]
    (new_ants,) = [a for a in _ants_agents(graph) if a != old_ants]
    assert _versions(graph, new_ants) == ["2.5.4"]
    (new_app,) = [a for a in _agents_named(graph, "ants-nidm_bidsapp") if a != old_app]
    assert _versions(graph, new_app) == ["0.2.3"]


@pytest.mark.parametrize("plain", [False, True])
def test_existing_agents_with_the_same_version_are_reused(monkeypatch, tmp_path, stats_files, plain):
    nidm_in, old_ants, old_app = _input_with_agents(tmp_path, "0.6.1", plain=plain)
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", "0.6.1",
                     "--software-version", "ants-nidm_bidsapp=0.6.1", nidm_in=nidm_in)

    assert _ants_agents(graph) == [old_ants]
    assert _agents_named(graph, "ants-nidm_bidsapp") == [old_app]
    assert _versions(graph, old_ants) == ["0.6.1"]


def test_an_unversioned_existing_agent_is_left_unversioned(monkeypatch, tmp_path, stats_files):
    nidm_in, old_ants, old_app = _input_with_agents(tmp_path, None)
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", "2.5.4",
                     "--software-version", "ants-nidm_bidsapp=0.2.3", nidm_in=nidm_in)

    assert _versions(graph, old_ants) == [] and _versions(graph, old_app) == []
    (new_ants,) = [a for a in _ants_agents(graph) if a != old_ants]
    assert _versions(graph, new_ants) == ["2.5.4"]
    assert [a for a in _agents_named(graph, "ants-nidm_bidsapp") if a != old_app]


def test_nothing_is_written_under_http_schema(monkeypatch, tmp_path, stats_files):
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", "2.5.4",
                     "--software-version", "FireANTs=1.5.0")
    assert not [t for t in graph if any(str(x).startswith(HTTP_SCHEMA) for x in t)]


@pytest.mark.parametrize("schema", [None, HTTP_SCHEMA])
def test_an_unknown_ants_version_does_not_reuse_a_versioned_agent(
        monkeypatch, tmp_path, stats_files, schema):
    # without --ants-version the run must not be attributed to the 2.3.1 agent
    # an earlier run wrote
    nidm_in, old_ants, _ = _input_with_agents(tmp_path, "2.3.1", schema=schema)
    graph = _convert(monkeypatch, tmp_path, stats_files, nidm_in=nidm_in)
    (new_ants,) = [a for a in _ants_agents(graph) if a != old_ants]
    assert _versions(graph, new_ants) == []
    assert not list(graph.subjects(WAS_ASSOCIATED_WITH, old_ants))
    assert not list(graph.subjects(PROV_AGENT, old_ants))


def test_an_unknown_ants_version_reuses_an_unversioned_agent(monkeypatch, tmp_path, stats_files):
    nidm_in, old_ants, _ = _input_with_agents(tmp_path, None)
    graph = _convert(monkeypatch, tmp_path, stats_files, nidm_in=nidm_in)
    assert _ants_agents(graph) == [old_ants]
    assert _versions(graph, old_ants) == []


def test_agents_written_under_http_schema_are_reused_for_the_same_version(
        monkeypatch, tmp_path, stats_files):
    nidm_in, old_ants, old_app = _input_with_agents(tmp_path, "0.6.1", schema=HTTP_SCHEMA)
    graph = _convert(monkeypatch, tmp_path, stats_files, "--ants-version", "0.6.1",
                     "--software-version", "ants-nidm_bidsapp=0.6.1", nidm_in=nidm_in)
    assert _ants_agents(graph) == [old_ants]
    assert _agents_named(graph, "ants-nidm_bidsapp") == [old_app]
    assert _versions(graph, old_ants) == ["0.6.1"]
