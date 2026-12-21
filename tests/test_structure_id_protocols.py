"""Per-protocol structure ids in the shared CDE vocabulary (issue #40).

``ants_cde.ttl`` is one vocabulary shared by every label protocol, but its
``ants:structure_id`` holds the FreeSurfer aseg id whichever protocol produced
the statistics. Under ``--label-protocol neuromorphometrics`` the segmentation
numbers the same structures differently (Brain-Stem 35 against 16,
Left-Hippocampus 48 against 17), so a reader joining the segmentation's label
ids to the NIDM on that property gets the wrong structure, with nothing
raising.

The CDE now carries one id per protocol beside the bare one, and the subject's
own ``nidm.ttl`` says which protocol produced its statistics and therefore
which of those properties is authoritative for that run.
"""
import pytest
from rdflib import Literal, RDF, URIRef

from ants_seg_to_nidm._pynidm import Constants
from ants_seg_to_nidm.antsutils import (
    FREESURFER,
    NEUROMORPHOMETRICS,
    create_cde_graph,
    structure_ids_by_protocol,
)

ANTS = Constants.ANTS

# Structures whose two protocols disagree, from the label tables the converter
# already ships. These are the cases the issue is about.
DISAGREE = [
    ("Brain-Stem", 16, 35),
    ("Left-Hippocampus", 17, 48),
    ("Right-Hippocampus", 53, 47),
    ("Left-Thalamus-Proper", 10, 60),
    ("3rd-Ventricle", 14, 4),
]


@pytest.mark.parametrize("name,fs_id,nm_id", DISAGREE)
def test_a_structure_resolves_to_a_different_id_under_each_protocol(name, fs_id, nm_id):
    ids = structure_ids_by_protocol(name)

    assert ids[FREESURFER] == fs_id
    assert ids[NEUROMORPHOMETRICS] == nm_id
    assert ids[FREESURFER] != ids[NEUROMORPHOMETRICS]


def test_a_cortical_structure_has_the_same_id_under_both_protocols():
    """DKT cortical ids are identical in both protocols: above the cortical
    floor the Neuromorphometrics protocol reads the FreeSurfer table. The
    Neuromorphometrics id must therefore be present, not absent."""
    ids = structure_ids_by_protocol("ctx-lh-superiorfrontal")

    assert ids[FREESURFER] == ids[NEUROMORPHOMETRICS]
    assert ids[FREESURFER] >= 1000


def test_a_structure_only_one_protocol_names_has_no_id_for_the_other():
    """Left-Thalamus is in the FreeSurfer LUT and not in the Neuromorphometrics
    table, and is below the cortical floor, so nothing fills the gap."""
    ids = structure_ids_by_protocol("Left-Thalamus")

    assert ids[FREESURFER] == 9
    assert ids.get(NEUROMORPHOMETRICS) is None


def test_an_unknown_structure_has_no_ids_rather_than_a_guess():
    assert structure_ids_by_protocol("Not-A-Structure") == {}


def _ids_of(graph, prop, structure):
    subjects = set(graph.subjects(ANTS["structure"], Literal(structure)))
    assert subjects, f"no CDE for {structure}"
    return {int(o) for s in subjects for o in graph.objects(s, ANTS[prop])}


def test_the_cde_graph_carries_both_protocol_ids_beside_the_bare_one():
    graph = create_cde_graph()

    assert _ids_of(graph, "structure_id_freesurfer", "Brain-Stem") == {16}
    assert _ids_of(graph, "structure_id_neuromorphometrics", "Brain-Stem") == {35}


def test_the_bare_structure_id_still_holds_the_freesurfer_number():
    """Kept so readers written against the released vocabulary keep working.
    It is the FreeSurfer id whatever protocol ran, which is why the typed
    properties and the per-subject protocol statement exist."""
    graph = create_cde_graph()

    assert _ids_of(graph, "structure_id", "Brain-Stem") == {16}


def test_no_cde_claims_one_id_for_both_protocols_where_the_tables_disagree():
    """A regression gate on the whole shipped vocabulary: if the two
    properties ever collapse onto one value for a structure the tables
    number differently, the join this issue is about is wrong again."""
    graph = create_cde_graph()

    collapsed = []
    for name, fs_id, nm_id in DISAGREE:
        got_fs = _ids_of(graph, "structure_id_freesurfer", name)
        got_nm = _ids_of(graph, "structure_id_neuromorphometrics", name)
        if got_fs == got_nm:
            collapsed.append((name, got_fs))
    assert not collapsed, f"protocol ids collapsed for {collapsed}"


def _protocol_graph(protocol):
    """A minimal per-subject document, as -o builds one."""
    from rdflib import Graph
    from types import SimpleNamespace

    from ants_seg_to_nidm.ants_seg_to_nidm import add_seg_data

    graph = Graph()
    stats = SimpleNamespace(uri="http://example.org/entity/antsstats")
    add_seg_data(graph, "0051456", stats, add_to_nidm=False, label_protocol=protocol)
    return graph


@pytest.mark.parametrize(
    "protocol,expected_property",
    [
        (FREESURFER, "structure_id_freesurfer"),
        (NEUROMORPHOMETRICS, "structure_id_neuromorphometrics"),
    ],
)
def test_the_subject_file_says_which_protocol_and_which_cde_property_applies(
    protocol, expected_property
):
    """The bare ants:structure_id in the shared vocabulary is the FreeSurfer
    number whatever protocol ran, so a reader needs to be told which of the
    typed properties is authoritative for this run rather than inferring it."""
    graph = _protocol_graph(protocol)

    assert set(graph.objects(None, ANTS["label_protocol"])) == {Literal(protocol)}
    assert set(graph.objects(None, ANTS["structure_id_property"])) == {
        ANTS[expected_property]
    }


def test_the_protocol_statement_hangs_off_the_activity_that_made_the_stats():
    graph = _protocol_graph(NEUROMORPHOMETRICS)

    stated_by = set(graph.subjects(ANTS["label_protocol"], Literal(NEUROMORPHOMETRICS)))
    generated_by = set(
        graph.objects(URIRef("http://example.org/entity/antsstats"),
                      Constants.PROV["wasGeneratedBy"])
    )
    assert stated_by and stated_by == generated_by
