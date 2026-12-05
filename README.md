# ANTS-Based Structural Segmentation to NIDM Exporter

## Finding the subject in an input NIDM file

With `--nidm`, the stats are attached to the input's subject whose
`ndar:src_subject_id` matches `-subjid`, compared without a leading `sub-` and
leading zeros. A subject is any node with that property (under the `https://`
or the `http://` NDAR IRI), whatever its `rdf:type`. If the file has subjects
and none matches, the run fails (exit 1) and writes nothing, with or without
`--forcenidm`; `--forcenidm` adds a new subject only to a file that has none.
If several nodes match and all store the same ID, the one that owns an
anatomical MRI acquisition is used (the run prints which); if none or more than
one of them does, the run fails. If several match but store different IDs
(`sub-01` and `001`), the run fails.

The lookup is `ants_seg_to_nidm.ants_seg_to_nidm.find_subject(graph,
subject_id, forceagent=False, created_agents=())`. It returns the subject node
(or `None` for a file without subjects under `forceagent`), raises
`SubjectLookupError` otherwise, and never changes the graph, so a caller can
check an input before computing anything. `segstats_jsonld` has the same
function with the same rules.

## BVOL and LABELVOL

`BVOL` (data element `ants_000002`) is the brain volume from the brain
extraction mask, in mm^3. `LABELVOL` (`ants_000358`) is the sum of the
labelled structure volumes; the DKT31_CMA labels include no cerebral white
matter, so it is not a brain volume.

The meaning of `BVOL` changed: in outputs of ants-nidm 0.1.0, the `BVOL`
value was the label sum (what is now `LABELVOL`), while `ants_000002` now
describes the mask volume. Read `BVOL` from those outputs as a label sum.

## Software versions

`--ants-version` and `--software-version NAME=VERSION` (repeatable) record
which software produced the stats. Each software is a `prov:SoftwareAgent`
with `rdfs:label` and `schema:name` (the name) and `schema:softwareVersion`
(the version, an `xsd:string`), the pattern PyNIDM 5 writes and queries, with
`schema:` = `https://schema.org/`, the namespace PyNIDM 5's writer uses for its
own agents in the input NIDM. The agent is linked to the stats activity with `prov:wasAssociatedWith`. The ANTs
agent also has the qualified association with
`prov:hadRole nidm:NIDM_NEUROIMAGING_ANALYSIS_SOFTWARE`; it is the only agent
with that role. The other agents get no qualified association.

`--ants-version` goes on the agent that carries `nidm:ANTS`, named "ANTs"
(an existing one only under the reuse rule below), and is meant for the
version of the ANTs binaries. Every
`--software-version` is an agent of its own, for example `ANTsPy=0.6.1`,
`FireANTs=1.5.0` or `ants-nidm_bidsapp=0.2.3`. `nidm:NIDM_0000122` is not
written. The generic option avoids one flag per package.

Of PyNIDM 5's queries (run with `schema:` bound to `https://schema.org/`;
PyNIDM 5's schema file declares `http://schema.org/`, which its own writer does
not use), `sparql_get_export_provenance` matches the output
except for its `prov:startedAtTime` clause: no start time is recorded, because
none is known. `sparql_get_derivative_software` does not match, because the
stats entity is a `nidm:ANTSStatsCollection`, not a `nidm:Derivative`.

A version is stripped of surrounding whitespace. An empty value, `unknown` and
a value with a line break are ignored with a warning. Without a usable version
nothing is written for that software, and the activity has no start time
(none is known).

An agent already in the input NIDM is reused only when its versions are
exactly the one given, or none when no version is given, compared as strings
(so plain and `xsd:string` literals agree), and, for `--software-version`, it
has the same `schema:name`. Names and versions under `http://schema.org/`, as
written by earlier releases, count too. Otherwise a new agent is written, so
the version of an earlier run is never changed or claimed for this run, and an
agent never carries two versions. A reused agent from an earlier release
gets the `https://schema.org/` name and version added beside its
`http://schema.org/` ones, with the same values, so queries on either find it.
