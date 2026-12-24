# CWL process identity

Every CWL process DiracX stores is keyed by a hash of its content
(DX-ADR-004, DX-ADR-007), computed by `diracx.core.cwl` from the document the
client submits.

## From files to identities

The client packs its files into one document with `diracx.api.cwl.pack`,
which uses cwl-utils: each step's `run` holds the process it runs, inline,
and prefixed keys and classes are written as full IRIs. Unlike
`cwltool --pack`, it leaves `dirac:` hints as written. For the MCSimulation
workgraph (issue #1080) that is six processes:

```mermaid
flowchart TD
    main["the workgraph"] --> gauss["gauss.cwl"]
    main --> reco["boole-moore.cwl"]
    main --> merge["merge.cwl"]
    reco --> digi["digi-reco.cwl"]
    gauss --> tool["lb-run-app.cwl"]
    digi --> tool
    merge --> tool
```

The services also accept a `$graph` document, as `cwltool --pack` makes, in
which a step's `run` names another entry.

The services first check that the document is self-contained
(`check_self_contained`), so that nothing ever fetches anything on its behalf:

- no `$` key but the document's own `$graph` and `$namespaces`, and in a
    `$graph` document no other top-level key than `cwlVersion`;
- no key or string starting with a prefix of `$namespaces` and a colon
    (`dirac:Transformation`, `edam:format_1930`), in whatever field: these are
    the only strings a binding can change, `pack` writes keys and classes as
    full IRIs, and an identity does not cover what a
    prefix is bound to. A string such as an argument that only happens to
    start that way is refused too;
- CWL's own names only bare: not with one of
    the prefixes every document has (`cwl:File`, `xsd:string`) nor as an IRI
    (`https://w3id.org/cwl/cwl#File`). A runner reads these as the bare name,
    so they would pass the checks made on it, such as `File` literals naming a
    `location`;
- every `$graph` entry has an id of its own;
- every `run` is an entry of the `$graph` or an inline body;
- `File` and `Directory` literals carry their `contents` or `listing`
    inline, never a `path` or `location`.

A `run` naming a stored process (`proc:sha256-<hex>`, the process-library
reference of DX-ADR-007) is therefore refused for now: the library is out of
scope for #1080. Once it lands, DiracX will resolve such references against
its own store before `check_self_contained`.

`check_self_contained` does not rely on the document having been validated
as CWL, so it also refuses one that does not have the shape of a packed
document, such as a `$graph` that is not a list of processes or `steps` that
are not a list or map of objects.

It refuses a document nested more than 30 levels deep (`MAX_JSON_DEPTH`,
counted as MySQL's `JSON_DEPTH` counts it), before anything reads it further;
on submission, `check_document_size` has refused it already, before
validation.
Every stored row is the document or a part of it, and the databases refuse
deeper JSON at different depths: MariaDB from 32 levels, MySQL beyond 100.
Real processes nest about 10 deep. The bound also keeps every walk over the
document within the stack. An inline `run` body is three levels below the
step running it, so it leaves room for a handful of them, as deep as their
files run one another (three for MCSimulation).

Then `decompose` hashes each process with `diracx.core.hashing.hash_json`, as
submitted, except that each step's `run` is replaced by the identity of the
process it runs (`proc:sha256-<hex>`), and that what is hashed is
`{"cwlVersion": "v1.2", "process": <body>}` with the body's own `cwlVersion`
dropped. Children are hashed before their
parents, so a parent's identity covers everything below it (a Merkle tree):

| Process           | Identity        | Runs                      |
| ----------------- | --------------- | ------------------------- |
| `lb-run-app.cwl`  | `096209f2ea59…` | nothing                   |
| `gauss.cwl`       | `83507f0f9469…` | `096209f2ea59…`           |
| `digi-reco.cwl`   | `43bd31cf3ed1…` | `096209f2ea59…`           |
| `boole-moore.cwl` | `e6446bb36915…` | `43bd31cf3ed1…`           |
| `merge.cwl`       | `38b53edd6b67…` | `096209f2ea59…`           |
| the workgraph     | `df910f8334a4…` | the three transformations |

An edit to `lb-run-app.cwl` changes every identity in the table; an edit to
`merge.cwl` changes only its own and the workgraph's. An inline `run` body is
hashed the same way, so an identical body inline or by `#id` has one identity
(its `id` included: an inline copy without it, or with another, is another
process).

`subgraph(document, "#merge.cwl")` returns the entry and everything it runs,
as submitted: the document a stock runner executes for one transformation,
and which re-hashes to the same identities. A single process document, with
no `$graph`, is returned as it is. A transformation whose process is inline in its step is
stored as that body, with the document's `cwlVersion` and `$namespaces`.

## What is not normalised

The identity is the hash of what was submitted. The same files packed by
another cwl-utils version, or with an edited `doc`, get other identities; the
names of the files do not matter, as `pack` writes no ids for them. That only
costs a duplicate row, and it means DiracX never rewrites a document: what is
stored is what was packed, which is what the user tested. The one exception is `cwlVersion`, hashed once for every
process whether its body repeats it or not; a body declaring another version
is refused.
