# What DiracX accepts in a CWL process

A submitted document that is valid, self-contained CWL
([CWL process identity](cwl-process-identity.md)) is then checked against
what DiracX can run on every one of its backends
(`diracx.core.cwl.check_policy`). Every violation is listed in one error,
each naming the `$graph` entry, or the step running an inline body, it is
in.

- **Requirements only from an allow-list:** `DockerRequirement`,
    `EnvVarRequirement`, `InitialWorkDirRequirement`,
    `InlineJavascriptRequirement`, `LoadListingRequirement`,
    `MultipleInputFeatureRequirement`, `NetworkAccess`, `ResourceRequirement`,
    `ScatterFeatureRequirement`, `SchemaDefRequirement`,
    `ShellCommandRequirement`, `StepInputExpressionRequirement`,
    `SubworkflowFeatureRequirement` and `ToolTimeLimit`. A runner must honour
    a requirement or fail, so only what every backend provides is accepted.
    The other CWL v1.2 classes, `InplaceUpdateRequirement`,
    `SoftwareRequirement` and `WorkReuse`, are not: a backend cannot be relied
    on to update inputs in place, install software on the worker node or
    reuse earlier results.
- **Hints only from CWL v1.2.** A runner may ignore a hint, but cwltool
    fetches the IRI of a class it does not know.
- **No `dirac:` hint or field in the document.** DiracX's own hints are
    submitted beside it, keyed by the id of the object that held them in the
    CWL files: cwltool's pack would resolve keys inside them (`type`,
    `source`, `name`, `location`...) as CWL references and rewrite them. The
    DiracX CLI takes them out of the files before packing.
- **No `DockerRequirement` with `dockerFile`, `dockerImport` or
    `dockerLoad`**, in requirements or hints: they build an image or fetch
    one from a URL on the worker node, which Apptainer cannot do there.
    Publish the image and name it with `dockerPull` (a registry image, or an
    unpacked image on CVMFS) or `dockerImageId`.
- **No `Operation`:** it declares inputs and outputs but nothing to run.
- **At most 256 kB per `$graph` entry and 1 MiB for the document**, in
    canonical JSON. A year of LHCb submissions peaks below 20 kB; large data
    belongs in a sandbox or a `File` input. The document limit also bounds
    each stored process, an entry with everything it runs.
- **Requirements and hints given as a list or map of objects.** The policy
    does not rely on the schema having been validated, so it refuses what it
    cannot read rather than fail on it.
- **Steps given as a list or map of objects**, for the same reason.
- **Inline `run` bodies nested at most 32 deep** below a `$graph` entry.
    `cwltool --pack` makes an entry of every process a step runs, so real
    documents nest a handful at most; a small document could otherwise nest
    enough of them to exhaust the stack of whatever reads it. A document
    nested too deeply to be read at all is refused outright. On submission,
    `check_self_contained` has already refused any document nested more than
    30 levels deep, which allows fewer inline bodies than this.

The lists are kept narrow on purpose: accepting more later is safe, but
refusing what was accepted would break documents already stored.
`InlineJavascriptRequirement` needs a JavaScript engine on the worker node,
QuickJS or Node.js, which the runner must provide rather than fetch.
