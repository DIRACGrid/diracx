# The step runs another file, which pack puts inline in the step
cwlVersion: v1.2
class: Workflow
$namespaces:
  dirac: https://diracgrid.org/cwl#
label: MC simulation
doc: Gauss, one seed per job.
hints:
  - class: dirac:Workgraph
    schema_version: '1.0'
    type: MCSimulation
inputs:
  - id: events
    doc: Seeds, issued until the requested number of events has been produced
    type: {type: array, items: [File, string]}
    dirac:Feeder:
      name: Seeds
      args: {target_events: 600000, events_per_seed: 1000}
steps:
  - id: MCSimulation
    label: MCSimulation
    doc: Gauss, one seed per job
    hints:
      - class: dirac:Transformation
        packer: {name: FixedSize, args: {group_size: 1}}
    run: gauss.cwl
    in:
      - id: seed
        source: events
    out: [sim-files]
outputs:
  - id: datasets
    type: File[]
    outputSource: MCSimulation/sim-files
