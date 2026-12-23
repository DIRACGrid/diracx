cwlVersion: v1.2
class: CommandLineTool
baseCommand: [lb-run, Gauss]
inputs:
  - id: seed
    type: {type: array, items: [File, string]}
    inputBinding: {position: 1}
outputs:
  - id: sim-files
    type: File[]
    outputBinding: {glob: '*.sim'}
