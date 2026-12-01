cwlVersion: v1.2
$graph:
  - id: main
    class: Workflow
    requirements:
      ScatterFeatureRequirement: {}
      SubworkflowFeatureRequirement: {}
    inputs:
      items: string[]
    outputs: []
    steps:
      stage-in:
        run: "#echo"
        in: {message: items}
        scatter: message
        out: []
      prepare_2:
        run: "#echo"
        in: {message: {default: prepare}}
        out: []
      process:
        run: "#nested"
        in: []
        out: []
  - id: nested
    class: Workflow
    inputs: []
    outputs: []
    steps:
      convert:
        run: "#echo"
        in: {message: {default: convert}}
        out: []
  - id: echo
    class: CommandLineTool
    requirements:
      DockerRequirement:
        dockerPull: alpine
    baseCommand: echo
    inputs:
      message:
        type: string
        inputBinding:
          position: 1
    outputs: []
