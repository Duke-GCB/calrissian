from pathlib import Path

from cwltool.command_line_tool import check_adjust
from cwltool.errors import WorkflowException
from cwltool.executors import SingleJobExecutor
from cwltool.load_tool import load_tool
from unittest import TestCase
from unittest.mock import Mock, patch, call
from calrissian.dask import CalrissianCommandLineDaskJob
from calrissian.tool import CalrissianCommandLineTool, calrissian_make_tool, CalrissianCommandLineToolException
from calrissian.context import CalrissianLoadingContext, CalrissianRuntimeContext
from calrissian.job import CalrissianCommandLineJob
from calrissian.k8s import CompletionResult
from calrissian.main import add_custom_schema


class CalrissianMakeToolTestCase(TestCase):

    @patch('calrissian.tool.CalrissianCommandLineTool')
    def test_make_tool_clt(self, mock_calrissian_clt):
        spec = {'class': 'CommandLineTool'}
        loadingContext = CalrissianLoadingContext()
        made_tool = calrissian_make_tool(spec, loadingContext)
        self.assertEqual(made_tool, mock_calrissian_clt.return_value)
        self.assertEqual(mock_calrissian_clt.call_args, call(spec, loadingContext))

    @patch('calrissian.tool.default_make_tool')
    def test_make_tool_default_make_tool(self, mock_default_make_tool):
        spec = {'class': 'AnyOtherThing'}
        loadingContext = Mock()
        made_tool = calrissian_make_tool(spec, loadingContext)
        self.assertEqual(made_tool, mock_default_make_tool.return_value)
        self.assertEqual(mock_default_make_tool.call_args, call(spec, loadingContext))


class CalrissianCommandLineToolTestCase(TestCase):

    def setUp(self):
        self.toolpath_object = {'id': '1', 'inputs': [], 'outputs': []}
        self.loadingContext = CalrissianLoadingContext()

    def test_hash_and_space_in_filename_are_accepted(self):
        tool = CalrissianCommandLineTool(self.toolpath_object, self.loadingContext)
        builder = Mock()
        builder.pathmapper.mapper.return_value = ('/source/item #1.txt', '/container/item #1.txt')
        file_object = {'class': 'File', 'location': 'file:///source/item%20%231.txt'}
        adjusted = check_adjust(tool.path_check_mode.value, builder, file_object)
        self.assertEqual(adjusted['basename'], 'item #1.txt')
        self.assertEqual(adjusted['path'], '/container/item #1.txt')

    def test_strict_filename_checks_can_be_requested(self):
        tool = CalrissianCommandLineTool(
            self.toolpath_object, CalrissianLoadingContext(relax_path_checks=False))
        builder = Mock()
        builder.pathmapper.mapper.return_value = ('/source/item #1.txt', '/container/item #1.txt')
        with self.assertRaisesRegex(WorkflowException, 'Invalid filename'):
            check_adjust(tool.path_check_mode.value, builder, {
                'class': 'File', 'location': 'file:///source/item%20%231.txt'})

    @patch('calrissian.tool.CalrissianCommandLineJob')
    def test_make_job_runner(self, mock_command_line_job):
        tool = CalrissianCommandLineTool(self.toolpath_object, self.loadingContext)
        runner = tool.make_job_runner(Mock())
        self.assertEqual(runner, mock_command_line_job)

    def test_fails_use_container_false(self):
        tool = CalrissianCommandLineTool(self.toolpath_object, self.loadingContext)
        runtimeContext = Mock(use_container=False)
        with self.assertRaises(CalrissianCommandLineToolException) as context:
            tool.make_job_runner(runtimeContext)
        self.assertIn('use_container is disabled', str(context.exception))

    def test_fails_no_default_container(self):
        tool = CalrissianCommandLineTool(self.toolpath_object, self.loadingContext)
        runtimeContext = Mock()
        runtimeContext.find_default_container.return_value = None
        with self.assertRaises(CalrissianCommandLineToolException) as context:
            tool.make_job_runner(runtimeContext)
        self.assertIn('no default_container', str(context.exception))

    def test_injects_default_container(self):
        tool = CalrissianCommandLineTool(self.toolpath_object, self.loadingContext)
        runtimeContext = Mock(use_container=True)
        runtimeContext.find_default_container.return_value = 'docker:default-container'
        self.assertEqual([], tool.requirements)
        tool.make_job_runner(runtimeContext)
        self.assertIn({'class': 'DockerRequirement', 'dockerPull': 'docker:default-container'}, tool.requirements)

    def test_uses_docker_requirement_container(self):
        self.toolpath_object['requirements'] = [{'class': 'DockerRequirement', 'dockerPull': 'docker:tool-container'}]
        tool = CalrissianCommandLineTool(self.toolpath_object, self.loadingContext)
        runtimeContext = Mock(use_container=True)
        runtimeContext.find_default_container.return_value = 'docker:default-container'
        tool.make_job_runner(runtimeContext)
        self.assertNotIn({'class': 'DockerRequirement', 'dockerPull': 'docker:default-container'}, tool.requirements)
        self.assertIn({'class': 'DockerRequirement', 'dockerPull': 'docker:tool-container'}, tool.requirements)


    def test_uses_dask_requirement(self):
        add_custom_schema()
        # Set up the tool with a Dask requirement
        self.toolpath_object['requirements'] = [
            {
                "workerCores": 2,
                "workerCoresLimit": 2,
                "workerMemory": "4G",
                "clusterMaxCores": 8,
                "clusterMaxMemory": "16G",
                "class": "https://calrissian-cwl.github.io/schema#DaskGatewayRequirement"  # From cwl
            }
        ]

        tool = CalrissianCommandLineTool(self.toolpath_object, self.loadingContext)
        runtimeContext = Mock(use_container=True)
        runtimeContext.find_default_container.return_value = 'docker:tool-container'

        runner = tool.make_job_runner(runtimeContext)

        self.assertEqual(runner, CalrissianCommandLineDaskJob)
    
    def test_uses_dask_hints(self):
        # Set up the tool with a Dask requirement
        self.toolpath_object['hints'] = [
            {
                "workerCores": 2,
                "workerCoresLimit": 2,
                "workerMemory": "4G",
                "clusterMaxCores": 8,
                "clusterMaxMemory": "16G",
                "class": "https://calrissian-cwl.github.io/schema#DaskGatewayRequirement"  # From cwl
            }
        ]

        tool = CalrissianCommandLineTool(self.toolpath_object, self.loadingContext)
        runtimeContext = Mock(use_container=True)
        runtimeContext.find_default_container.return_value = 'docker:tool-container'

        runner = tool.make_job_runner(runtimeContext)

        self.assertEqual(runner, CalrissianCommandLineDaskJob)


class WorkflowStepNameTestCase(TestCase):

    def test_dispatch_carries_the_declared_step_name(self):
        executions = []

        def run(job, runtime_context):
            executions.append((job.name, job.step_name))
            job.report(CompletionResult(0, "1", "256Mi", None, None, [], {}), 0)
            job.output_callback({}, "success")

        fixture = (Path(__file__).parent / "fixtures" / "usage-step-names.cwl").as_uri()
        with (patch.object(CalrissianCommandLineJob, "run", run),
              patch("calrissian.job.KubernetesClient"),
              patch("calrissian.job.KubernetesVolumeBuilder"),
              patch("calrissian.job.Reporter.add_report") as add_report):
            for fragment, inputs in (("main", {"items": ["a", "b"]}), ("echo", {"message": "c"})):
                tool = load_tool(f"{fixture}#{fragment}", CalrissianLoadingContext())
                _, status = SingleJobExecutor()(tool, inputs, CalrissianRuntimeContext({"basedir": "."}))
                self.assertEqual(status, "success")

        self.assertCountEqual(
            [step_name for _, step_name in executions],
            ["stage-in", "stage-in", "prepare_2", "convert", None],
        )
        scatter_names = [name for name, step_name in executions if step_name == "stage-in"]
        self.assertEqual(len(set(scatter_names)), 2)

        children = [record.args[0].to_dict() for record in add_report.call_args_list]
        self.assertEqual([child["name"] for child in children], [name for name, _ in executions])
        for child, (_, step_name) in zip(children, executions):
            if step_name is None:
                self.assertNotIn("step_name", child)
            else:
                self.assertEqual(child["step_name"], step_name)
