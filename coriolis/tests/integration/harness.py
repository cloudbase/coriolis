# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
Base test harness for Coriolis integration tests.

Starts conductor, scheduler, and worker services in-process using
oslo.messaging's fake:// transport and a temporary SQLite database. Serves
the Coriolis REST API via cheroot on a random local port, a keystonemiddleware
auth_token + CoriolisKeystoneContext pipeline. No RabbitMQ or Barbican are required.

Tasks are executed in-process as threads rather than subprocesses. The
fake:// oslo.messaging transport is in-memory and process-local; subprocess
tasks would initialise their own isolated transport with no conductor listener,
causing every event-handler RPC call from the task to block indefinitely.

Must be run as root (loop device setup requires it).
"""

import atexit
import importlib
import os
import queue
import shutil
import socket
import subprocess
import sys
import tempfile
import traceback
import uuid
from unittest import mock

import subunit
import yaml
from cheroot import wsgi as cheroot_wsgi
from cheroot.workers import threadpool as cheroot_threadpool
from keystonemiddleware import auth_token as ks_auth_token
from oslo_config import cfg
from oslo_log import log as logging
from oslo_middleware import request_id as request_id_middleware

from coriolis import api as api_module
from coriolis import conf as coriolis_conf
from coriolis import constants, exception, service
from coriolis import policy as policy_module
from coriolis import rpc as rpc_module
from coriolis import utils as coriolis_utils
from coriolis.api import wsgi as api_wsgi
from coriolis.api.middleware import auth as keystone_context_middleware
from coriolis.api.middleware import fault as fault_middleware
from coriolis.api.v1 import router as api_v1_router
from coriolis.conductor.rpc import server as conductor_rpc_server
from coriolis.db import api as db_api
from coriolis.db.sqlalchemy import api as sqlalchemy_api
from coriolis.db.sqlalchemy import migration as db_migration
from coriolis.deployer_manager.rpc import server as deployer_manager_rpc_server
from coriolis.minion_manager.rpc import server as minion_manager_rpc_server
from coriolis.providers import factory as providers_factory
from coriolis.scheduler.rpc import server as scheduler_rpc_server
from coriolis.taskflow import runner as taskflow_runner
from coriolis.tasks import factory as task_runners_factory
from coriolis.tests.integration import keystone_utils, provider_test_base
from coriolis.tests.integration import utils as test_utils
from coriolis.tests.integration.test_provider import exp as test_provider_exp
from coriolis.tests.integration.test_provider import imp as test_provider_imp
from coriolis.transfer_cron.rpc import server as transfer_cron_rpc_server
from coriolis.worker.rpc import server as worker_rpc_server

CONF = cfg.CONF
LOG = logging.getLogger(__name__)

# Dotted paths to the export (source) and import (destination) provider
# classes.
_TEST_EXPORT_PROVIDER = (
    "coriolis.tests.integration.test_provider.exp.TestExportProvider"
)
_TEST_IMPORT_PROVIDER = (
    "coriolis.tests.integration.test_provider.imp.TestImportProvider"
)

# Path to an optional YAML file that configures the destination provider,
# its connection_info, environment, and storage mappings.
_PROVIDERS_YAML = os.environ.get("CORIOLIS_PROVIDERS_YAML")


def _load_providers_config():
    """Returns the provider configurations.

    If set, loads and returns the YAML file from the CORIOLIS_PROVIDERS_YAML
    env variable.
    If not set, returns a default configuration for the test providers.
    """
    providers_config = {}

    if _PROVIDERS_YAML:
        with open(_PROVIDERS_YAML) as f:
            providers_config = yaml.safe_load(f) or {}

    src_config = providers_config.get("source", {})
    src_provider_path = src_config.get("provider") or _TEST_EXPORT_PROVIDER
    src_provider_cls = _get_provider(src_provider_path)

    if not issubclass(src_provider_cls, provider_test_base.BaseTestExportProvider):
        raise TypeError("%s must subclass BaseTestExportProvider" % src_provider_path)

    dest_config = providers_config.get("destination", {})
    dest_provider_path = dest_config.get("provider") or _TEST_IMPORT_PROVIDER
    dest_provider_cls = _get_provider(dest_provider_path)

    if not issubclass(dest_provider_cls, provider_test_base.BaseTestImportProvider):
        raise TypeError("%s must subclass BaseTestImportProvider" % dest_provider_path)

    return {
        "source": {
            "provider": src_provider_path,
            "provider_cls": src_provider_cls,
            "connection_info": src_config.get("connection_info"),
            "environment": src_config.get("environment") or {},
            "instance_name": src_config.get("instance_name"),
            "minion_pool_environment": src_config.get("minion_pool_environment") or {},
        },
        "destination": {
            "provider": dest_provider_path,
            "provider_cls": dest_provider_cls,
            "connection_info": dest_config.get("connection_info"),
            "environment": dest_config.get("environment") or {},
            "storage_mappings": dest_config.get("storage_mappings") or {},
            "minion_pool_environment": (
                dest_config.get("minion_pool_environment") or {}
            ),
            "windows_minion_pool_environment": (
                dest_config.get("windows_minion_pool_environment") or {}
            ),
        },
    }


def _get_provider(dotted_path):
    """Return the class at the *dotted_path*."""
    module_path, class_name = dotted_path.rsplit('.', 1)
    cls = getattr(importlib.import_module(module_path), class_name)
    return cls


class DaemonCherootWorker(cheroot_threadpool.WorkerThread):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.daemon = True
        # Mark the cheroot threads as daemons so that the main thread won't
        # wait for them when closing. The WSGI will be stopped using "atexit",
        # which runs a bit later.
        #
        # Possible alternatives if this becomes a problem:
        #   * Use threading._register_atexit instead of atexit
        #     * may become public:
        #       https://github.com/python/cpython/issues/86128
        #   * Cleanup the harness in tearDownClass
        #     * we tried to avoid spinning up the services for every test class
        #   * Move the api services to a separate process
        #     * we're currently relying on the "fake" messaging backend, which
        #       doesn't work with separate processes.


# Monkey-patch cheroot's thread factory with our daemon variant.
cheroot_threadpool.WorkerThread = DaemonCherootWorker  # type: ignore[misc]


class _AdminRoleMiddleware:
    """Marks contexts holding the admin role as is_admin.

    Sits after CoriolisKeystoneContext, which builds the contexts.
    """

    def __init__(self, app):
        self._app = app

    def __call__(self, environ, start_response):
        ctx = environ.get('coriolis.context')
        if ctx is not None and keystone_utils.ROLE_NAME in ctx.roles:
            ctx.is_admin = True
        return self._app(environ, start_response)


class _TestAPIRouter(api_v1_router.APIRouter):
    """V1 API router using APIMapper (no /{project_id}/ path prefix).

    The production router uses ProjectMapper which adds /{project_id}/ to
    every route. For tests the coriolisclient sends paths without a
    project_id segment, so we use the plain APIMapper instead.
    """

    def __init__(self):
        ext_mgr = self.ExtensionManager()
        mapper = api_module.APIMapper()
        self.resources = {}
        self._setup_routes(mapper, ext_mgr)
        self._setup_ext_routes(mapper, ext_mgr)
        self._setup_extensions(ext_mgr)
        api_wsgi.Router.__init__(self, mapper)

    def _setup_routes(self, mapper, ext_mgr):
        super()._setup_routes(mapper, ext_mgr)

        # super()._setup_routes registers action routes with a hardcoded
        # /{project_id}/ prefix via mapper.connect(). The test client sends
        # paths without that prefix, so add a matching prefix-less route here.
        action_url_pairs = [
            ('minion_pool_actions', '/minion_pools/{id}/actions'),
            ('endpoint_actions', '/endpoints/{id}/actions'),
            # The endpoint actions controller also serves the collection,
            # for the actions which do not need an existing endpoint.
            ('endpoint_actions', '/endpoints/actions'),
            ('deployment_actions', '/deployments/{id}/actions'),
            ('transfer_actions', '/transfers/{id}/actions'),
            (
                'transfer_tasks_execution_actions',
                '/transfers/{transfer_id}/executions/{id}/actions',
            ),
        ]
        for action, url in action_url_pairs:
            mapper.connect(
                action,
                url,
                controller=self.resources[action],
                action='action',
                conditions={'method': 'POST'},
            )


class _InProcessWorkerServerEndpoint(worker_rpc_server.WorkerServerEndpoint):
    """Worker endpoint that runs tasks as threads instead of subprocesses.

    The fake:// transport is in-memory and process-local. A subprocess would
    initialise its own isolated fake:// instance with no conductor listener, so
    every RPC call made by the task's event handler would block indefinitely.
    """

    def _exec_task_process(
        self,
        ctxt,
        task_id,
        task_type,
        origin,
        destination,
        instance,
        task_info,
        report_to_conductor=True,
    ):
        result_q = queue.Queue()

        if report_to_conductor:
            self._rpc_conductor_client.set_task_host(ctxt, task_id, self._server)
            self._rpc_conductor_client.set_task_process(ctxt, task_id, os.getpid())

        def _run():
            try:
                task_runner = task_runners_factory.get_task_runner_class(task_type)()
                event_handler = worker_rpc_server._get_event_handler_for_task_type(
                    task_type, ctxt, task_id
                )
                task_result = task_runner.run(
                    ctxt, instance, origin, destination, task_info, event_handler
                )
                coriolis_utils.is_serializable(task_result)
                result_q.put(task_result)
            except Exception as ex:
                LOG.exception(ex)
                result_q.put(str(ex))

        thread = coriolis_utils.start_thread(_run)
        thread.join()

        result = result_q.get_nowait()
        if isinstance(result, str):
            raise exception.TaskProcessException(result)
        return result


class _InProcessTaskflowRunner(taskflow_runner.TaskFlowRunner):
    """Runs taskflow flows in a daemon thread instead of a child process.

    The default runner uses multiprocessing.spawn, which creates an isolated
    process with its own fake:// transport instance (no registered services).
    Running in-thread lets pool tasks reach the conductor, scheduler, and
    worker that are already live in this process.
    """

    def run_flow_in_background(self, flow, store=None):
        coriolis_utils.start_thread(
            target=self._run_flow,
            args=(flow,),
            kwargs={"store": store},
            daemon=True,
        )


class _InProcessMinionManagerServerEndpoint(
    minion_manager_rpc_server.MinionManagerServerEndpoint
):
    """Minion manager endpoint that runs pool task flows in-thread."""

    @property
    def _taskflow_runner(self):
        return _InProcessTaskflowRunner(
            constants.MINION_MANAGER_MAIN_MESSAGING_TOPIC,
            max_workers=25,
        )


class _IntegrationHarness:
    """Shared Integration tests infrastructure; created once per process.

    The first call to ``_IntegrationHarness.get()`` performs the full setup:
    temp workspace, CONF overrides, DB sync, and service startup. Subsequent
    calls return the same instance. Teardown is registered with ``atexit`` so
    it runs after all test classes have finished, not after the first one.
    """

    _instance = None

    @classmethod
    def get(cls):
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def __init__(self):
        self.workdir = tempfile.mkdtemp(prefix="coriolis-integration-")
        self.lock_path = os.path.join(self.workdir, "locks")
        os.makedirs(self.lock_path)

        self._session_tag = str(uuid.uuid4()).split("-")[0]
        self._mysql_container_name = "coriolis-test-mysql-%s" % self._session_tag
        self._mysql_username = "root"
        self._mysql_password = "coriolis"
        self._mysql_database = "coriolis"

        self.ssh_key_path = os.path.join(self.workdir, "id_rsa")
        subprocess.run(
            [
                "ssh-keygen",
                "-t",
                "rsa",
                "-b",
                "2048",
                "-f",
                self.ssh_key_path,
                "-N",
                "",
            ],
            check=True,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )

        coriolis_conf.init_common_opts()
        _config_file = os.environ.get("CORIOLIS_CONFIG_FILE")
        _conf_args = ['--config-file', _config_file] if _config_file else []
        cfg.CONF(
            _conf_args,
            project='coriolis',
            version='1.0.0',
            default_config_files=[],
            default_config_dirs=[],
        )
        cfg.CONF.set_override('messaging_transport_url', 'fake://')

        providers_config = _load_providers_config()
        exp_provider = providers_config["source"]["provider"]
        imp_provider = providers_config["destination"]["provider"]
        cfg.CONF.set_override('providers', [exp_provider, imp_provider])
        cfg.CONF.set_override('retry_interval', 1, group='database')
        cfg.CONF.set_override('lock_path', self.lock_path, group='oslo_concurrency')

        # Disable automatic pool-refresh cron jobs (they would try to contact
        # Keystone for trust maintenance).
        cfg.CONF.set_override(
            'minion_pool_default_refresh_period_minutes', 0, group='minion_manager'
        )

        coriolis_utils.setup_logging()

        # Policy enforcer: reset so it re-reads the new CONF (no policy file).
        policy_module.reset()

        # Init exporter.
        exp_provider_cls = providers_config["source"]["provider_cls"]
        self.exp_provider_class = exp_provider_cls
        self.exp_provider_platform = self.exp_provider_class.platform
        self.exp_provider = providers_factory.get_provider(
            self.exp_provider_platform,
            constants.PROVIDER_TYPE_TRANSFER_EXPORT,
            event_handler=mock.MagicMock(),
        )
        conn_info = providers_config["source"]["connection_info"]
        self.exp_conn_info = conn_info or {
            "pkey_path": self.ssh_key_path,
            "role": "source",
        }
        self.exp_provider.initialize(self.exp_conn_info, providers_config["source"])
        self.exp_provider.check_prerequisites()
        self.exp_env_options = providers_config["source"]["environment"]
        self.exp_minion_pool_environment = providers_config["source"][
            "minion_pool_environment"
        ]

        # Init importer.
        imp_provider_cls = providers_config["destination"]["provider_cls"]
        self.imp_provider_class = imp_provider_cls
        self.imp_provider_platform = self.imp_provider_class.platform
        self.imp_provider = providers_factory.get_provider(
            self.imp_provider_platform,
            constants.PROVIDER_TYPE_TRANSFER_IMPORT,
            event_handler=mock.MagicMock(),
        )
        conn_info = providers_config["destination"]["connection_info"]
        self.imp_conn_info = conn_info or {
            "pkey_path": self.ssh_key_path,
            "role": "destination",
        }
        self.imp_provider.initialize(self.imp_conn_info)
        self.imp_provider.check_prerequisites()
        self.imp_env_options = providers_config["destination"]["environment"]
        self.imp_storage_mappings = providers_config["destination"]["storage_mappings"]
        self.imp_minion_pool_environment = providers_config["destination"][
            "minion_pool_environment"
        ]
        self.imp_windows_minion_pool_environment = providers_config["destination"][
            "windows_minion_pool_environment"
        ]

        self._wsgi_server = None
        self._wsgi_server_thread = None
        self.api_port = None
        self._conductor_svc = None
        self._scheduler_svc = None
        self._transfer_cron_svc = None
        self._deployer_manager_svc = None
        self._minion_manager_svc = None
        self._worker_svc = None
        self._worker_host_svc = None

        # SQLAlchemy facade and RPC transport are module-level singletons;
        # reset them so they are re-created from the new CONF values.
        sqlalchemy_api._facade = None
        rpc_module._TRANSPORT = None

        self._teardown_errors: list[str] = []
        atexit.register(self._teardown_and_check_leaks)

        self._start_db_container()

        engine = db_api.get_engine()
        db_migration.db_sync(engine)

        self.keystone = keystone_utils.KeystoneContainer(
            self.workdir,
            self._session_tag,
            self._mysql_container_name,
            self._mysql_ip,
            self._mysql_username,
            self._mysql_password,
        )
        self.keystone.setup()

        self._start_coriolis_services()

    def _start_db_container(self):
        coriolis_utils.exec_process(
            [
                "docker",
                "run",
                "-d",
                "--name",
                self._mysql_container_name,
                "-e",
                f"MYSQL_ROOT_PASSWORD={self._mysql_password}",
                "-e",
                f"MYSQL_DATABASE={self._mysql_database}",
                "mariadb:10-jammy",
            ]
        )
        self._mysql_ip = test_utils.get_container_ip(self._mysql_container_name)
        db_url = (
            'mysql+pymysql://%(user)s:%(password)s@%(host)s:3306/%(database)s'
        ) % {
            "user": self._mysql_username,
            "password": self._mysql_password,
            "host": self._mysql_ip,
            "database": self._mysql_database,
        }
        cfg.CONF.set_override('connection', db_url, group='database')

    def _start_coriolis_services(self):
        """Start conductor, scheduler, worker, and API in-process."""

        rpc_module.init()

        # Conductor: must start first so the worker can register with it.
        conductor_endpoint = conductor_rpc_server.ConductorServerEndpoint()
        conductor_endpoint._licensing_client = None
        self._conductor_svc = service.MessagingService(
            constants.CONDUCTOR_MAIN_MESSAGING_TOPIC,
            [conductor_endpoint],
            conductor_rpc_server.VERSION,
            worker_count=1,
            init_rpc=False,
        )
        self._conductor_svc.start()

        self._scheduler_svc = service.MessagingService(
            constants.SCHEDULER_MAIN_MESSAGING_TOPIC,
            [scheduler_rpc_server.SchedulerServerEndpoint()],
            scheduler_rpc_server.VERSION,
            worker_count=1,
            init_rpc=False,
        )
        self._scheduler_svc.start()

        # Transfer-cron: constructor makes an RPC call to the conductor to load
        # existing schedules, so the conductor must be running first.
        self._transfer_cron_svc = service.MessagingService(
            constants.TRANSFER_CRON_MAIN_MESSAGING_TOPIC,
            [transfer_cron_rpc_server.TransferCronServerEndpoint()],
            transfer_cron_rpc_server.VERSION,
            worker_count=1,
            init_rpc=False,
        )
        self._transfer_cron_svc.start()

        self._deployer_manager_svc = service.MessagingService(
            constants.DEPLOYER_MANAGER_MAIN_MESSAGING_TOPIC,
            [deployer_manager_rpc_server.DeployerManagerServerEndpoint()],
            deployer_manager_rpc_server.VERSION,
            worker_count=1,
            init_rpc=False,
        )
        self._deployer_manager_svc.start()

        # Minion manager: runs pool lifecycle task flows in-thread so that
        # they can reach the in-process conductor, scheduler, and worker over
        # the fake:// transport.
        self._minion_manager_svc = service.MessagingService(
            constants.MINION_MANAGER_MAIN_MESSAGING_TOPIC,
            [_InProcessMinionManagerServerEndpoint()],
            minion_manager_rpc_server.VERSION,
            worker_count=1,
            init_rpc=False,
        )
        self._minion_manager_svc.start()

        # Worker: constructor calls _register_worker_service() which makes a
        # blocking RPC call to the conductor, so the conductor must already be
        # listening.
        #
        # We reuse the same endpoint instance for both the main topic and the
        # host-specific topic (coriolis_worker.{hostname}) to avoid a double
        # service registration. The fake:// transport uses literal string
        # matching instead of AMQP topic routing, so the host-specific topic
        # must be served explicitly; otherwise the conductor's WorkerClient
        # (which routes via SERVICE_MESSAGING_TOPIC_FORMAT) would send to a
        # queue that nobody reads.
        _worker_endpoint = _InProcessWorkerServerEndpoint()
        self._worker_svc = service.MessagingService(
            constants.WORKER_MAIN_MESSAGING_TOPIC,
            [_worker_endpoint],
            worker_rpc_server.VERSION,
            worker_count=1,
            init_rpc=False,
        )
        self._worker_svc.start()

        _worker_host_topic = constants.SERVICE_MESSAGING_TOPIC_FORMAT % {
            "main_topic": constants.WORKER_MAIN_MESSAGING_TOPIC,
            "host": coriolis_utils.get_hostname(),
        }
        self._worker_host_svc = service.MessagingService(
            _worker_host_topic,
            [_worker_endpoint],
            worker_rpc_server.VERSION,
            worker_count=1,
            init_rpc=False,
        )
        self._worker_host_svc.start()

        # API: build the same pipeline as api-paste.ini (request_id, faultwrap,
        # authtoken, keystonecontext, apiv1) and serve it on a random local port.
        # authtoken validates tokens against the Keystone container started above.
        wsgi_app = _TestAPIRouter()
        wsgi_app = _AdminRoleMiddleware(wsgi_app)
        wsgi_app = keystone_context_middleware.CoriolisKeystoneContext(wsgi_app)
        wsgi_app = ks_auth_token.AuthProtocol(wsgi_app, {})
        wsgi_app = fault_middleware.FaultWrapper(wsgi_app)
        wsgi_app = request_id_middleware.RequestId(wsgi_app)

        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.bind(('127.0.0.1', 0))
            s.listen(1)
            # Pick an available port.
            self.api_port = s.getsockname()[1]

        self._wsgi_server = cheroot_wsgi.Server(
            bind_addr=("127.0.0.1", self.api_port),
            wsgi_app=wsgi_app,
            server_name="coriolis-api",
        )
        self._wsgi_server.prepare()
        self._wsgi_server_thread = coriolis_utils.start_thread(
            self._wsgi_server.serve,
            daemon=True,
        )

    def _teardown_and_check_leaks(self):
        """Tears everything down, failing the process if any test resources leaked.

        Runs at exit, once all the tests ran. The providers' teardowns raise
        if they find leaked resources, such as minion or worker containers.
        """
        self._teardown()
        errors = self._teardown_errors
        for provider, conn_info in (
            (self.imp_provider, self.imp_conn_info),
            (self.exp_provider, self.exp_conn_info),
        ):
            try:
                provider.teardown(conn_info)
            except Exception:
                LOG.exception("Teardown of provider %s failed.", provider)
                errors.append(traceback.format_exc())

        if errors:
            self._fail_test_run("\n".join(errors))

    def report_teardown_error(self, details):
        """Fails the test run once it is torn down, without stopping it.

        Meant for the cleanups which run at exit, such as the ones of resources
        shared by the tests, as the harness gets torn down after them.
        """
        self._teardown_errors.append(details)

    @staticmethod
    def _fail_test_run(details):
        """Fails the test run once all the tests ran, from an atexit callback.

        Exceptions raised by atexit callbacks only get printed, leaving the exit
        status of the process unchanged, so the process exits right away.
        """
        sys.stdout.flush()

        # NOTE: stestr is meant to report its workers exiting with errors as
        # failed tests, but fails to (as of stestr 4.2.1), so the failure gets
        # reported to it as a test of its own:
        if "stestr.subunit_runner.program" in sys.modules:
            subunit.StreamResultToBytes(sys.stdout.buffer).status(
                test_id="coriolis.tests.integration.harness.teardown",
                test_status="fail",
                file_name="traceback",
                mime_type="text/plain;charset=utf8",
                file_bytes=details.encode("utf8"),
            )
            sys.stdout.flush()
        sys.stderr.flush()

        os._exit(1)

    def _teardown(self):
        LOG.info("Teardown initiated.")

        if self._wsgi_server:
            try:
                self._wsgi_server.stop()
                self._wsgi_server_thread.join()
            except Exception:
                LOG.exception("Failed to stop the WSGI server.")

        for svc in [
            self._worker_host_svc,
            self._worker_svc,
            self._minion_manager_svc,
            self._deployer_manager_svc,
            self._transfer_cron_svc,
            self._scheduler_svc,
            self._conductor_svc,
        ]:
            if not svc:
                continue
            try:
                svc.stop()
            except Exception:
                LOG.exception("Failed to stop service: %s", svc)

        try:
            coriolis_utils.exec_process(["docker", "stop", self._mysql_container_name])
            coriolis_utils.exec_process(["docker", "rm", self._mysql_container_name])
        except Exception:
            LOG.exception(
                "Failed to stop / remove the MySQL container: %s",
                self._mysql_container_name,
            )

        try:
            self.keystone.teardown()
        except Exception:
            LOG.exception("Failed to stop / remove the Keystone container.")

        shutil.rmtree(self.workdir, True)
        try:
            test_utils.destroy_leaked_loop_devices()
        except Exception:
            LOG.exception("Failed to destroy leaked loop devices.")

    def uses_core_test_import_provider(self):
        """Returns True when the test import provider is being used."""
        return isinstance(
            self.imp_provider,
            test_provider_imp.TestImportProvider,
        )

    def uses_core_test_export_provider(self):
        """Returns True when the test export provider is being used."""
        return isinstance(
            self.exp_provider,
            test_provider_exp.TestExportProvider,
        )
