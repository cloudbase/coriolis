# Copyright 2016 Cloudbase Solutions Srl
# All Rights Reserved.

import multiprocessing
import os
import signal
import sys
import threading
import time
from logging import handlers
from typing import Any

import psutil
from oslo_config import cfg
from oslo_log import log as logging
from oslo_utils import strutils
from six.moves import queue

from coriolis import constants, context, exception, schemas, service, utils
from coriolis.conductor.rpc import client as rpc_conductor_client
from coriolis.conductor.rpc import utils as conductor_rpc_utils
from coriolis.minion_manager.rpc import client as rpc_minion_manager_client
from coriolis.providers import factory as providers_factory
from coriolis.tasks import factory as task_runners_factory

CONF = cfg.CONF
CONF.register_opts([], 'worker')

LOG = logging.getLogger(__name__)

VERSION = "1.0"


# TODO(aznashwan): parametrize the event handler provided during task execution
# to decouple what gets notified from the task running logic itself:
def _get_event_handler_for_task_type(
    task_type: str, ctxt: context.RequestContext, task_object_id: str | None
) -> (
    rpc_conductor_client.ConductorTaskRpcEventHandler
    | rpc_minion_manager_client.MinionManagerPoolRpcEventHandler
    | None
):
    if task_object_id is None:
        return None
    if task_type in constants.MINION_POOL_OPERATIONS_TASKS:
        return rpc_minion_manager_client.MinionManagerPoolRpcEventHandler(
            ctxt, task_object_id
        )
    return rpc_conductor_client.ConductorTaskRpcEventHandler(ctxt, task_object_id)


class WorkerServerEndpoint(object):
    def __init__(self):
        self._server = utils.get_hostname()
        self._service_registration = self._register_worker_service()
        self._rpc_conductor_client_instance = None
        self._lock = threading.Lock()

    @property
    def _rpc_conductor_client(self) -> rpc_conductor_client.ConductorClient:
        # NOTE(aznashwan): it is unsafe to fork processes with pre-instantiated
        # oslo_messaging clients as the underlying thread queues will
        # be invalidated. Considering this class both serves from a "main
        # process" as well as forking child processes, it is safest to
        # re-instantiate the client every time:
        if self._rpc_conductor_client_instance is None:
            self._rpc_conductor_client_instance = rpc_conductor_client.ConductorClient()
        return self._rpc_conductor_client_instance

    def _register_worker_service(self):
        host = utils.get_hostname()
        binary = utils.get_binary_name()
        dummy_context = context.RequestContext(
            # TODO(aznashwan): we should ideally have a dedicated
            # user/pass/tenant just for service registration.
            # Either way, these values are not used and thus redundant.
            "coriolis",
            "admin",
        )
        status = self.get_service_status(dummy_context)
        service_registration = (
            conductor_rpc_utils.check_create_registration_for_service(
                # NOTE: considering this only runs once on startup, we
                # instantiate a fresh conductor client instance for it:
                rpc_conductor_client.ConductorClient(),
                dummy_context,
                host,
                binary,
                constants.WORKER_MAIN_MESSAGING_TOPIC,
                enabled=True,
                providers=status['providers'],
                specs=status['specs'],
            )
        )
        LOG.info(
            "Worker service is successfully registered with the following "
            "parameters: %s",
            service_registration,
        )
        self._service_registration = service_registration
        return service_registration

    def get_service_status(self, ctxt: context.RequestContext) -> dict:
        diagnostics = self.get_diagnostics(ctxt)
        status = {
            "host": diagnostics["hostname"],
            "binary": diagnostics["application"],
            "topic": constants.WORKER_MAIN_MESSAGING_TOPIC,
            "providers": self.get_available_providers(ctxt),
            "specs": diagnostics,
        }

        return status

    def cancel_task(
        self, ctxt: context.RequestContext, task_id: str, process_id: int, force: bool
    ) -> None:
        LOG.debug(
            "Received request to cancel task '%s' (process %s)", task_id, process_id
        )
        if not force and os.name == "nt":
            LOG.warn(
                "Windows does not support SIGINT, performing a forced task termination"
            )
            force = True

        try:
            p = psutil.Process(process_id)

            if force:
                LOG.warn("Killing process: %s", process_id)
                p.kill()
            else:
                LOG.info("Sending SIGINT to process: %s", process_id)
                p.send_signal(signal.SIGINT)
        except psutil.NoSuchProcess:
            msg = (
                "Unable to find process '%s' for task '%s' for cancellation. "
                "Presuming it was already canceled or had "
                "completed/error'd." % (process_id, task_id)
            )
            LOG.error(msg)
            self._rpc_conductor_client.confirm_task_cancellation(ctxt, task_id, msg)

    def _handle_mp_log_events(self, p, mp_log_q):
        while True:
            try:
                record = mp_log_q.get(timeout=1)
                if record is None:
                    break
                logger = logging.getLogger(record.name).logger
                logger.handle(record)
            except queue.Empty:
                if not p.is_alive():
                    break

    def _get_custom_ld_path(self, original_ld_path, extra_library_paths):
        if not isinstance(extra_library_paths, list):
            raise TypeError("Passed extra_library_paths is not a list")

        extra_libdirs = ":".join(extra_library_paths)
        if not original_ld_path:
            return extra_libdirs
        else:
            return "%s:%s" % (original_ld_path, extra_libdirs)

    def _start_process_with_custom_library_paths(self, process, extra_library_paths):
        """Given a process instance, this method will add any shared libs
        needed by the origin/destination provider plugins to the
        'LD_LIBRARY_PATH' env variable and start the process.
        This method will always restore the 'LD_LIBRARY_PATH' to the
        original value for the parent process.
        param process: multiprocessing.Process: Process instance to run
        with the modified 'LD_LIBRARY_PATH'
        param extra_library_paths: list(str): list of paths with extra
        libraries which should be available to the worker process.
        """
        # We're modifying the "os.environ" globally. To avoid race conditions,
        # we need to use a lock.
        with self._lock:
            original_ld_path = os.environ.get('LD_LIBRARY_PATH', "")
            LOG.debug(
                "Starting new worker process with extra libraries: '%s'",
                extra_library_paths,
            )
            try:
                os.environ['LD_LIBRARY_PATH'] = self._get_custom_ld_path(
                    original_ld_path, extra_library_paths
                )
                process.start()
            except TypeError:
                LOG.warning(
                    "Failed to set extra library paths: %s. Error was: %s",
                    extra_library_paths,
                    utils.get_exception_details(),
                )
            finally:
                os.environ['LD_LIBRARY_PATH'] = original_ld_path

    def _get_extra_library_paths_for_providers(
        self, ctxt, task_id, task_type, origin, destination
    ):
        """Returns a list of strings with paths on the worker with shared
        libraries needed by the source/destination providers.
        """
        event_handler = _get_event_handler_for_task_type(task_type, ctxt, task_id)
        task_runner = task_runners_factory.get_task_runner_class(task_type)()

        return task_runner.get_shared_libs_for_providers(
            ctxt, origin, destination, event_handler
        )

    def _wait_for_process(self, p, mp_q):
        result = None
        while True:
            if not result:
                try:
                    result = mp_q.get(timeout=1)
                except queue.Empty:
                    if not p.is_alive():
                        break
            if not p.is_alive():
                if not result:
                    try:
                        result = mp_q.get(False)
                    except BaseException:
                        pass
                break
            time.sleep(0.2)
        return result

    def _stop_process(self, ctxt, task_id, p, mp_q, mp_log_q):
        """Interrupts the task's process, and waits for it to clean up and exit.

        :returns: the process' result, if it completed or failed regardless.
        """
        # NOTE: the process would not exit if its logs were not consumed:
        utils.start_thread(target=self._handle_mp_log_events, args=(p, mp_log_q))
        self.cancel_task(ctxt, task_id, p.pid, False)
        result = self._wait_for_process(p, mp_q)
        p.join()

        return result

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
        mp_ctx = multiprocessing.get_context('spawn')
        mp_q = mp_ctx.Queue()
        mp_log_q = mp_ctx.Queue()
        p = mp_ctx.Process(
            target=_task_process,
            args=(
                ctxt,
                task_id,
                task_type,
                origin,
                destination,
                instance,
                task_info,
                mp_q,
                mp_log_q,
            ),
        )

        extra_library_paths = self._get_extra_library_paths_for_providers(
            ctxt, task_id, task_type, origin, destination
        )

        process_started = False
        try:
            if report_to_conductor:
                LOG.debug(
                    "Attempting to set task host on Conductor for task '%s'.", task_id
                )
                self._rpc_conductor_client.set_task_host(ctxt, task_id, self._server)
            LOG.debug("Attempting to start process for task with ID '%s'", task_id)
            self._start_process_with_custom_library_paths(p, extra_library_paths)
            process_started = True
            LOG.info("Task process started: %s", task_id)
            if report_to_conductor:
                LOG.debug(
                    "Attempting to set task process on Conductor for task '%s'.",
                    task_id,
                )
                self._rpc_conductor_client.set_task_process(ctxt, task_id, p.pid)
            LOG.debug(
                "Successfully started and reported task process for task "
                "with ID '%s' (PID %d)",
                task_id,
                p.pid,
            )
        except (Exception, KeyboardInterrupt) as ex:
            LOG.debug(
                "Exception occurred whilst setting host for task '%s'. Error was: %s",
                task_id,
                utils.get_exception_details(),
            )
            if process_started:
                # NOTE: the conductor gave up on the task, e.g. as it got cancelled
                # while starting, so it will never cancel its process:
                result = self._stop_process(ctxt, task_id, p, mp_q, mp_log_q)
                if isinstance(result, dict):
                    self._delete_untracked_worker(
                        ctxt,
                        task_id,
                        task_type,
                        origin,
                        destination,
                        instance,
                        {**task_info, **result},
                    )

            # NOTE: because the task error classes are wrapped,
            # it's easiest to just check that the messages align:
            cancelling_msg = exception.TASK_ALREADY_CANCELLING_EXCEPTION_FMT % {
                "task_id": task_id
            }
            if cancelling_msg in str(ex):
                raise exception.TaskIsCancelling(
                    "Task '%s' was already in cancelling status." % task_id
                )
            raise

        # TODO(lpetrut): one logger thread per subprocess may be excessive when
        # having a large number of concurrent jobs. It may be worth having a
        # single thread aggregating logs from all subprocesses, potentially
        # using asyncio.
        #
        # Note that asyncio coroutines can't directly consume multiprocessing
        # queues, we'd probably need pipes instead. There's also the option of
        # using select/poll/epoll directly.
        utils.start_thread(target=self._handle_mp_log_events, args=(p, mp_log_q))

        result = self._wait_for_process(p, mp_q)
        p.join()

        if result is None:
            LOG.debug(
                "No result from process (%s) running task '%s'. "
                "Presuming task was cancelled.",
                p.pid,
                task_id,
            )
            raise exception.TaskProcessCanceledException("Task was canceled.")

        if isinstance(result, str):
            LOG.debug(
                "Error message while running task '%s' on process with PID '%s': %s",
                task_id,
                p.pid,
                result,
            )
            raise exception.TaskProcessException(result)
        return result

    def exec_task(
        self,
        ctxt: context.RequestContext,
        task_id: str,
        task_type: str,
        origin: dict,
        destination: dict,
        instance: str,
        task_info: dict,
        report_to_conductor: bool = True,
    ) -> dict | None:
        try:
            task_result = self._exec_task_process(
                ctxt,
                task_id,
                task_type,
                origin,
                destination,
                instance,
                task_info,
                report_to_conductor=report_to_conductor,
            )

            LOG.info(
                "Output of completed %s task with ID %s: %s",
                task_type,
                task_id,
                utils.sanitize_task_info(task_result),
            )

            if not report_to_conductor:
                return task_result
            if self._rpc_conductor_client.task_completed(ctxt, task_id, task_result):
                self._delete_untracked_worker(
                    ctxt,
                    task_id,
                    task_type,
                    origin,
                    destination,
                    instance,
                    {**task_info, **task_result},
                )
        except exception.TaskProcessCanceledException as ex:
            if report_to_conductor:
                LOG.debug(
                    "Task with ID '%s' appears to have been cancelled. "
                    "Confirming cancellation to Conductor now. Error was: %s",
                    task_id,
                    utils.get_exception_details(),
                )
                LOG.exception(ex)
                self._rpc_conductor_client.confirm_task_cancellation(
                    ctxt, task_id, str(ex)
                )
            else:
                raise
        except exception.NoSuitableWorkerServiceError:
            if report_to_conductor:
                LOG.warn(
                    "A conductor-side scheduling error has occurred following "
                    "the completion of task '%s'. Ignoring. Error was: %s",
                    task_id,
                    utils.get_exception_details(),
                )
            else:
                raise
        except Exception as ex:
            if report_to_conductor:
                LOG.debug(
                    "Task with ID '%s' has error'd out. Reporting error to "
                    "Conductor now. Error was: %s",
                    task_id,
                    utils.get_exception_details(),
                )
                LOG.exception(ex)
                self._rpc_conductor_client.set_task_error(ctxt, task_id, str(ex))
            else:
                raise

        return None

    def _delete_untracked_worker(
        self, ctxt, task_id, task_type, origin, destination, instance, task_info
    ):
        """Deletes the temporary worker deployed by the given completed task.

        Tasks may still complete after having been given up on (e.g. when they get
        force-cancelled). Their executions being finalized, nothing else would
        delete the workers they deployed.
        """
        cleanup_task_type = constants.TEMPORARY_WORKER_CLEANUP_TASK_TYPES.get(task_type)
        if not cleanup_task_type:
            return

        LOG.warning(
            "Task '%s' (type '%s') completed after having been given up on. "
            "Running %s to delete the worker it deployed.",
            task_id,
            task_type,
            cleanup_task_type,
        )
        try:
            # NOTE: there is no task to report any events to, the conductor refusing
            # the ones of finalized tasks:
            self._exec_task_process(
                ctxt,
                None,
                cleanup_task_type,
                origin,
                destination,
                instance,
                task_info,
                report_to_conductor=False,
            )
            LOG.info("Deleted the worker deployed by task '%s'.", task_id)
        except Exception:
            LOG.exception(
                "Failed to delete the worker deployed by task '%s' (type '%s') for "
                "instance '%s'. It must be deleted manually.",
                task_id,
                task_type,
                instance,
            )

    def get_endpoint_instances(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
        source_environment: dict[Any, Any],
        marker,
        limit,
        instance_name_pattern: str | None,
        refresh: bool = False,
    ) -> list[dict]:
        export_provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_ENDPOINT_INSTANCES, None
        )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        instances_info = export_provider.get_instances(
            ctxt,
            secret_connection_info,
            source_environment,
            last_seen_id=marker,
            limit=limit,
            instance_name_pattern=instance_name_pattern,
            refresh=refresh,
        )
        for instance_info in instances_info:
            schemas.validate_value(
                instance_info, schemas.CORIOLIS_VM_INSTANCE_INFO_SCHEMA
            )

        return instances_info

    def get_endpoint_instance(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
        source_environment: dict[Any, Any],
        instance_name: str,
    ) -> dict:
        provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_ENDPOINT_INSTANCES, None
        )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        instance_info = provider.get_instance(
            ctxt, secret_connection_info, source_environment, instance_name
        )

        schemas.validate_value(instance_info, schemas.CORIOLIS_VM_EXPORT_INFO_SCHEMA)

        return instance_info

    def get_endpoint_destination_options(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
        env: dict[Any, Any],
        option_names: dict[Any, Any],
    ) -> list[dict]:
        provider = providers_factory.get_provider(
            platform_name,
            constants.PROVIDER_TYPE_DESTINATION_ENDPOINT_OPTIONS,
            None,
            raise_if_not_found=False,
        )
        if not provider:
            raise exception.InvalidInput(
                "Provider plugin for platform '%s' does not support listing "
                "destination environment options." % platform_name
            )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        options = provider.get_target_environment_options(
            ctxt, secret_connection_info, env=env, option_names=option_names
        )

        schemas.validate_value(
            options, schemas.CORIOLIS_DESTINATION_ENVIRONMENT_OPTIONS_SCHEMA
        )

        return options

    def get_endpoint_source_minion_pool_options(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
        env: dict[Any, Any],
        option_names: dict[Any, Any],
    ) -> list[dict]:
        provider = providers_factory.get_provider(
            platform_name,
            constants.PROVIDER_TYPE_SOURCE_MINION_POOL,
            None,
            raise_if_not_found=False,
        )
        if not provider:
            raise exception.InvalidInput(
                "Provider plugin for platform '%s' does not support source "
                "minion pool creation or management." % platform_name
            )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        options = provider.get_minion_pool_options(
            ctxt, secret_connection_info, env=env, option_names=option_names
        )

        # NOTE: the structure of option values is the same for minion pools:
        schemas.validate_value(
            options, schemas.CORIOLIS_DESTINATION_ENVIRONMENT_OPTIONS_SCHEMA
        )

        return options

    def get_endpoint_destination_minion_pool_options(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
        env: dict[Any, Any],
        option_names: dict[Any, Any],
    ) -> list[dict]:
        provider = providers_factory.get_provider(
            platform_name,
            constants.PROVIDER_TYPE_DESTINATION_MINION_POOL,
            None,
            raise_if_not_found=False,
        )
        if not provider:
            raise exception.InvalidInput(
                "Provider plugin for platform '%s' does not support "
                "destination minion pool creation or management." % (platform_name)
            )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        options = provider.get_minion_pool_options(
            ctxt, secret_connection_info, env=env, option_names=option_names
        )

        # NOTE: the structure of option values is the same for minion pools:
        schemas.validate_value(
            options, schemas.CORIOLIS_DESTINATION_ENVIRONMENT_OPTIONS_SCHEMA
        )

        return options

    def get_endpoint_source_options(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
        env: dict[Any, Any],
        option_names: dict[Any, Any],
    ) -> list[dict]:
        provider = providers_factory.get_provider(
            platform_name,
            constants.PROVIDER_TYPE_SOURCE_ENDPOINT_OPTIONS,
            None,
            raise_if_not_found=False,
        )
        if not provider:
            raise exception.InvalidInput(
                "Provider plugin for platform '%s' does not support listing "
                "source environment options." % platform_name
            )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        options = provider.get_source_environment_options(
            ctxt, secret_connection_info, env=env, option_names=option_names
        )

        schemas.validate_value(
            options, schemas.CORIOLIS_SOURCE_ENVIRONMENT_OPTIONS_SCHEMA
        )

        return options

    def get_endpoint_networks(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
        env: dict[Any, Any],
    ) -> list[dict]:
        env = env or {}
        provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_ENDPOINT_NETWORKS, None
        )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        networks_info = provider.get_networks(ctxt, secret_connection_info, env)
        for network_info in networks_info:
            schemas.validate_value(network_info, schemas.CORIOLIS_VM_NETWORK_SCHEMA)

        return networks_info

    def get_endpoint_storage(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
        env: dict[Any, Any],
    ) -> dict[str, list]:
        provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_ENDPOINT_STORAGE, None
        )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        storage = provider.get_storage(ctxt, secret_connection_info, env)

        schemas.validate_value(storage, schemas.CORIOLIS_VM_STORAGE_SCHEMA)

        return storage

    def get_endpoint_inventory_csv(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
        source_environment: dict[Any, Any],
    ) -> str:
        provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_ENDPOINT_INVENTORY_EXPORT, None
        )
        if not provider:
            raise exception.InvalidInput(
                "Provider plugin for platform '%s' does not support "
                "VM inventory CSV export." % platform_name
            )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        return provider.export_instance_inventory(
            ctxt, secret_connection_info, source_environment
        )

    def get_available_providers(self, ctxt: context.RequestContext) -> dict[str, dict]:
        return providers_factory.get_available_providers()

    def validate_endpoint_target_environment(
        self, ctxt: context.RequestContext, platform_name: str, target_env: dict
    ) -> tuple[bool, str | None]:
        provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_OS_MORPHING, None
        )
        target_env_schema = provider.get_target_environment_schema()

        is_valid = True
        message = None
        try:
            schemas.validate_value(target_env, target_env_schema)
        except exception.SchemaValidationException as ex:
            LOG.warn(utils.get_exception_details())
            is_valid = False
            message = str(ex)

        return (is_valid, message)

    def validate_endpoint_source_environment(
        self, ctxt: context.RequestContext, platform_name: str, source_env: dict
    ) -> tuple[bool, str | None]:
        provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_TRANSFER_EXPORT, None
        )
        source_env_schema = provider.get_source_environment_schema()

        is_valid = True
        message = None
        try:
            schemas.validate_value(source_env, source_env_schema)
        except exception.SchemaValidationException as ex:
            LOG.warn(utils.get_exception_details())
            is_valid = False
            message = str(ex)

        return (is_valid, message)

    def validate_endpoint_source_minion_pool_options(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        pool_environment: dict[Any, Any],
    ) -> tuple[bool, str | None]:
        provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_SOURCE_MINION_POOL, None
        )
        pool_options_schema = provider.get_minion_pool_environment_schema()

        is_valid = True
        message = None
        try:
            schemas.validate_value(pool_environment, pool_options_schema)
        except exception.SchemaValidationException as ex:
            LOG.warn(utils.get_exception_details())
            is_valid = False
            message = str(ex)

        return (is_valid, message)

    def validate_endpoint_destination_minion_pool_options(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        pool_environment: dict[Any, Any],
    ) -> tuple[bool, str | None]:
        provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_DESTINATION_MINION_POOL, None
        )
        pool_options_schema = provider.get_minion_pool_environment_schema()

        is_valid = True
        message = None
        try:
            schemas.validate_value(pool_environment, pool_options_schema)
        except exception.SchemaValidationException as ex:
            LOG.warn(utils.get_exception_details())
            is_valid = False
            message = str(ex)

        return (is_valid, message)

    def validate_endpoint_connection(
        self,
        ctxt: context.RequestContext,
        platform_name: str,
        connection_info: dict[str, str],
    ) -> tuple:
        provider = providers_factory.get_provider(
            platform_name, constants.PROVIDER_TYPE_ENDPOINT, None
        )

        secret_connection_info = utils.get_secret_connection_info(ctxt, connection_info)

        is_valid = True
        message = None
        try:
            schemas.validate_value(
                secret_connection_info, provider.get_connection_info_schema()
            )
            provider.validate_connection(ctxt, secret_connection_info)
        except exception.SchemaValidationException as ex:
            LOG.debug("Connection info schema validation failed: %s", ex)
            is_valid = False
            message = (
                "Schema validation for the provided connection parameters has "
                "failed. Please ensure that you have included all the "
                "necessary connection parameters and they are all properly "
                "formatted for the '%s' Coriolis plugin in use." % (platform_name)
            )
        except exception.ConnectionValidationException as ex:
            LOG.warn(utils.get_exception_details())
            is_valid = False
            message = str(ex)
        except BaseException as ex:
            LOG.warn(utils.get_exception_details())
            is_valid = False
            message = "An unexpected connection validation exception ocurred: %s" % str(
                ex
            )

        return (is_valid, message)

    def get_provider_schemas(
        self, ctxt: context.RequestContext, platform_name: str, provider_type: int
    ) -> dict[str, dict]:
        provider = providers_factory.get_provider(platform_name, provider_type, None)

        schemas = {}

        if provider_type == constants.PROVIDER_TYPE_ENDPOINT:
            schema = provider.get_connection_info_schema()
            schemas["connection_info_schema"] = schema

        if provider_type == constants.PROVIDER_TYPE_TRANSFER_IMPORT:
            schema = provider.get_target_environment_schema()
            schemas["destination_environment_schema"] = schema

        if provider_type == constants.PROVIDER_TYPE_TRANSFER_EXPORT:
            schema = provider.get_source_environment_schema()
            schemas["source_environment_schema"] = schema

        if provider_type == constants.PROVIDER_TYPE_SOURCE_MINION_POOL:
            schema = provider.get_minion_pool_environment_schema()
            schemas["source_minion_pool_environment_schema"] = schema

        if provider_type == constants.PROVIDER_TYPE_DESTINATION_MINION_POOL:
            schema = provider.get_minion_pool_environment_schema()
            schemas["destination_minion_pool_environment_schema"] = schema

        return schemas

    def get_diagnostics(self, ctxt: context.RequestContext) -> dict:
        return utils.get_diagnostics_info()


def _setup_task_process(mp_log_q):
    # Setting up logging and cfg, needed since this is a new process
    _, args = service.get_worker_count_from_args(sys.argv)
    cfg.CONF(args[1:], project='coriolis', version="1.0.0")
    # Spawn children are started via python -c; avoid <string> file/syslog logs
    utils.setup_logging(disable_file_handlers=True)

    # Log events need to be handled in the parent process
    log_root = logging.getLogger(None).logger
    for handler in list(log_root.handlers):
        log_root.removeHandler(handler)
    log_root.addHandler(handlers.QueueHandler(mp_log_q))


def _task_process(
    ctxt, task_id, task_type, origin, destination, instance, task_info, mp_q, mp_log_q
):
    try:
        _setup_task_process(mp_log_q)

        task_runner = task_runners_factory.get_task_runner_class(task_type)()
        event_handler = _get_event_handler_for_task_type(task_type, ctxt, task_id)

        LOG.debug(
            "Executing task: %(task_id)s, type: %(task_type)s, "
            "origin: %(origin)s, destination: %(destination)s, "
            "instance: %(instance)s, task_info: %(task_info)s",
            {
                "task_id": task_id,
                "task_type": task_type,
                "origin": origin,
                "destination": strutils.mask_dict_password(destination),
                "instance": instance,
                "task_info": utils.sanitize_task_info(task_info),
            },
        )

        task_result = task_runner.run(
            ctxt, instance, origin, destination, task_info, event_handler
        )
        # mq_p.put() doesn't raise if new_task_info is not serializable
        utils.is_serializable(task_result)
        mp_q.put(task_result)
    except Exception as ex:
        mp_q.put(str(ex))
        LOG.exception(ex)
    finally:
        # Signal the log event handler that there are no more events
        mp_log_q.put(None)
