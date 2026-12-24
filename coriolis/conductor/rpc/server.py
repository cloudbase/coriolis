# Copyright 2016 Cloudbase Solutions Srl
# All Rights Reserved.

import copy
import functools
import itertools
import uuid
from typing import Any, Callable, Literal, overload

from oslo_concurrency import lockutils
from oslo_config import cfg
from oslo_db import exception as db_exception
from oslo_log import log as logging

from coriolis import constants, context, exception, keystone, schemas, utils
from coriolis.db import api as db_api
from coriolis.db.sqlalchemy import models
from coriolis.deployer_manager.rpc import client as rpc_deployer_manager_client
from coriolis.licensing import client as licensing_client
from coriolis.minion_manager.rpc import client as rpc_minion_manager_client
from coriolis.scheduler.rpc import client as rpc_scheduler_client
from coriolis.tasks import factory as tasks_factory
from coriolis.transfer_cron.rpc import client as rpc_cron_client
from coriolis.worker.rpc import client as rpc_worker_client

VERSION = "1.0"

LOG = logging.getLogger(__name__)


CONDUCTOR_OPTS = [
    cfg.BoolOpt(
        "debug_os_morphing_errors",
        default=False,
        help="If set, any OSMorphing task which errors out will have "
        "all of its following tasks unscheduled so as to allow "
        "for live debugging of the OSMorphing setup.",
    )
]

CONF = cfg.CONF
CONF.register_opts(CONDUCTOR_OPTS, 'conductor')

TASK_DEADLOCK_ERROR_MESSAGE = (
    "A fatal deadlock has occurred. Further debugging is required. "
    "Please review the Conductor logs and contact support for assistance."
)

SCENARIO_TYPE_TO_LICENSING_RESERVATION_MAP = {
    constants.TRANSFER_SCENARIO_REPLICA: licensing_client.RESERVATION_TYPE_REPLICA,
    constants.TRANSFER_SCENARIO_LIVE_MIGRATION: licensing_client.RESERVATION_TYPE_MIGRATION,
}

ENDPOINT_TYPE_TO_LICENSING_RESERVATION_OVERRIDES = {
    constants.ENDPOINT_TYPE_SAP_LIBVIRT: {
        constants.TRANSFER_SCENARIO_REPLICA: licensing_client.RESERVATION_TYPE_SAP_REPLICA,
        constants.TRANSFER_SCENARIO_LIVE_MIGRATION: licensing_client.RESERVATION_TYPE_SAP_MIGRATION,
    },
}


def _get_reservation_type(
    destination_endpoint: models.Endpoint, scenario: str
) -> str | None:
    """Returns the licensing reservation type for the given transfer
    scenario, taking into account any provider-specific overrides for
    the given destination endpoint's type (e.g. SAP transfers require
    dedicated SAP reservation types)."""
    overrides = ENDPOINT_TYPE_TO_LICENSING_RESERVATION_OVERRIDES.get(
        destination_endpoint.type, {}
    )
    return overrides.get(
        scenario, SCENARIO_TYPE_TO_LICENSING_RESERVATION_MAP.get(scenario)
    )


def endpoint_synchronized(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(self, ctxt: context.RequestContext, endpoint_id, *args, **kwargs):
        @lockutils.synchronized(
            constants.ENDPOINT_LOCK_NAME_FORMAT % endpoint_id, external=True
        )
        def inner() -> models.Endpoint | None:
            return func(self, ctxt, endpoint_id, *args, **kwargs)

        return inner()

    return wrapper


def transfer_synchronized(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(self, ctxt: context.RequestContext, transfer_id, *args, **kwargs):
        @lockutils.synchronized(
            constants.TRANSFER_LOCK_NAME_FORMAT % transfer_id, external=True
        )
        def inner() -> dict | list | None:
            return func(self, ctxt, transfer_id, *args, **kwargs)

        return inner()

    return wrapper


def schedule_synchronized(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(
        self, ctxt: context.RequestContext, transfer_id, schedule_id, *args, **kwargs
    ):
        @lockutils.synchronized(
            constants.SCHEDULE_LOCK_NAME_FORMAT % schedule_id, external=True
        )
        def inner() -> models.TransferSchedule | None:
            return func(self, ctxt, transfer_id, schedule_id, *args, **kwargs)

        return inner()

    return wrapper


def task_synchronized(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(
        self, ctxt: context.RequestContext, task_id: str, *args, **kwargs
    ) -> models.TaskProgressUpdate | None:
        @lockutils.synchronized(
            constants.TASK_LOCK_NAME_FORMAT % task_id, external=True
        )
        def inner() -> models.TaskProgressUpdate | None:
            return func(self, ctxt, task_id, *args, **kwargs)

        return inner()

    return wrapper


def parent_tasks_execution_synchronized(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(
        self, ctxt: context.RequestContext, task_id: str, *args, **kwargs
    ) -> Any:
        task = db_api.get_task(ctxt, task_id)

        @lockutils.synchronized(
            constants.EXECUTION_LOCK_NAME_FORMAT % task.execution_id, external=True
        )
        @lockutils.synchronized(
            constants.TASK_LOCK_NAME_FORMAT % task_id, external=True
        )
        def inner() -> Any:
            return func(self, ctxt, task_id, *args, **kwargs)

        return inner()

    return wrapper


def deployment_synchronized(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(self, ctxt: context.RequestContext, deployment_id, *args, **kwargs):
        @lockutils.synchronized(
            constants.DEPLOYMENT_LOCK_NAME_FORMAT % deployment_id, external=True
        )
        def inner() -> dict | None:
            return func(self, ctxt, deployment_id, *args, **kwargs)

        return inner()

    return wrapper


def tasks_execution_synchronized(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(
        self, ctxt: context.RequestContext, transfer_id, execution_id, *args, **kwargs
    ):
        @lockutils.synchronized(
            constants.EXECUTION_LOCK_NAME_FORMAT % execution_id, external=True
        )
        def inner() -> dict | None:
            return func(self, ctxt, transfer_id, execution_id, *args, **kwargs)

        return inner()

    return wrapper


def region_synchronized(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(self, ctxt: context.RequestContext, region_id, *args, **kwargs):
        @lockutils.synchronized(
            constants.REGION_LOCK_NAME_FORMAT % region_id, external=True
        )
        def inner() -> models.Region | None:
            return func(self, ctxt, region_id, *args, **kwargs)

        return inner()

    return wrapper


def service_synchronized(func: Callable) -> Callable:
    @functools.wraps(func)
    def wrapper(self, ctxt: context.RequestContext, service_id, *args, **kwargs):
        @lockutils.synchronized(
            constants.SERVICE_LOCK_NAME_FORMAT % service_id, external=True
        )
        def inner() -> models.Service:
            return func(self, ctxt, service_id, *args, **kwargs)

        return inner()

    return wrapper


class ConductorServerEndpoint(object):
    def __init__(self):
        self._licensing_client = licensing_client.LicensingClient.from_env()
        self._worker_client_instance = None
        self._scheduler_client_instance = None
        self._transfer_cron_client_instance = None
        self._minion_manager_client_instance = None
        self._deployer_manager_client_instance = None

    # NOTE(aznashwan): it is unsafe to fork processes with pre-instantiated
    # oslo_messaging clients as the underlying thread queues will
    # be invalidated. Considering this class both serves from a "main
    # process" as well as forking child processes, it is safest to
    # instantiate the clients only when needed:
    @property
    def _worker_client(self):
        if not self._worker_client_instance:
            self._worker_client_instance = rpc_worker_client.WorkerClient()
        return self._worker_client_instance

    @property
    def _scheduler_client(self) -> rpc_scheduler_client.SchedulerClient:
        if not self._scheduler_client_instance:
            self._scheduler_client_instance = rpc_scheduler_client.SchedulerClient()
        return self._scheduler_client_instance

    @property
    def _transfer_cron_client(self) -> rpc_cron_client.TransferCronClient:
        if not self._transfer_cron_client_instance:
            self._transfer_cron_client_instance = rpc_cron_client.TransferCronClient()
        return self._transfer_cron_client_instance

    @property
    def _minion_manager_client(self) -> rpc_minion_manager_client.MinionManagerClient:
        if not self._minion_manager_client_instance:
            self._minion_manager_client_instance = (
                rpc_minion_manager_client.MinionManagerClient()
            )
        return self._minion_manager_client_instance

    @property
    def _deployer_manager_client(
        self,
    ) -> rpc_deployer_manager_client.DeployerManagerClient:
        if not self._deployer_manager_client_instance:
            self._deployer_manager_client_instance = (
                rpc_deployer_manager_client.DeployerManagerClient()
            )
        return self._deployer_manager_client_instance

    def get_all_diagnostics(self, ctxt: context.RequestContext) -> list[dict]:
        client_objects: dict[str, Any] = {
            "conductor": self,
            "transfer_cron": self._transfer_cron_client,
            "minion_manager": self._minion_manager_client,
            "scheduler": self._scheduler_client,
        }

        worker_services = []
        try:
            # this will return all registered worker services:
            worker_services = self._scheduler_client.get_workers_for_specs(ctxt)
            client_objects.update(
                {
                    "worker_%s" % wrk['host']: (
                        rpc_worker_client.WorkerClient.from_service_definition(
                            wrk, timeout=10
                        )
                    )
                    for wrk in worker_services
                }
            )
        except Exception:
            LOG.warn(
                "Exception occurred while listing worker services for "
                "diagnostics fetching. Exception was: %s",
                utils.get_exception_details(),
            )

        diagnostics = []
        for service_name, service_client in client_objects.items():
            try:
                diagnostics.append(service_client.get_diagnostics(ctxt))
            except Exception:
                LOG.warn(
                    "Exception occurred while fetching diagnostics for service"
                    " '%s'. Exception was: %s",
                    service_name,
                    utils.get_exception_details(),
                )

        for worker_service in self._scheduler_client.get_workers_for_specs(ctxt):
            worker_rpc = rpc_worker_client.WorkerClient.from_service_definition(
                worker_service
            )
            try:
                diagnostics.append(worker_rpc.get_diagnostics(ctxt))
            except Exception:
                LOG.warn(
                    "Exception occurred while fetching diagnostics for "
                    "worker service '%s'. Error was: %s",
                    worker_service['host'],
                    utils.get_exception_details(),
                )

        return diagnostics

    def _get_worker_service_rpc_for_specs(
        self,
        ctxt: context.RequestContext,
        provider_requirements: dict | None = None,
        region_sets: list | None = None,
        enabled: bool = True,
        random_choice: bool = False,
        raise_on_no_matches: bool = True,
    ) -> rpc_worker_client.WorkerClient:
        selected_service = self._scheduler_client.get_worker_service_for_specs(
            ctxt,
            provider_requirements=provider_requirements,
            region_sets=region_sets,
            enabled=enabled,
            random_choice=random_choice,
            raise_on_no_matches=raise_on_no_matches,
        )
        service = db_api.get_service(ctxt, selected_service["id"])
        return rpc_worker_client.WorkerClient.from_service_definition(service)

    def _check_delete_reservation_for_transfer(
        self, transfer_action: models.Transfer
    ) -> None:
        action_id = transfer_action.base_id
        if not self._licensing_client:
            LOG.warn(
                "Licensing client not instantiated. Skipping deletion of "
                "reservation for transfer action '%s'",
                action_id,
            )
            return

        reservation_id = transfer_action.reservation_id
        if reservation_id:
            try:
                self._licensing_client.delete_reservation(reservation_id)
            except (Exception, KeyboardInterrupt):
                LOG.warn(
                    "Failed to delete reservation with ID '%s' for transfer "
                    "action with ID '%s'. Skipping. Exception\n%s",
                    reservation_id,
                    action_id,
                    utils.get_exception_details(),
                )

    def _create_reservation_for_transfer(
        self, transfer: models.Transfer, destination_endpoint: models.Endpoint
    ) -> dict | None:
        action_id = transfer.base_id
        scenario = transfer.scenario
        reservation_type = _get_reservation_type(destination_endpoint, scenario)
        if not reservation_type:
            raise exception.LicensingException(
                message="Could not determine reservation type for transfer "
                f"'{action_id}' with scenario '{transfer.scenario}'."
            )  # noqa
        if not self._licensing_client:
            LOG.warn(
                "Licensing client not instantiated. Skipping creation of "
                "reservation for transfer action '%s'",
                action_id,
            )
            return None

        ninstances = len(transfer.instances)
        LOG.debug(
            "Attempting to create '%s' reservation for %d instances for "
            "transfer action with ID '%s'.",
            reservation_type,
            ninstances,
            action_id,
        )
        reservation = self._licensing_client.add_reservation(
            reservation_type, ninstances
        )

        LOG.info(
            f"Sucessfully created licensing reservation for transfer "
            f"with ID '{action_id}' with properties: {reservation}"
        )
        transfer.reservation_id = reservation['id']

        return reservation

    def _get_licensing_reservation_for_action(
        self, transfer_action: models.Transfer
    ) -> dict | None:
        action_id = transfer_action.base_id
        if not self._licensing_client:
            LOG.warn(
                f"Licensing client not instantiated. Skipping getting "
                f"reservation for transfer action '{action_id}'"
            )
            return None

        reservation_id = transfer_action.reservation_id
        if not reservation_id:
            LOG.warn(f"No reservation_id set on transfer action '{action_id}'")
            return None

        return self._licensing_client.get_reservation(reservation_id)

    def _check_mark_reservation_fulfilled(
        self,
        transfer_action: models.Transfer,
        must_unfulfilled: bool = False,
    ) -> None:
        action_id = transfer_action.id
        reservation = self._get_licensing_reservation_for_action(transfer_action)
        if not reservation:
            LOG.info(
                f"No licensing reservation found for transfer action "
                f"'{action_id}'. Skipping marking fulfilled."
            )
            return

        reservation_id = reservation['id']
        fulfilled = reservation.get("fulfilled_at", None)
        if fulfilled:
            if must_unfulfilled:
                raise exception.Conflict(
                    f"A licensing reservation with ID {reservation_id} "
                    "already exists and has been marked as fulfilled "
                    "within the licensing server. Please create a new "
                    "transfer operation in order to obtain a new "
                    "reservation."
                )
            LOG.debug(
                f"Reservation with ID '{reservation_id}' for transfer "
                f"transfer action '{action_id}' was already marked as "
                f"fulfilled"
            )
        else:
            self._licensing_client.mark_reservation_fulfilled(reservation_id)
            LOG.debug(
                f"Successfully marked reservation with ID '{reservation_id}' "
                f"for transfer action '{action_id}' as fulfilled"
            )

    def _check_reservation_for_transfer(
        self, ctxt: context.RequestContext, transfer: models.Transfer
    ) -> None:
        scenario = transfer.scenario
        destination_endpoint = self.get_endpoint(ctxt, transfer.destination_endpoint_id)
        reservation_type = _get_reservation_type(destination_endpoint, scenario)
        if not reservation_type:
            raise exception.LicensingException(
                message="Could not determine reservation type for transfer "
                f"'{transfer.id}' with scenario "
                f"'{transfer.scenario}'."
            )

        action_id = transfer.base_id
        if not self._licensing_client:
            LOG.warn(
                "Licensing client not instantiated. Skipping checking of "
                "reservation for transfer action '%s'",
                action_id,
            )
            return

        reservation_id = transfer.reservation_id
        if reservation_id:
            LOG.debug(
                "Attempting to check reservation with ID '%s' for transfer action '%s'",
                reservation_id,
                action_id,
            )
            try:
                # NOTE: the licensing server handles fulfilled reservations
                # on refresh itself, depending on the type of reservation
                transfer.reservation_id = (
                    self._licensing_client.check_refresh_reservation(reservation_id)[
                        'id'
                    ]
                )
            except Exception as ex:
                exc_code = getattr(ex, 'code', None)
                if exc_code == 403:
                    LOG.debug(
                        "Licensing server refused refresh of fulfilled '%s' "
                        "reservation '%s' for action '%s'. Trace was: %s",
                        reservation_type,
                        reservation_id,
                        action_id,
                        utils.get_exception_details(),
                    )
                    raise exception.LicenceReservationFulfilledException(
                        scenario=scenario.replace('_', ' ').title(),
                        action_id=transfer.id,
                        reservation_id=reservation_id,
                        reservation_type=reservation_type,
                    )
                if exc_code in [404, 409]:
                    if exc_code == 409:
                        LOG.debug(
                            "Licensing-side conflict occurred while trying to "
                            "check the existing reservation '%s' for action "
                            "'%s'. Attempting to create a new reservation. "
                            "Trace was: %s",
                            reservation_id,
                            action_id,
                            utils.get_exception_details(),
                        )
                    elif exc_code == 404:
                        LOG.debug(
                            "Could not find previous reservation with ID '%s' "
                            "for action '%s'. Attempting to create a new "
                            "reservation. Trace was: %s",
                            reservation_id,
                            action_id,
                            utils.get_exception_details(),
                        )
                    self._create_reservation_for_transfer(
                        transfer, destination_endpoint
                    )
                else:
                    raise ex
        else:
            LOG.info(
                f"Transfer action '{action_id}' has no reservation ID set, "
                f"attempting to create a new one for it"
            )
            self._create_reservation_for_transfer(transfer, destination_endpoint)

    def create_endpoint(
        self,
        ctxt: context.RequestContext,
        name: str,
        endpoint_type: str,
        description: str,
        connection_info: dict[str, str],
        mapped_regions: list[str] | None = None,
    ) -> models.Endpoint:
        endpoint = models.Endpoint()
        endpoint.id = str(uuid.uuid4())
        endpoint.name = name
        endpoint.type = endpoint_type
        endpoint.description = description
        endpoint.connection_info = connection_info

        db_api.add_endpoint(ctxt, endpoint)
        LOG.info("Endpoint created: %s", endpoint.id)

        # add region associations:
        if mapped_regions:
            try:
                db_api.update_endpoint(
                    ctxt, endpoint.id, {"mapped_regions": mapped_regions}
                )
            except Exception:
                LOG.warn(
                    "Error adding region mappings during new endpoint "
                    "creation (name: %s), cleaning up endpoint and all "
                    "created mappings for regions: %s",
                    endpoint.name,
                    mapped_regions,
                )
                db_api.delete_endpoint(ctxt, endpoint.id)
                raise

        return self.get_endpoint(ctxt, endpoint.id)

    @endpoint_synchronized
    def update_endpoint(
        self, ctxt: context.RequestContext, endpoint_id: str, updated_values: dict
    ) -> models.Endpoint:
        LOG.info(
            "Attempting to update endpoint '%s' with payload: %s",
            endpoint_id,
            updated_values,
        )
        db_api.update_endpoint(ctxt, endpoint_id, updated_values)
        LOG.info("Endpoint updated: %s", endpoint_id)
        return db_api.get_endpoint(ctxt, endpoint_id)

    def get_endpoints(self, ctxt: context.RequestContext) -> list[Any]:
        return db_api.get_endpoints(ctxt)

    @endpoint_synchronized
    def get_endpoint(
        self, ctxt: context.RequestContext, endpoint_id: str
    ) -> models.Endpoint | None:
        endpoint = db_api.get_endpoint(ctxt, endpoint_id)
        if not endpoint:
            raise exception.NotFound("Endpoint with ID '%s' not found." % endpoint_id)
        return endpoint

    @endpoint_synchronized
    def delete_endpoint(self, ctxt: context.RequestContext, endpoint_id: str) -> None:
        q_transfers_count = db_api.get_endpoint_transfers_count(ctxt, endpoint_id)
        if q_transfers_count != 0:
            raise exception.NotAuthorized(
                "%s transfers would be orphaned!" % q_transfers_count
            )
        db_api.delete_endpoint(ctxt, endpoint_id)

    def get_endpoint_instances(
        self,
        ctxt: context.RequestContext,
        endpoint_id: str,
        source_environment: dict[Any, Any],
        marker,
        limit,
        instance_name_pattern: str | None,
        refresh: bool = False,
    ) -> list[dict]:
        endpoint = self.get_endpoint(ctxt, endpoint_id)

        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[[reg.id for reg in endpoint.mapped_regions]],
            provider_requirements={
                endpoint.type: [constants.PROVIDER_TYPE_ENDPOINT_INSTANCES]
            },
        )
        return worker_rpc.get_endpoint_instances(
            ctxt,
            endpoint.type,
            endpoint.connection_info,
            source_environment,
            marker,
            limit,
            instance_name_pattern,
            refresh=refresh,
        )

    def get_endpoint_instance(
        self,
        ctxt: context.RequestContext,
        endpoint_id: str,
        source_environment: dict[Any, Any],
        instance_name: str,
    ) -> dict:
        endpoint = self.get_endpoint(ctxt, endpoint_id)

        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[[reg.id for reg in endpoint.mapped_regions]],
            provider_requirements={
                endpoint.type: [constants.PROVIDER_TYPE_ENDPOINT_INSTANCES]
            },
        )

        return worker_rpc.get_endpoint_instance(
            ctxt,
            endpoint.type,
            endpoint.connection_info,
            source_environment,
            instance_name,
        )

    def get_endpoint_source_options(
        self,
        ctxt: context.RequestContext,
        endpoint_id: str,
        env: dict | None,
        option_names: list[str] | None,
    ) -> list[dict]:
        endpoint = self.get_endpoint(ctxt, endpoint_id)

        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[[reg.id for reg in endpoint.mapped_regions]],
            provider_requirements={
                endpoint.type: [constants.PROVIDER_TYPE_SOURCE_ENDPOINT_OPTIONS]
            },
        )

        return worker_rpc.get_endpoint_source_options(
            ctxt, endpoint.type, endpoint.connection_info, env, option_names
        )

    def get_endpoint_destination_options(
        self,
        ctxt: context.RequestContext,
        endpoint_id: str,
        env: dict | None,
        option_names: list[str] | None,
    ) -> list[dict]:
        endpoint = self.get_endpoint(ctxt, endpoint_id)

        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[[reg.id for reg in endpoint.mapped_regions]],
            provider_requirements={
                endpoint.type: [constants.PROVIDER_TYPE_DESTINATION_ENDPOINT_OPTIONS]
            },
        )
        return worker_rpc.get_endpoint_destination_options(
            ctxt, endpoint.type, endpoint.connection_info, env, option_names
        )

    def get_endpoint_networks(
        self, ctxt: context.RequestContext, endpoint_id: str, env: dict[Any, Any]
    ) -> list[dict]:
        endpoint = self.get_endpoint(ctxt, endpoint_id)

        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[[reg.id for reg in endpoint.mapped_regions]],
            provider_requirements={
                endpoint.type: [constants.PROVIDER_TYPE_ENDPOINT_NETWORKS]
            },
        )

        return worker_rpc.get_endpoint_networks(
            ctxt, endpoint.type, endpoint.connection_info, env
        )

    def get_endpoint_storage(
        self, ctxt: context.RequestContext, endpoint_id: str, env: dict[Any, Any]
    ) -> dict[str, list]:
        endpoint = self.get_endpoint(ctxt, endpoint_id)

        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[[reg.id for reg in endpoint.mapped_regions]],
            provider_requirements={
                endpoint.type: [constants.PROVIDER_TYPE_ENDPOINT_STORAGE]
            },
        )

        return worker_rpc.get_endpoint_storage(
            ctxt, endpoint.type, endpoint.connection_info, env
        )

    def get_endpoint_inventory_csv(
        self,
        ctxt: context.RequestContext,
        endpoint_id: str,
        source_environment: dict[Any, Any],
    ) -> str:
        endpoint = self.get_endpoint(ctxt, endpoint_id)

        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[[reg.id for reg in endpoint.mapped_regions]],
            provider_requirements={
                endpoint.type: [constants.PROVIDER_TYPE_ENDPOINT_INVENTORY_EXPORT]
            },
        )

        return worker_rpc.get_endpoint_inventory_csv(
            ctxt, endpoint.type, endpoint.connection_info, source_environment
        )

    def validate_endpoint_connection(
        self, ctxt: context.RequestContext, endpoint_id: str
    ) -> tuple:
        endpoint = self.get_endpoint(ctxt, endpoint_id)

        return self._validate_endpoint_connection_info(
            ctxt,
            endpoint.type,
            endpoint.connection_info,
            [reg.id for reg in endpoint.mapped_regions],
        )

    def validate_endpoint_connection_info(
        self,
        ctxt: context.RequestContext,
        platform,
        connection_info,
        mapped_regions=None,
    ):
        return self._validate_endpoint_connection_info(
            ctxt, platform, connection_info, mapped_regions
        )

    def _validate_endpoint_connection_info(
        self,
        ctxt: context.RequestContext,
        platform,
        connection_info,
        mapped_regions=None,
    ):
        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[mapped_regions or []],
            provider_requirements={platform: [constants.PROVIDER_TYPE_ENDPOINT]},
        )

        return worker_rpc.validate_endpoint_connection(ctxt, platform, connection_info)

    def validate_endpoint_target_environment(
        self, ctxt: context.RequestContext, endpoint_id: str, target_env: dict
    ) -> tuple[bool, str | None]:
        endpoint = self.get_endpoint(ctxt, endpoint_id)
        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[[reg.id for reg in endpoint.mapped_regions]],
            provider_requirements={endpoint.type: [constants.PROVIDER_TYPE_ENDPOINT]},
        )

        return worker_rpc.validate_endpoint_target_environment(
            ctxt, endpoint.type, target_env
        )

    def validate_endpoint_source_environment(
        self, ctxt: context.RequestContext, endpoint_id: str, source_env: dict
    ) -> tuple[bool, str | None]:
        endpoint = self.get_endpoint(ctxt, endpoint_id)

        worker_rpc = self._get_worker_service_rpc_for_specs(
            ctxt,
            enabled=True,
            region_sets=[[reg.id for reg in endpoint.mapped_regions]],
            provider_requirements={endpoint.type: [constants.PROVIDER_TYPE_ENDPOINT]},
        )

        return worker_rpc.validate_endpoint_source_environment(
            ctxt, endpoint.type, source_env
        )

    def get_available_providers(self, ctxt: context.RequestContext) -> dict[str, dict]:
        worker_rpc = rpc_worker_client.WorkerClient.from_service_definition(
            self._scheduler_client.get_any_worker_service(ctxt)
        )
        return worker_rpc.get_available_providers(ctxt)

    def get_provider_schemas(
        self, ctxt: context.RequestContext, platform_name: str, provider_type: int
    ) -> dict[str, dict]:
        # TODO(aznashwan): merge or version/namespace schemas for each worker?
        worker_rpc = rpc_worker_client.WorkerClient.from_service_definition(
            self._scheduler_client.get_any_worker_service(ctxt)
        )
        return worker_rpc.get_provider_schemas(ctxt, platform_name, provider_type)

    @staticmethod
    def _create_task(
        instance: str,
        task_type: str,
        execution: models.TasksExecution,
        depends_on: list | None = None,
        on_error: bool = False,
        on_error_only: bool = False,
    ) -> models.Task:
        """Creates a task with the given properties.

        NOTE: for on_error and on_error_only tasks, the parent dependencies who
        are the ones which require cleanup should also be included!
        Ex: for the DELETE_OS_MORPHING_RESOURCES task, include both the
        OSMorphing task, as well as the DEPLOY_OS_MORPHIN_RESOURCES one!
        """
        task = models.Task()
        task.id = str(uuid.uuid4())
        task.instance = instance
        task.execution = execution
        task.task_type = task_type
        task.depends_on = depends_on
        task.on_error = on_error
        task.index = len(task.execution.tasks) + 1

        # non-error tasks are automatically set to scheduled:
        if not on_error and not on_error_only:
            task.status = constants.TASK_STATUS_SCHEDULED
        else:
            task.status = constants.TASK_STATUS_ON_ERROR_ONLY
            # on-error-only tasks remain marked as such
            # regardless of dependencies:
            if on_error_only:
                task.on_error = True
            # plain on-error but depend on already-defined
            # scheduled tasks count as scheduled:
            elif depends_on:
                for task_id in depends_on:
                    if [
                        t
                        for t in task.execution.tasks
                        if t.id == task_id
                        and (t.status != (constants.TASK_STATUS_ON_ERROR_ONLY))
                    ]:
                        task.status = constants.TASK_STATUS_SCHEDULED
                        break
            # on_error tasks with no deps are automatically scheduled:
            else:
                task.status = constants.TASK_STATUS_SCHEDULED

        return task

    def _get_task_origin(
        self, ctxt: context.RequestContext, action: models.Deployment | models.Transfer
    ) -> dict:
        endpoint = self.get_endpoint(ctxt, action.origin_endpoint_id)
        return {
            "connection_info": endpoint.connection_info,
            "type": endpoint.type,
            "source_environment": action.source_environment,
        }

    def _get_task_destination(
        self, ctxt: context.RequestContext, action: models.Deployment | models.Transfer
    ) -> dict:
        endpoint = self.get_endpoint(ctxt, action.destination_endpoint_id)
        return {
            "connection_info": endpoint.connection_info,
            "type": endpoint.type,
            "target_environment": action.destination_environment,
        }

    def _get_worker_service_rpc_for_task(
        self,
        ctxt: context.RequestContext,
        task: models.Task,
        origin_endpoint: models.Endpoint,
        destination_endpoint: models.Endpoint,
        retry_count: int = 5,
        retry_period: int = 2,
        random_choice: bool = True,
    ) -> rpc_worker_client.WorkerClient:
        worker_service = None
        try:
            worker_service = self._scheduler_client.get_worker_service_for_task(
                ctxt,
                {"id": task.id, "task_type": task.task_type},
                origin_endpoint,
                destination_endpoint,
                retry_count=retry_count,
                retry_period=retry_period,
                random_choice=random_choice,
            )
        except Exception as ex:
            LOG.debug(
                "Failed to get worker service for task '%s'. Updating status "
                "to unscheduleable. Error trace was: %s",
                task.id,
                utils.get_exception_details(),
            )
            db_api.set_task_status(
                ctxt,
                task.id,
                constants.TASK_STATUS_FAILED_TO_SCHEDULE,
                exception_details=str(ex),
            )
            raise

        return rpc_worker_client.WorkerClient.from_service_definition(worker_service)

    def _begin_tasks(
        self,
        ctxt: context.RequestContext,
        action: models.Deployment | models.Transfer,
        execution: models.TasksExecution,
        task_info_override=None,
        scheduling_retry_count: int = 5,
        scheduling_retry_period: int = 2,
        delete_trust_id: bool = True,
    ) -> None:
        """Starts all non-error-only tasks which have no depencies."""
        if not ctxt.trust_id:
            keystone.create_trust(ctxt)
            ctxt.delete_trust_id = delete_trust_id

        task_info = action.info
        if task_info_override is not None:
            task_info = task_info_override

        origin = self._get_task_origin(ctxt, action)
        destination = self._get_task_destination(ctxt, action)
        origin_endpoint = db_api.get_endpoint(ctxt, action.origin_endpoint_id)
        destination_endpoint = db_api.get_endpoint(ctxt, action.destination_endpoint_id)

        newly_started_tasks = []
        for task in execution.tasks:
            if not task.depends_on and (task.status == constants.TASK_STATUS_SCHEDULED):
                LOG.info(
                    "Starting dependency-less task '%s' for execution '%s'",
                    task.id,
                    execution.id,
                )
                db_api.set_task_status(ctxt, task.id, constants.TASK_STATUS_PENDING)
                try:
                    worker_rpc = self._get_worker_service_rpc_for_task(
                        ctxt,
                        task,
                        origin_endpoint,
                        destination_endpoint,
                        retry_count=scheduling_retry_count,
                        retry_period=scheduling_retry_period,
                    )
                    worker_rpc.begin_task(
                        ctxt,
                        task_id=task.id,
                        task_type=task.task_type,
                        origin=origin,
                        destination=destination,
                        instance=task.instance,
                        task_info=task_info.get(task.instance, {}),
                    )
                except Exception:
                    LOG.warn(
                        "Error occured while starting new task '%s'. "
                        "Cancelling execution '%s'. Error was: %s",
                        task.id,
                        execution.id,
                        utils.get_exception_details(),
                    )
                    self._cancel_tasks_execution(ctxt, execution, requery=True)
                    raise
                newly_started_tasks.append(task.id)

        if newly_started_tasks:
            LOG.info(
                "Started the following tasks for Execution '%s': %s",
                execution.id,
                newly_started_tasks,
            )
            self._set_tasks_execution_status(
                ctxt, execution, constants.TASK_STATUS_RUNNING
            )
        else:
            # NOTE: this should never happen if _check_execution_tasks_sanity
            # was called before this method:
            raise exception.InvalidActionTasksExecutionState(
                "No tasks were started at the beginning of execution '%s'"
                % (execution.id)
            )

    def _check_execution_tasks_sanity(
        self, execution: models.TasksExecution, initial_task_info: dict
    ) -> None:
        """Checks whether the given execution's tasks are:
        - properly odered and not set to deadlock off the bat
        - properly manipulate the task_info in the right order
        """
        all_instances_in_tasks = {t.instance for t in execution.tasks}
        if not all_instances_in_tasks:
            return
        if initial_task_info is None:
            initial_task_info = {}

        def _check_task_cls_param_requirements(
            task: models.Task, instance_task_info_keys: set[str]
        ) -> list[str]:
            task_cls = tasks_factory.get_task_runner_class(task.task_type)
            missing_params = [
                p
                for p in task_cls.get_required_task_info_properties()
                if p not in instance_task_info_keys
            ]
            if missing_params:
                raise exception.TaskParametersException(
                    "The following task parameters for instance '%s' "
                    "are missing from the task_info for task '%s' of "
                    "type '%s': %s"
                    % (task.instance, task.id, task.task_type, missing_params)
                )
            return task_cls.get_returned_task_info_properties()

        all_tasks_by_id = {t.id: t for t in execution.tasks}
        task_info_by_instance = {
            inst: set(initial_task_info.get(inst, {}).keys())
            for inst in all_instances_in_tasks
        }

        tasks_to_process = {t.id: t for t in execution.tasks}
        if not tasks_to_process:
            return
        processed_tasks: set[str] = set()
        while tasks_to_process:
            queued_tasks = []
            for task in tasks_to_process.values():
                if task.status not in (
                    constants.TASK_STATUS_SCHEDULED,
                    constants.TASK_STATUS_ON_ERROR_ONLY,
                ):
                    raise exception.InvalidTaskState(
                        "Invalid initial state '%s' for task '%s' "
                        "of type '%s'." % (task.status, task.id, task.task_type)
                    )
                if not task.depends_on:
                    queued_tasks.append(task)
                else:
                    dep_ids = list(task.depends_on)
                    missing = [
                        dep_id for dep_id in dep_ids if dep_id not in all_tasks_by_id
                    ]
                    if missing:
                        raise exception.TaskDependencyException(
                            "Task '%s' (type '%s') for instance '%s' "
                            "has non-existent tasks referenced as "
                            "dependencies: %s"
                            % (task.id, task.task_type, task.instance, missing)
                        )
                    if all(dep_id in processed_tasks for dep_id in dep_ids):
                        queued_tasks.append(task)

            if not queued_tasks:
                raise exception.ExecutionDeadlockException(
                    "Execution '%s' (type '%s') is bound to be deadlocked: "
                    "cannot schedule a next wave. Remaining: %s. "
                    "Processed: %s"
                    % (
                        execution.id,
                        execution.type,
                        {t.id: t.depends_on for t in tasks_to_process.values()},
                        list(processed_tasks),
                    )
                )

            new_fields_by_task = {}
            for task in queued_tasks:
                new_fields_by_task[task] = _check_task_cls_param_requirements(
                    task, task_info_by_instance[task.instance]
                )
            modified_by_inst_field: dict[tuple[str, str], list[models.Task]] = {}
            for task, new_fields in new_fields_by_task.items():
                for new_field in new_fields:
                    key = (task.instance, new_field)
                    modified_by_inst_field.setdefault(key, []).append(task)
            conflicts = {
                (inst, field): [t.task_type for t in tlist]
                for (inst, field), tlist in modified_by_inst_field.items()
                if len(tlist) > 1
            }
            if conflicts:
                raise exception.TaskFieldsConflict(
                    "There are fields which will encounter a state "
                    "conflict for execution '%s' (type '%s') (instance+field) "
                    "and tasks: %s" % (execution.id, execution.type, conflicts)
                )

            for _task, new_fields in new_fields_by_task.items():
                for new_field in new_fields:
                    task_info_by_instance[_task.instance].add(new_field)
            for task in queued_tasks:
                processed_tasks.add(task.id)
                tasks_to_process.pop(task.id, None)
            LOG.debug(
                "Sanity check wave for execution '%s': %s",
                execution.id,
                [(t.id, t.task_type, t.instance) for t in queued_tasks],
            )

        LOG.debug(
            "Successfully checked all tasks for execution '%s' (type '%s') "
            "for ordering or state conflicts.",
            execution.id,
            execution.type,
        )

    @transfer_synchronized
    def execute_transfer_tasks(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        shutdown_instances: bool,
        auto_deploy: bool = False,
    ) -> dict:
        transfer = self._get_transfer(ctxt, transfer_id, include_task_info=True)
        self._check_transfer_running_executions(ctxt, transfer)
        self._check_minion_pools_for_action(ctxt, transfer)
        self._check_reservation_for_transfer(ctxt, transfer)

        execution = models.TasksExecution()
        execution.id = str(uuid.uuid4())
        execution.action = transfer
        execution.status = constants.EXECUTION_STATUS_UNEXECUTED
        execution.type = constants.EXECUTION_TYPE_TRANSFER_EXECUTION

        # TODO(aznashwan): have these passed separately to the relevant
        # provider methods. They're currently passed directly inside
        # dest-env by the API service when accepting the call, but we
        # re-overwrite them here in case of Transfer updates.
        dest_env = copy.deepcopy(transfer.destination_environment)
        dest_env['network_map'] = transfer.network_map
        dest_env['storage_mappings'] = transfer.storage_mappings

        for instance in execution.action.instances:
            # NOTE: we default/convert the volumes info to an empty list
            # to preserve backwards-compatibility with older versions
            # of Coriolis dating before the scheduling overhaul (PR##114)
            if instance not in transfer.info:
                transfer.info[instance] = {'volumes_info': []}
            elif transfer.info[instance].get('volumes_info') is None:
                transfer.info[instance]['volumes_info'] = []
            # NOTE: we update all of the param values before triggering an
            # execution to ensure that the latest parameters are used:
            transfer.info[instance].update(
                {
                    "source_environment": transfer.source_environment,
                    "target_environment": dest_env,
                }
            )
            # TODO(aznashwan): have these passed separately to the relevant
            # provider methods (they're currently passed directly inside
            # dest-env by the API service when accepting the call)
            # "network_map": network_map,
            # "storage_mappings": storage_mappings,

            validate_transfer_source_inputs_task = self._create_task(
                instance, constants.TASK_TYPE_VALIDATE_TRANSFER_SOURCE_INPUTS, execution
            )

            get_instance_info_task = self._create_task(
                instance, constants.TASK_TYPE_GET_INSTANCE_INFO, execution
            )

            validate_transfer_destination_inputs_task = self._create_task(
                instance,
                constants.TASK_TYPE_VALIDATE_TRANSFER_DESTINATION_INPUTS,
                execution,
                depends_on=[get_instance_info_task.id],
            )

            disk_deployment_depends_on = []
            validate_origin_minion_task = None
            if transfer.origin_minion_pool_id:
                # NOTE: these values are required for the
                # _check_execution_tasks_sanity call but
                # will be populated later when the pool
                # allocations actually happen:
                transfer.info[instance].update(
                    {
                        "origin_minion_machine_id": None,
                        "origin_minion_provider_properties": None,
                        "origin_minion_connection_info": None,
                    }
                )
                validate_origin_minion_task = self._create_task(
                    instance,
                    constants.TASK_TYPE_VALIDATE_SOURCE_MINION_POOL_COMPATIBILITY,  # noqa: E501
                    execution,
                    depends_on=[
                        get_instance_info_task.id,
                        validate_transfer_source_inputs_task.id,
                    ],
                )
                disk_deployment_depends_on.append(validate_origin_minion_task.id)
            else:
                disk_deployment_depends_on.append(
                    validate_transfer_source_inputs_task.id
                )

            validate_destination_minion_task = None
            if transfer.destination_minion_pool_id:
                # NOTE: these values are required for the
                # _check_execution_tasks_sanity call but
                # will be populated later when the pool
                # allocations actually happen:
                transfer.info[instance].update(
                    {
                        "destination_minion_machine_id": None,
                        "destination_minion_provider_properties": None,
                        "destination_minion_connection_info": None,
                        "destination_minion_backup_writer_connection_info": None,
                    }
                )
                validate_destination_minion_task = self._create_task(
                    instance,
                    constants.TASK_TYPE_VALIDATE_DESTINATION_MINION_POOL_COMPATIBILITY,  # noqa: E501
                    execution,
                    depends_on=[validate_transfer_destination_inputs_task.id],
                )
                disk_deployment_depends_on.append(validate_destination_minion_task.id)
            else:
                disk_deployment_depends_on.append(
                    validate_transfer_destination_inputs_task.id
                )

            deploy_transfer_disks_task = self._create_task(
                instance,
                constants.TASK_TYPE_DEPLOY_TRANSFER_DISKS,
                execution,
                depends_on=disk_deployment_depends_on,
            )

            shutdown_deps = []
            deploy_transfer_source_resources_task = None
            if not transfer.origin_minion_pool_id:
                deploy_transfer_source_resources_task = self._create_task(
                    instance,
                    constants.TASK_TYPE_DEPLOY_TRANSFER_SOURCE_RESOURCES,
                    execution,
                    depends_on=[deploy_transfer_disks_task.id],
                )
                shutdown_deps.append(deploy_transfer_source_resources_task)

            attach_destination_minion_disks_task = None
            deploy_transfer_target_resources_task = None
            if transfer.destination_minion_pool_id:
                ttyp = constants.TASK_TYPE_ATTACH_VOLUMES_TO_DESTINATION_MINION
                attach_destination_minion_disks_task = self._create_task(
                    instance,
                    ttyp,
                    execution,
                    depends_on=[deploy_transfer_disks_task.id],
                )
                shutdown_deps.append(attach_destination_minion_disks_task)
            else:
                deploy_transfer_target_resources_task = self._create_task(
                    instance,
                    constants.TASK_TYPE_DEPLOY_TRANSFER_TARGET_RESOURCES,
                    execution,
                    depends_on=[deploy_transfer_disks_task.id],
                )
                shutdown_deps.append(deploy_transfer_target_resources_task)

            depends_on = [t.id for t in shutdown_deps]
            if shutdown_instances:
                shutdown_instance_task = self._create_task(
                    instance,
                    constants.TASK_TYPE_SHUTDOWN_INSTANCE,
                    execution,
                    depends_on=depends_on,
                )
                depends_on = [shutdown_instance_task.id]

            replicate_disks_task = self._create_task(
                instance,
                constants.TASK_TYPE_REPLICATE_DISKS,
                execution,
                depends_on=depends_on,
            )

            if transfer.origin_minion_pool_id:
                assert validate_origin_minion_task is not None
                self._create_task(
                    instance,
                    constants.TASK_TYPE_RELEASE_SOURCE_MINION,
                    execution,
                    depends_on=[
                        validate_origin_minion_task.id,
                        replicate_disks_task.id,
                    ],
                    on_error=True,
                )
            else:
                assert deploy_transfer_source_resources_task is not None
                self._create_task(
                    instance,
                    constants.TASK_TYPE_DELETE_TRANSFER_SOURCE_RESOURCES,
                    execution,
                    depends_on=[
                        deploy_transfer_source_resources_task.id,
                        replicate_disks_task.id,
                    ],
                    on_error=True,
                )

            if transfer.destination_minion_pool_id:
                assert attach_destination_minion_disks_task is not None
                detach_volumes_from_minion_task = self._create_task(
                    instance,
                    constants.TASK_TYPE_DETACH_VOLUMES_FROM_DESTINATION_MINION,
                    execution,
                    depends_on=[
                        attach_destination_minion_disks_task.id,
                        replicate_disks_task.id,
                    ],
                    on_error=True,
                )

                assert validate_destination_minion_task is not None
                self._create_task(
                    instance,
                    constants.TASK_TYPE_RELEASE_DESTINATION_MINION,
                    execution,
                    depends_on=[
                        validate_destination_minion_task.id,
                        detach_volumes_from_minion_task.id,
                    ],
                    on_error=True,
                )
            else:
                assert deploy_transfer_target_resources_task is not None
                self._create_task(
                    instance,
                    constants.TASK_TYPE_DELETE_TRANSFER_TARGET_RESOURCES,
                    execution,
                    depends_on=[
                        deploy_transfer_target_resources_task.id,
                        replicate_disks_task.id,
                    ],
                    on_error=True,
                )

        self._check_execution_tasks_sanity(execution, transfer.info)

        # update the action info for all of the Transfers:
        for instance in execution.action.instances:
            db_api.update_transfer_action_info_for_instance(
                ctxt, transfer.id, instance, transfer.info[instance]
            )

        # add new execution to DB:
        db_api.add_transfer_tasks_execution(ctxt, execution)
        LOG.info("Transfer tasks execution added to DB: %s", execution.id)

        uses_minion_pools = any(
            [transfer.origin_minion_pool_id, transfer.destination_minion_pool_id]
        )
        if uses_minion_pools:
            self._minion_manager_client.allocate_minion_machines_for_transfer(
                ctxt, transfer
            )
            self._set_tasks_execution_status(
                ctxt, execution, constants.EXECUTION_STATUS_AWAITING_MINION_ALLOCATIONS
            )
        else:
            self._begin_tasks(
                ctxt, transfer, execution, delete_trust_id=not auto_deploy
            )

        if auto_deploy:
            deployment_options = {
                "clone_disks": transfer.clone_disks,
                "skip_os_morphing": transfer.skip_os_morphing,
                "user_scripts": transfer.user_scripts,
                "force": False,
            }
            self._deployer_manager_client.execute_auto_deployment(
                ctxt, transfer.id, execution.id, **deployment_options
            )

        return self._get_transfer_tasks_execution(
            ctxt, transfer_id, execution.id, to_dict=True
        )

    @transfer_synchronized
    def get_transfer_tasks_executions(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        include_tasks: bool = False,
        include_task_info: bool = False,
        marker: str | None = None,
        limit: int | None = None,
        sort_keys: list[str] | None = None,
        sort_dirs: list[str] | None = None,
        filters: dict[str, str] | None = None,
    ) -> list:
        return db_api.get_transfer_tasks_executions(
            ctxt,
            transfer_id,
            include_tasks,
            include_task_info=include_task_info,
            marker=marker,
            limit=limit,
            sort_keys=sort_keys,
            sort_dirs=sort_dirs,
            filters=filters,
            to_dict=True,
        )

    @tasks_execution_synchronized
    def get_transfer_tasks_execution(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        execution_id: str,
        include_task_info: bool = False,
    ) -> dict | None:
        return self._get_transfer_tasks_execution(
            ctxt,
            transfer_id,
            execution_id,
            include_task_info=include_task_info,
            to_dict=True,
        )

    @tasks_execution_synchronized
    def delete_transfer_tasks_execution(
        self, ctxt: context.RequestContext, transfer_id: str, execution_id: str
    ) -> None:
        execution = self._get_transfer_tasks_execution(ctxt, transfer_id, execution_id)
        if execution.status in constants.ACTIVE_EXECUTION_STATUSES:
            raise exception.InvalidActionTasksExecutionState(
                "Cannot delete execution '%s' for Transfer '%s' as it is "
                "currently in '%s' state."
                % (execution_id, transfer_id, execution.status)
            )
        db_api.delete_transfer_tasks_execution(ctxt, execution_id)

    @tasks_execution_synchronized
    def cancel_transfer_tasks_execution(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        execution_id: str,
        force: bool,
    ) -> None:
        execution = self._get_transfer_tasks_execution(ctxt, transfer_id, execution_id)
        if execution.status not in constants.ACTIVE_EXECUTION_STATUSES:
            raise exception.InvalidTransferState(
                "Transfer '%s' has no running execution to cancel." % (transfer_id)
            )
        if execution.status == constants.EXECUTION_STATUS_CANCELLING and (not force):
            raise exception.InvalidTransferState(
                "Transfer '%s' is already being cancelled. Please use the "
                "force option if you'd like to force-cancel it." % (transfer_id)
            )
        self._cancel_tasks_execution(ctxt, execution, force=force)

    @overload
    @staticmethod
    def _get_transfer_tasks_execution(
        ctxt: context.RequestContext,
        transfer_id: str,
        execution_id: str,
        include_task_info: bool = False,
        to_dict: Literal[False] = False,
    ) -> models.TasksExecution:
        pass

    @overload
    @staticmethod
    def _get_transfer_tasks_execution(
        ctxt: context.RequestContext,
        transfer_id: str,
        execution_id: str,
        include_task_info: bool = False,
        to_dict: Literal[True] = True,
    ) -> dict:
        pass

    @staticmethod
    def _get_transfer_tasks_execution(
        ctxt: context.RequestContext,
        transfer_id: str,
        execution_id: str,
        include_task_info: bool = False,
        to_dict: bool = False,
    ) -> models.TasksExecution | dict:
        execution = db_api.get_transfer_tasks_execution(
            ctxt,
            transfer_id,
            execution_id,
            include_task_info=include_task_info,
            to_dict=to_dict,
        )
        if not execution:
            raise exception.NotFound(
                "Execution with ID '%s' for Transfer '%s' not found."
                % (execution_id, transfer_id)
            )
        return execution

    @staticmethod
    def get_transfers(
        ctxt: context.RequestContext,
        include_tasks_executions: bool = False,
        include_task_info: bool = False,
        marker: str | None = None,
        limit: int | None = None,
        sort_keys: list[str] | None = None,
        sort_dirs: list[str] | None = None,
        filters: dict[str, str] | None = None,
    ) -> list[dict]:
        return db_api.get_transfers(
            ctxt,
            include_tasks_executions=include_tasks_executions,
            include_task_info=include_task_info,
            marker=marker,
            limit=limit,
            sort_keys=sort_keys,
            sort_dirs=sort_dirs,
            filters=filters,
            to_dict=True,
        )

    @transfer_synchronized
    def get_transfer(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        include_task_info: bool = False,
    ) -> dict | None:
        transfer = self._get_transfer(
            ctxt, transfer_id, include_task_info=include_task_info, to_dict=True
        )

        if include_task_info and transfer.get('info'):
            for instance in transfer['instances']:
                if instance in transfer['info']:
                    transfer['info'][instance] = utils.sanitize_task_info(
                        transfer['info'][instance]
                    )

        return transfer

    @transfer_synchronized
    def delete_transfer(self, ctxt: context.RequestContext, transfer_id: str) -> None:
        transfer = self._get_transfer(ctxt, transfer_id)
        self._check_transfer_running_executions(ctxt, transfer)
        self._check_delete_reservation_for_transfer(transfer)
        self._delete_transfer_schedules(ctxt, transfer_id)
        db_api.delete_transfer(ctxt, transfer_id)

    def _delete_transfer_schedules(
        self, ctxt: context.RequestContext, transfer_id: str
    ) -> None:
        for schedule in db_api.get_transfer_schedules(ctxt, transfer_id=transfer_id):
            try:
                db_api.delete_transfer_schedule(
                    ctxt,
                    transfer_id,
                    schedule.id,
                    None,
                    lambda ctxt, sched: self._cleanup_schedule_resources(ctxt, sched),
                )
            except exception.NotFound:
                LOG.debug(
                    "Schedule '%s' for Transfer '%s' was already deleted.",
                    schedule.id,
                    transfer_id,
                )

    @transfer_synchronized
    def delete_transfer_disks(
        self, ctxt: context.RequestContext, transfer_id: str
    ) -> dict:
        transfer = self._get_transfer(ctxt, transfer_id, include_task_info=True)
        self._check_transfer_running_executions(ctxt, transfer)

        execution = models.TasksExecution()
        execution.id = str(uuid.uuid4())
        execution.status = constants.EXECUTION_STATUS_UNEXECUTED
        execution.action = transfer
        execution.type = constants.EXECUTION_TYPE_TRANSFER_DISKS_DELETE

        has_tasks = False
        for instance in transfer.instances:
            if instance in transfer.info and (
                transfer.info[instance].get('volumes_info')
            ):
                source_del_task = self._create_task(
                    instance,
                    constants.TASK_TYPE_DELETE_TRANSFER_SOURCE_DISK_SNAPSHOTS,
                    execution,
                )
                self._create_task(
                    instance,
                    constants.TASK_TYPE_DELETE_TRANSFER_DISKS,
                    execution,
                    depends_on=[source_del_task.id],
                )
                has_tasks = True

        if not has_tasks:
            raise exception.InvalidTransferState(
                "Transfer '%s' does not have volumes information for any "
                "instances. Ensure that the transfer has been executed "
                "successfully priorly" % transfer_id
            )

        # ensure we're passing the updated target-env options on the
        # parent Transfer itself in case of a Transfer update:
        dest_env = copy.deepcopy(transfer.destination_environment)
        dest_env['network_map'] = transfer.network_map
        dest_env['storage_mappings'] = transfer.storage_mappings
        for instance in transfer.instances:
            transfer.info[instance].update({"target_environment": dest_env})

        self._check_execution_tasks_sanity(execution, transfer.info)

        # update the action info for all of the Transfers' instances:
        for instance in transfer.instances:
            db_api.update_transfer_action_info_for_instance(
                ctxt, transfer.id, instance, transfer.info[instance]
            )
        db_api.add_transfer_tasks_execution(ctxt, execution)
        LOG.info("Transfer tasks execution created: %s", execution.id)

        self._begin_tasks(ctxt, transfer, execution)
        return self.get_transfer_tasks_execution(ctxt, transfer_id, execution.id)

    @staticmethod
    def _check_endpoints(
        ctxt: context.RequestContext,
        origin_endpoint: models.Endpoint,
        destination_endpoint: models.Endpoint,
    ) -> None:
        if origin_endpoint.id == destination_endpoint.id:
            raise exception.SameDestination(
                "The origin and destination endpoints cannot be the same. "
                "If you need to perform operations across two areas of "
                "the same platform (ex: migrating across public cloud regions)"
                ", please create two separate endpoints."
            )
        # TODO(alexpilotti): check Barbican secrets content as well
        if origin_endpoint.connection_info == (destination_endpoint.connection_info):
            raise exception.SameDestination()

    def create_instances_transfer(
        self,
        ctxt: context.RequestContext,
        transfer_scenario: str,
        origin_endpoint_id: str,
        destination_endpoint_id: str,
        origin_minion_pool_id: str | None,
        destination_minion_pool_id: str | None,
        instance_osmorphing_minion_pool_mappings: dict[Any, Any],
        source_environment: dict,
        destination_environment: dict[str, dict],
        instances: list[str],
        network_map: dict[Any, Any],
        storage_mappings: dict[Any, Any],
        notes: str | None = None,
        user_scripts=None,
        clone_disks: bool = True,
        skip_os_morphing: bool = False,
    ) -> dict:
        clustered = len(instances) > 1
        supported_scenarios = [
            constants.TRANSFER_SCENARIO_REPLICA,
            constants.TRANSFER_SCENARIO_LIVE_MIGRATION,
        ]
        if transfer_scenario not in supported_scenarios:
            raise exception.InvalidInput(
                message=f"Unsupported Transfer scenario '{transfer_scenario}'."
                f" Must be one of: {supported_scenarios}"
            )  # noqa

        origin_endpoint = self.get_endpoint(ctxt, origin_endpoint_id)
        destination_endpoint = self.get_endpoint(ctxt, destination_endpoint_id)
        self._check_endpoints(ctxt, origin_endpoint, destination_endpoint)

        transfer = models.Transfer()
        transfer.id = str(uuid.uuid4())
        transfer.base_id = transfer.id
        transfer.scenario = transfer_scenario
        transfer.origin_endpoint_id = origin_endpoint_id
        transfer.origin_minion_pool_id = origin_minion_pool_id
        transfer.destination_endpoint_id = destination_endpoint_id
        transfer.destination_minion_pool_id = destination_minion_pool_id
        transfer.destination_environment = destination_environment
        transfer.source_environment = source_environment
        transfer.last_execution_status = constants.EXECUTION_STATUS_UNEXECUTED
        transfer.instances = instances
        transfer.executions = []
        transfer.info = {instance: {'volumes_info': []} for instance in instances}
        transfer.notes = notes
        transfer.network_map = network_map
        transfer.storage_mappings = storage_mappings
        transfer.instance_osmorphing_minion_pool_mappings = (
            instance_osmorphing_minion_pool_mappings
        )
        transfer.user_scripts = user_scripts or {}
        transfer.clone_disks = clone_disks
        transfer.skip_os_morphing = skip_os_morphing
        transfer.clustered = clustered

        self._check_minion_pools_for_action(ctxt, transfer)

        self._create_reservation_for_transfer(transfer, destination_endpoint)

        db_api.add_transfer(ctxt, transfer)
        LOG.info("Transfer created: %s", transfer.id)
        return self.get_transfer(ctxt, transfer.id)

    @overload
    def _get_transfer(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        include_task_info: bool = False,
        to_dict: Literal[False] = False,
    ) -> models.Transfer:
        pass

    @overload
    def _get_transfer(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        include_task_info: bool = False,
        to_dict: Literal[True] = True,
    ) -> dict:
        pass

    def _get_transfer(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        include_task_info: bool = False,
        to_dict: bool = False,
    ) -> models.Transfer | dict:
        transfer = db_api.get_transfer(
            ctxt, transfer_id, include_task_info=include_task_info, to_dict=to_dict
        )
        if not transfer:
            raise exception.NotFound("Transfer with ID '%s' not found." % transfer_id)
        return transfer

    @staticmethod
    def get_deployments(
        ctxt: context.RequestContext,
        include_tasks: bool,
        include_task_info: bool = False,
        marker=None,
        limit=None,
        sort_keys: list | None = None,
        sort_dirs: list | None = None,
        filters: dict | None = None,
    ) -> list:
        return db_api.get_deployments(
            ctxt,
            include_tasks,
            include_task_info=include_task_info,
            marker=marker,
            limit=limit,
            sort_keys=sort_keys,
            sort_dirs=sort_dirs,
            filters=filters,
            to_dict=True,
        )

    @deployment_synchronized
    def get_deployment(
        self,
        ctxt: context.RequestContext,
        deployment_id: str,
        include_task_info: bool = False,
    ) -> dict | None:
        return self._get_deployment(
            ctxt, deployment_id, include_task_info=include_task_info, to_dict=True
        )

    def _check_running_transfer_deployments(
        self, ctxt: context.RequestContext, transfer_id: str
    ) -> None:
        deployments = db_api.get_transfer_deployments(ctxt, transfer_id)
        for d in deployments:
            execution = self._get_execution_for_deployment(
                ctxt, d, raise_on_executions_empty=False
            )
            if execution and execution.status in (constants.ACTIVE_EXECUTION_STATUSES):
                raise exception.InvalidTransferState(
                    "Transfer '%s' is currently being deployed" % transfer_id
                )

    @staticmethod
    def _check_running_executions(
        ctxt: context.RequestContext, transfer: models.Transfer
    ) -> None:
        running_executions = db_api.get_transfer_tasks_executions(
            ctxt, transfer.id, filters={"status": constants.ACTIVE_EXECUTION_STATUSES}
        )
        if running_executions:
            raise exception.InvalidActionTasksExecutionState(
                "Another tasks execution is in progress: %s"
                % ([e.id for e in running_executions])
            )

    def _check_transfer_running_executions(
        self, ctxt: context.RequestContext, transfer: models.Transfer
    ) -> None:
        self._check_running_executions(ctxt, transfer)
        self._check_running_transfer_deployments(ctxt, transfer.id)

    @staticmethod
    def _get_last_transfer_execution(
        ctxt: context.RequestContext,
        transfer_id: str,
        status: str | None = None,
        execution_type: str | None = None,
    ) -> models.TasksExecution | None:
        filters = {}
        if status is not None:
            filters["status"] = status
        if execution_type is not None:
            filters["type"] = execution_type
        executions = db_api.get_transfer_tasks_executions(
            ctxt,
            transfer_id,
            filters=filters,
            sort_keys=["number"],
            sort_dirs=["desc"],
            limit=1,
        )
        return executions[0] if executions else None

    def _check_transfer_deploy_ability(
        self,
        ctxt: context.RequestContext,
        transfer: models.Transfer,
        force: bool = False,
    ) -> None:
        if force:
            return

        completed_execution = self._get_last_transfer_execution(
            ctxt,
            transfer.id,
            status=constants.EXECUTION_STATUS_COMPLETED,
            execution_type=constants.EXECUTION_TYPE_TRANSFER_EXECUTION,
        )
        if completed_execution is None:
            raise exception.InvalidTransferState(
                "A transfer must have been executed successfully at least "
                "once in order to be deployed"
            )

    def _get_provider_types(
        self, ctxt: context.RequestContext, endpoint: models.Endpoint
    ) -> list[int]:
        provider_types = self.get_available_providers(ctxt).get(endpoint.type)
        if provider_types is None:
            raise exception.NotFound("No provider found for: %s" % endpoint.type)
        return provider_types["types"]

    def _validate_deployment_inputs(
        self,
        ctxt: context.RequestContext,
        deployment: models.Deployment,
        transfer: models.Transfer,
        force: bool,
    ) -> None:
        self._check_transfer_running_executions(ctxt, transfer)
        self._check_transfer_deploy_ability(ctxt, transfer, force)
        for instance, info in transfer.info.items():
            if not info.get("volumes_info"):
                raise exception.InvalidTransferState(
                    "The transfer doesn't contain volumes information "
                    f"for instance: {instance}. If transferred disks are "
                    "deleted, the transfer needs to be executed anew "
                    "before a deployment can occur"
                )
        self._check_minion_pools_for_action(ctxt, deployment)
        self._check_reservation_for_transfer(ctxt, transfer)

    def _execute_deployment(
        self, ctxt: context.RequestContext, deployment: models.Deployment, force: bool
    ) -> None:
        transfer = self._get_transfer(
            ctxt, deployment.transfer_id, include_task_info=True
        )
        skip_os_morphing = deployment.skip_os_morphing
        clone_disks = deployment.clone_disks
        user_scripts = deployment.user_scripts

        if deployment.deployer_id:
            self._validate_deployment_inputs(ctxt, deployment, transfer, force)
        deployment.info = transfer.info
        destination_endpoint = self.get_endpoint(ctxt, transfer.destination_endpoint_id)
        destination_provider_types = self._get_provider_types(
            ctxt, destination_endpoint
        )

        execution = models.TasksExecution()
        execution.action = deployment
        execution.status = constants.EXECUTION_STATUS_UNEXECUTED
        execution.number = 1
        execution.type = constants.EXECUTION_TYPE_DEPLOYMENT

        for instance in deployment.instances:
            deployment.info[instance]["clone_disks"] = clone_disks
            scripts = self._get_instance_scripts(user_scripts, instance)
            deployment.info[instance]["user_scripts"] = scripts

            # NOTE: we default/convert the volumes info to an empty list
            # to preserve backwards-compatibility with older versions
            # of Coriolis dating before the scheduling overhaul (PR##114)
            if instance not in deployment.info:
                deployment.info[instance] = {'volumes_info': []}
            # NOTE: we update all of the param values before triggering an
            # execution to ensure that the params on the Transfer are used
            # in case there was a failed Transfer update (where the new values
            # could be in the `.info` field instead of the old ones)
            deployment.info[instance].update(
                {
                    "source_environment": deployment.source_environment,
                    "target_environment": deployment.destination_environment,
                }
            )
            # TODO(aznashwan): have these passed separately to the relevant
            # provider methods (they're currently passed directly inside
            # dest-env by the API service when accepting the call)
            # "network_map": network_map,
            # "storage_mappings": storage_mappings,

            validate_transfer_deployment_inputs_task = self._create_task(
                instance, constants.TASK_TYPE_VALIDATE_DEPLOYMENT_INPUTS, execution
            )

            validate_osmorphing_minion_task = None
            last_validation_task = validate_transfer_deployment_inputs_task
            if not skip_os_morphing and instance in (
                deployment.instance_osmorphing_minion_pool_mappings
            ):
                # NOTE: these values are required for the
                # _check_execution_tasks_sanity call but
                # will be populated later when the pool
                # allocations actually happen:
                deployment.info[instance].update(
                    {
                        "osmorphing_minion_machine_id": None,
                        "osmorphing_minion_provider_properties": None,
                        "osmorphing_minion_connection_info": None,
                    }
                )
                validate_osmorphing_minion_task = self._create_task(
                    instance,
                    constants.TASK_TYPE_VALIDATE_OSMORPHING_MINION_POOL_COMPATIBILITY,  # noqa: E501
                    execution,
                    depends_on=[validate_transfer_deployment_inputs_task.id],
                )
                last_validation_task = validate_osmorphing_minion_task

            create_snapshot_task = self._create_task(
                instance,
                constants.TASK_TYPE_CREATE_TRANSFER_DISK_SNAPSHOTS,
                execution,
                depends_on=[last_validation_task.id],
            )

            deploy_transfer_task = self._create_task(
                instance,
                constants.TASK_TYPE_DEPLOY_INSTANCE_RESOURCES,
                execution,
                depends_on=[create_snapshot_task.id],
            )

            depends_on = [deploy_transfer_task.id]
            if not skip_os_morphing:
                task_deploy_os_morphing_resources = None
                attach_osmorphing_minion_volumes_task = None
                last_osmorphing_resources_deployment_task = None
                if instance in (deployment.instance_osmorphing_minion_pool_mappings):
                    assert validate_osmorphing_minion_task is not None
                    osmorphing_vol_attachment_deps = [
                        validate_osmorphing_minion_task.id
                    ]
                    osmorphing_vol_attachment_deps.extend(depends_on)
                    attach_osmorphing_minion_volumes_task = self._create_task(
                        instance,
                        constants.TASK_TYPE_ATTACH_VOLUMES_TO_OSMORPHING_MINION,  # noqa: E501
                        execution,
                        depends_on=osmorphing_vol_attachment_deps,
                    )
                    last_osmorphing_resources_deployment_task = (
                        attach_osmorphing_minion_volumes_task
                    )

                    collect_osmorphing_info_task = self._create_task(
                        instance,
                        constants.TASK_TYPE_COLLECT_OSMORPHING_INFO,
                        execution,
                        depends_on=[attach_osmorphing_minion_volumes_task.id],
                    )
                    last_osmorphing_resources_deployment_task = (
                        collect_osmorphing_info_task
                    )
                else:
                    task_deploy_os_morphing_resources = self._create_task(
                        instance,
                        constants.TASK_TYPE_DEPLOY_OS_MORPHING_RESOURCES,
                        execution,
                        depends_on=depends_on,
                    )
                    last_osmorphing_resources_deployment_task = (
                        task_deploy_os_morphing_resources
                    )

                task_osmorphing = self._create_task(
                    instance,
                    constants.TASK_TYPE_OS_MORPHING,
                    execution,
                    depends_on=[last_osmorphing_resources_deployment_task.id],
                )

                depends_on = [task_osmorphing.id]

                if instance in (deployment.instance_osmorphing_minion_pool_mappings):
                    assert attach_osmorphing_minion_volumes_task is not None
                    detach_osmorphing_minion_volumes_task = self._create_task(
                        instance,
                        constants.TASK_TYPE_DETACH_VOLUMES_FROM_OSMORPHING_MINION,  # noqa: E501
                        execution,
                        depends_on=[
                            attach_osmorphing_minion_volumes_task.id,
                            task_osmorphing.id,
                        ],
                        on_error=True,
                    )

                    assert validate_osmorphing_minion_task is not None
                    release_osmorphing_minion_task = self._create_task(
                        instance,
                        constants.TASK_TYPE_RELEASE_OSMORPHING_MINION,
                        execution,
                        depends_on=[
                            validate_osmorphing_minion_task.id,
                            detach_osmorphing_minion_volumes_task.id,
                        ],
                        on_error=True,
                    )
                    depends_on.append(release_osmorphing_minion_task.id)
                else:
                    assert task_deploy_os_morphing_resources is not None
                    task_delete_os_morphing_resources = self._create_task(
                        instance,
                        constants.TASK_TYPE_DELETE_OS_MORPHING_RESOURCES,
                        execution,
                        depends_on=[
                            task_deploy_os_morphing_resources.id,
                            task_osmorphing.id,
                        ],
                        on_error=True,
                    )
                    depends_on.append(task_delete_os_morphing_resources.id)

            if constants.PROVIDER_TYPE_INSTANCE_FLAVOR in destination_provider_types:
                get_optimal_flavor_task = self._create_task(
                    instance,
                    constants.TASK_TYPE_GET_OPTIMAL_FLAVOR,
                    execution,
                    depends_on=depends_on,
                )
                depends_on = [get_optimal_flavor_task.id]

            finalize_deployment_task = self._create_task(
                instance,
                constants.TASK_TYPE_FINALIZE_INSTANCE_DEPLOYMENT,
                execution,
                depends_on=depends_on,
            )

            self._create_task(
                instance,
                constants.TASK_TYPE_DELETE_TRANSFER_TARGET_DISK_SNAPSHOTS,
                execution,
                depends_on=[create_snapshot_task.id, finalize_deployment_task.id],
                on_error=clone_disks,
            )

            cleanup_deployment_task = self._create_task(
                instance,
                constants.TASK_TYPE_CLEANUP_FAILED_INSTANCE_DEPLOYMENT,
                execution,
                depends_on=[deploy_transfer_task.id, finalize_deployment_task.id],
                on_error_only=True,
            )

            if not clone_disks:
                self._create_task(
                    instance,
                    constants.TASK_TYPE_RESTORE_TRANSFER_DISK_SNAPSHOTS,
                    execution,
                    depends_on=[cleanup_deployment_task.id],
                    on_error=True,
                )

        self._check_execution_tasks_sanity(execution, deployment.info)
        db_api.add_transfer_tasks_execution(ctxt, execution)

        if not skip_os_morphing and (
            deployment.instance_osmorphing_minion_pool_mappings
        ):
            # NOTE: we lock on the deployment ID to ensure the minion
            # allocation confirmations don't come in too early:
            with lockutils.lock(
                constants.DEPLOYMENT_LOCK_NAME_FORMAT % deployment.id, external=True
            ):
                (
                    self._minion_manager_client.allocate_minion_machines_for_deployment(
                        ctxt,
                        deployment,
                        include_transfer_minions=False,
                        include_osmorphing_minions=True,
                    )
                )
                self._set_tasks_execution_status(
                    ctxt,
                    execution,
                    constants.EXECUTION_STATUS_AWAITING_MINION_ALLOCATIONS,
                )
        else:
            self._begin_tasks(ctxt, deployment, execution)

    def confirm_deployer_completed(
        self, ctxt: context.RequestContext, deployment_id: str, force: bool = False
    ) -> None:
        try:
            with lockutils.lock(
                constants.DEPLOYMENT_LOCK_NAME_FORMAT % deployment_id, external=True
            ):
                deployment = self._get_deployment(
                    ctxt, deployment_id, include_task_info=True
                )
            with lockutils.lock(
                constants.TRANSFER_LOCK_NAME_FORMAT % deployment.transfer_id,
                external=True,
            ):
                self._execute_deployment(ctxt, deployment, force)
        except BaseException:
            LOG.error(
                f"Something went wrong while attempting to launch pending "
                f"deployment '{deployment_id}. Error was: "
                f"{utils.get_exception_details()}"
            )
            db_api.set_action_last_execution_status(
                ctxt, deployment_id, constants.EXECUTION_STATUS_ERROR
            )
            raise

    @deployment_synchronized
    def report_deployer_failure(
        self,
        ctxt: context.RequestContext,
        deployment_id: str,
        deployer_error_details: str,
    ) -> None:
        error_status = constants.EXECUTION_STATUS_ERROR
        expected_status = constants.EXECUTION_STATUS_PENDING
        try:
            deployment = self._get_deployment(ctxt, deployment_id)

            if deployment.last_execution_status != expected_status:
                raise exception.InvalidDeploymentState(
                    f"Deployment is in '{deployment.last_execution_status}' "
                    f"status instead of the expected '{expected_status}' to "
                    "have deployers fail for it."
                )
            LOG.warn(
                "Error occurred while waiting for deployer to finish. Setting "
                f"'{error_status}' status to Deployment '{deployment_id}'. "
                f"Error was: {deployer_error_details}"
            )
        except BaseException:
            LOG.error(
                f"Something went wrong while attempting to report deployer "
                f"error for deployment {deployment_id}. Error was: "
                f"{utils.get_exception_details()}"
            )
            raise
        finally:
            db_api.set_action_last_execution_status(ctxt, deployment_id, error_status)

    def _normalize_user_scripts(self, user_scripts: dict, instances: list[str]) -> dict:
        """Removes instance user_scripts if said instance is not one of the
        selected instances for the replica/migration"""
        if user_scripts is None:
            user_scripts = {}
        for instance in list(user_scripts.get('instances', {}).keys()):
            if instance not in instances:
                LOG.warn(
                    "Removing provided instance '%s' from user_scripts "
                    "body because it's not included in one of the "
                    "selected instances for this replica/migration: %s",
                    instance,
                    instances,
                )
                user_scripts['instances'].pop(instance, None)
                continue
        return user_scripts

    @transfer_synchronized
    def deploy_transfer_instances(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        force: bool = False,
        wait_for_execution: str | None = None,
        clone_disks: bool | None = None,
        instance_osmorphing_minion_pool_mappings: dict | None = None,
        skip_os_morphing: bool | None = None,
        user_scripts: dict | None = None,
        trust_id: str | None = None,
    ) -> dict:
        transfer = self._get_transfer(ctxt, transfer_id, include_task_info=True)

        if user_scripts is None:
            user_scripts = transfer.user_scripts
        if clone_disks is None:
            clone_disks = transfer.clone_disks
        if skip_os_morphing is None:
            skip_os_morphing = transfer.skip_os_morphing
        init_status = constants.EXECUTION_STATUS_UNEXECUTED
        if wait_for_execution:
            init_status = constants.EXECUTION_STATUS_PENDING

        instances = transfer.instances
        user_scripts = self._normalize_user_scripts(user_scripts, instances)

        deployment = models.Deployment()
        deployment.id = str(uuid.uuid4())
        deployment.base_id = deployment.id
        deployment.origin_endpoint_id = transfer.origin_endpoint_id
        deployment.destination_endpoint_id = transfer.destination_endpoint_id
        # TODO(aznashwan): have these passed separately to the relevant
        # provider methods instead of through the dest-env:
        dest_env = copy.deepcopy(transfer.destination_environment)
        dest_env['network_map'] = transfer.network_map
        dest_env['storage_mappings'] = transfer.storage_mappings
        deployment.destination_environment = dest_env
        deployment.source_environment = transfer.source_environment
        deployment.network_map = transfer.network_map
        deployment.storage_mappings = transfer.storage_mappings
        deployment.instances = instances
        deployment.transfer = transfer
        deployment.info = {}
        deployment.notes = transfer.notes
        deployment.user_scripts = user_scripts
        deployment.clone_disks = clone_disks
        deployment.skip_os_morphing = skip_os_morphing
        deployment.clustered = bool(getattr(transfer, 'clustered', False))
        deployment.deployer_id = wait_for_execution
        deployment.trust_id = trust_id
        deployment.last_execution_status = init_status
        # NOTE: Deployments have no use for the source/target
        # pools of the parent Transfer so these can be omitted:
        deployment.origin_minion_pool_id = None
        deployment.destination_minion_pool_id = None
        deployment.instance_osmorphing_minion_pool_mappings = (
            transfer.instance_osmorphing_minion_pool_mappings
        )
        if instance_osmorphing_minion_pool_mappings:
            deployment.instance_osmorphing_minion_pool_mappings.update(
                instance_osmorphing_minion_pool_mappings
            )
        if not wait_for_execution:
            self._validate_deployment_inputs(ctxt, deployment, transfer, force)

        db_api.add_deployment(ctxt, deployment)
        LOG.info("Deployment created: %s", deployment.id)

        if not wait_for_execution:
            self._execute_deployment(ctxt, deployment, force)

        return self.get_deployment(ctxt, deployment.id)

    def _get_instance_scripts(
        self, user_scripts: dict, instance: str
    ) -> dict[str, dict]:
        user_scripts = user_scripts or {}
        ret = {
            "global": user_scripts.get("global", {}),
            "instances": {},
        }
        if user_scripts:
            instance_script = user_scripts.get("instances", {}).get(instance)
            if instance_script:
                ret["instances"][instance] = instance_script
        return ret

    def _deallocate_minion_machines_for_action(
        self, ctxt: context.RequestContext, action: models.Deployment | models.Transfer
    ) -> None:
        return self._minion_manager_client.deallocate_minion_machines_for_action(
            ctxt, action.base_id
        )

    def _check_minion_pools_for_action(
        self, ctxt: context.RequestContext, action: models.Deployment | models.Transfer
    ) -> None:
        self._minion_manager_client.validate_minion_pool_selections_for_action(
            ctxt, action
        )
        LOG.debug(
            "Successfully checked minion pool selection for action '%s'", action.base_id
        )

    def _update_task_info_for_minion_allocations(
        self,
        ctxt: context.RequestContext,
        action: models.Deployment | models.Transfer,
        minion_machine_allocations: dict[str, dict],
    ) -> None:

        for instance in action.instances:
            instance_minion_machines = minion_machine_allocations.get(instance, {})
            instance_origin_minion = instance_minion_machines.get('origin_minion')
            if instance_origin_minion:
                action.info[instance].update(
                    {
                        "origin_minion_machine_id": instance_origin_minion['id'],
                        "origin_minion_provider_properties": (
                            instance_origin_minion['provider_properties']
                        ),
                        "origin_minion_connection_info": (
                            instance_origin_minion['connection_info']
                        ),
                    }
                )

            instance_dst_minion = instance_minion_machines.get('destination_minion')
            if instance_dst_minion:
                instance_dst_minion_dict = {
                    "destination_minion_machine_id": instance_dst_minion['id'],
                    "destination_minion_provider_properties": (
                        instance_dst_minion['provider_properties']
                    ),
                    "destination_minion_connection_info": (
                        instance_dst_minion['connection_info']
                    ),
                    "destination_minion_backup_writer_connection_info": (
                        instance_dst_minion['backup_writer_connection_info']
                    ),
                }
                action.info[instance].update(instance_dst_minion_dict)

            osmorph_min = instance_minion_machines.get('osmorphing_minion')
            if osmorph_min:
                action.info[instance].update(
                    {
                        "osmorphing_minion_machine_id": osmorph_min['id'],
                        "osmorphing_minion_provider_properties": (
                            osmorph_min['provider_properties']
                        ),
                        "osmorphing_minion_connection_info": (
                            osmorph_min['connection_info']
                        ),
                    }
                )

        # update the action info for all of the instances:
        for instance in minion_machine_allocations:
            if instance not in action.instances:
                LOG.warn(
                    "Got minion pool allocations for machine(s) which are not "
                    "part of action '%s'. Ignoring: %s",
                    action.id,
                    minion_machine_allocations[instance],
                )
                continue

            db_api.update_transfer_action_info_for_instance(
                ctxt, action.id, instance, action.info[instance]
            )

    def _get_execution_for_deployment(
        self,
        ctxt: context.RequestContext,
        deployment: models.Deployment,
        requery: bool = False,
        raise_on_executions_empty: bool = True,
    ) -> models.TasksExecution | None:
        if requery:
            deployment = self._get_deployment(ctxt, deployment.id)

        if not deployment.executions:
            if raise_on_executions_empty:
                raise exception.InvalidDeploymentState(
                    "Deployment with ID '%s' has no existing executions."
                    % (deployment.id)
                )
            return None
        if len(deployment.executions) > 1:
            raise exception.InvalidDeploymentState(
                "Deployment with ID '%s' has more than one execution:"
                " %s" % (deployment.id, [e.id for e in deployment.executions])
            )
        return deployment.executions[0]

    @transfer_synchronized
    def confirm_transfer_minions_allocation(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        minion_machine_allocations: dict[str, dict],
    ) -> None:
        transfer = self._get_transfer(ctxt, transfer_id, include_task_info=True)

        awaiting_minions_status = constants.EXECUTION_STATUS_AWAITING_MINION_ALLOCATIONS
        if transfer.last_execution_status != awaiting_minions_status:
            raise exception.InvalidTransferState(
                "Transfer is in '%s' status instead of the expected '%s' to "
                "have minion machines allocated for it."
                % (transfer.last_execution_status, awaiting_minions_status)
            )

        last_transfer_execution = self._get_last_transfer_execution(ctxt, transfer.id)
        if last_transfer_execution is None:
            raise exception.InvalidTransferState(
                "Transfer with ID '%s' has no existing Transfer "
                "executions." % transfer.id
            )
        self._update_task_info_for_minion_allocations(
            ctxt, transfer, minion_machine_allocations
        )

        last_transfer_execution = db_api.get_transfer_tasks_execution(
            ctxt, transfer.id, last_transfer_execution.id
        )
        self._begin_tasks(ctxt, transfer, last_transfer_execution)

    @transfer_synchronized
    def report_transfer_minions_allocation_error(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        minion_allocation_error_details: str,
    ) -> None:
        transfer = self._get_transfer(ctxt, transfer_id)
        awaiting_minions_status = constants.EXECUTION_STATUS_AWAITING_MINION_ALLOCATIONS
        if transfer.last_execution_status != awaiting_minions_status:
            raise exception.InvalidTransferState(
                "Transfer is in '%s' status instead of the expected '%s' to "
                "have minion machines allocations fail for it."
                % (transfer.last_execution_status, awaiting_minions_status)
            )

        last_transfer_execution = self._get_last_transfer_execution(ctxt, transfer.id)
        if last_transfer_execution is None:
            raise exception.InvalidTransferState(
                "Transfer with ID '%s' has no existing Transfer "
                "executions." % transfer.id
            )
        LOG.warn(
            "Error occurred while allocating minion machines for Transfer "
            "'%s'. Cancelling the current Transfer Execution ('%s'). "
            "Error was: %s",
            transfer_id,
            last_transfer_execution.id,
            minion_allocation_error_details,
        )
        self._cancel_tasks_execution(ctxt, last_transfer_execution, requery=True)
        self._set_tasks_execution_status(
            ctxt,
            last_transfer_execution,
            constants.EXECUTION_STATUS_ERROR_ALLOCATING_MINIONS,
        )

    @deployment_synchronized
    def confirm_deployment_minions_allocation(
        self,
        ctxt: context.RequestContext,
        deployment_id: str,
        minion_machine_allocations: dict[str, dict],
    ) -> None:
        deployment = self._get_deployment(ctxt, deployment_id, include_task_info=True)

        awaiting_minions_status = constants.EXECUTION_STATUS_AWAITING_MINION_ALLOCATIONS
        if deployment.last_execution_status != awaiting_minions_status:
            raise exception.InvalidDeploymentState(
                "Deployment is in '%s' status instead of the expected '%s' to "
                "have minion machines allocated for it."
                % (deployment.last_execution_status, awaiting_minions_status)
            )

        execution = self._get_execution_for_deployment(ctxt, deployment, requery=False)
        assert execution is not None
        self._update_task_info_for_minion_allocations(
            ctxt, deployment, minion_machine_allocations
        )
        self._begin_tasks(ctxt, deployment, execution)

    @deployment_synchronized
    def report_deployment_minions_allocation_error(
        self,
        ctxt: context.RequestContext,
        deployment_id: str,
        minion_allocation_error_details: str,
    ) -> None:
        deployment = self._get_deployment(ctxt, deployment_id)
        awaiting_minions_status = constants.EXECUTION_STATUS_AWAITING_MINION_ALLOCATIONS
        if deployment.last_execution_status != awaiting_minions_status:
            raise exception.InvalidDeploymentState(
                "Deployment is in '%s' status instead of the expected '%s' to "
                "have minion machines allocations fail for it."
                % (deployment.last_execution_status, awaiting_minions_status)
            )

        execution = self._get_execution_for_deployment(ctxt, deployment, requery=False)
        assert execution is not None
        LOG.warn(
            "Error occured while allocating minion machines for "
            "Deployment '%s'. Cancelling the current Execution ('%s'). "
            "Error was: %s",
            deployment_id,
            execution.id,
            minion_allocation_error_details,
        )
        self._cancel_tasks_execution(ctxt, execution, requery=True)
        self._set_tasks_execution_status(
            ctxt, execution, constants.EXECUTION_STATUS_ERROR_ALLOCATING_MINIONS
        )

    @overload
    def _get_deployment(
        self,
        ctxt: context.RequestContext,
        deployment_id: str,
        include_task_info: bool = False,
        to_dict: Literal[False] = False,
    ) -> models.Deployment:
        pass

    @overload
    def _get_deployment(
        self,
        ctxt: context.RequestContext,
        deployment_id: str,
        include_task_info: bool = False,
        to_dict: Literal[True] = True,
    ) -> dict:
        pass

    def _get_deployment(
        self,
        ctxt: context.RequestContext,
        deployment_id: str,
        include_task_info: bool = False,
        to_dict: bool = False,
    ) -> models.Deployment | dict:
        deployment = db_api.get_deployment(
            ctxt, deployment_id, include_task_info=include_task_info, to_dict=to_dict
        )
        if not deployment:
            raise exception.NotFound(
                "Deployment with ID '%s' not found." % deployment_id
            )
        return deployment

    def _delete_deployment(
        self, ctxt: context.RequestContext, deployment_id: str
    ) -> None:
        deployment = self._get_deployment(ctxt, deployment_id)
        execution = self._get_execution_for_deployment(
            ctxt, deployment, raise_on_executions_empty=False
        )
        if execution:
            if execution.status in constants.ACTIVE_EXECUTION_STATUSES:
                raise exception.InvalidDeploymentState(
                    "Cannot delete Deployment '%s' as it is currently in "
                    "'%s' state." % (deployment_id, execution.status)
                )
        db_api.delete_deployment(ctxt, deployment_id)

    @deployment_synchronized
    def delete_deployment(
        self, ctxt: context.RequestContext, deployment_id: str
    ) -> None:
        self._delete_deployment(ctxt, deployment_id)

    def _cancel_deployment(
        self, ctxt: context.RequestContext, deployment_id: str, force: bool
    ) -> None:
        deployment = self._get_deployment(ctxt, deployment_id)
        if len(deployment.executions) != 1:
            raise exception.InvalidDeploymentState(
                "Deployment '%s' has in improper number of tasks "
                "executions: %d" % (deployment_id, len(deployment.executions))
            )
        execution = self._get_execution_for_deployment(
            ctxt, deployment, raise_on_executions_empty=False
        )
        assert execution is not None
        if execution:
            if execution.status not in constants.ACTIVE_EXECUTION_STATUSES:
                raise exception.InvalidDeploymentState(
                    "Deployment '%s' is not currently running" % deployment_id
                )
            if execution.status == constants.EXECUTION_STATUS_CANCELLING and (
                not force
            ):
                raise exception.InvalidDeploymentState(
                    "Deployment '%s' is already being cancelled. Please use "
                    "the force option if you'd like to force-cancel it."
                )

        with lockutils.lock(
            constants.EXECUTION_LOCK_NAME_FORMAT % execution.id, external=True
        ):
            self._cancel_tasks_execution(ctxt, execution, force=force)

    @deployment_synchronized
    def cancel_deployment(
        self, ctxt: context.RequestContext, deployment_id: str, force: bool
    ) -> None:
        self._cancel_deployment(ctxt, deployment_id, force)

    def _cancel_tasks_execution(
        self,
        ctxt: context.RequestContext,
        execution: models.TasksExecution,
        requery: bool = True,
        force: bool = False,
    ) -> None:
        """Cancels a running Execution by:
        - telling workers to kill any already running non-on-error tasks
        - cancelling any non-on-error tasks which are pending
        - making all on-error-only tasks as scheduled

        NOTE: affects whole execution, only call this
        with a lock on the Execution as a whole!
        """
        if requery:
            execution = db_api.get_tasks_execution(ctxt, execution.id)
        if execution.status == constants.EXECUTION_STATUS_RUNNING:
            LOG.info(
                "Cancelling tasks execution %s. Current status before "
                "cancellation is '%s'",
                execution.id,
                execution.status,
            )
            # mark execution as cancelling:
            self._set_tasks_execution_status(
                ctxt, execution, constants.EXECUTION_STATUS_CANCELLING
            )
        elif execution.status == constants.EXECUTION_STATUS_CANCELLING and (not force):
            LOG.info(
                "Execution '%s' is already in CANCELLING status and no "
                "force flag was provided, skipping re-cancellation.",
                execution.id,
            )
            self._advance_execution_state(ctxt, execution, requery=not requery)
            return
        elif execution.status in constants.FINALIZED_TASK_STATUSES:
            LOG.info(
                "Execution '%s' is in a finalized status '%s'. "
                "Skipping re-cancellation.",
                execution.id,
                execution.status,
            )
            return

        # iterate through and kill/cancel any non-error
        # tasks which are running/pending:
        for task in sorted(execution.tasks, key=lambda t: t.index):
            # if force is provided, force-cancel tasks directly:
            if force and task.status in itertools.chain(
                constants.ACTIVE_TASK_STATUSES, [constants.TASK_STATUS_FAILED_TO_CANCEL]
            ):
                LOG.warn(
                    "Task '%s' is in %s state, but forcibly setting to "
                    "'%s' as part of cancellation of execution '%s' "
                    "because the 'force' flag was provided.",
                    task.id,
                    task.status,
                    constants.TASK_STATUS_FORCE_CANCELED,
                    execution.id,
                )
                db_api.set_task_status(
                    ctxt,
                    task.id,
                    constants.TASK_STATUS_FORCE_CANCELED,
                    exception_details=(
                        "This task was force-canceled at user request. "
                        "Its state prior to its cancellation was '%s'. "
                        "Its error details prior to its cancellation "
                        "were: %s" % (task.status, task.exception_details)
                    ),
                )
                continue

            if task.status == constants.TASK_STATUS_SCHEDULED and (not task.depends_on):
                # any SCHEDULED tasks with no dependencies are automatically
                # unscheduled. The chain-reaction of unscheduling all
                # subsequent child tasks will be handled in
                # _advance_execution_state:
                LOG.debug(
                    "Setting currently '%s' task '%s' to '%s' as part of "
                    "cancellation of execution '%s'.",
                    task.status,
                    task.id,
                    constants.TASK_STATUS_UNSCHEDULED,
                    execution.id,
                )
                db_api.set_task_status(
                    ctxt,
                    task.id,
                    constants.TASK_STATUS_UNSCHEDULED,
                    exception_details=(
                        "This task was unscheduled during the cancellation "
                        "of the parent tasks execution."
                    ),
                )
            # NOTE: SYNCING covers tasks waiting on a clustered
            # barrier; there is no running worker to cancel, so we
            # unschedule like PENDING/STARTING. (Peers stuck in
            # SYNCING when another instance fails are handled in
            # _abort_peer_sync_barrier_tasks_on_error, not here.)
            elif task.status in (
                constants.TASK_STATUS_PENDING,
                constants.TASK_STATUS_STARTING,
                constants.TASK_STATUS_SYNCING,
            ):
                LOG.debug(
                    "Setting currently '%s' task '%s' to '%s' as part of the "
                    "cancellation of execution '%s'",
                    task.status,
                    task.id,
                    constants.TASK_STATUS_UNSCHEDULED,
                    execution.id,
                )
                db_api.set_task_status(
                    ctxt,
                    task.id,
                    constants.TASK_STATUS_UNSCHEDULED,
                    exception_details=(
                        "This task was already pending execution but was "
                        "unscheduled during the cancellation of the parent "
                        "tasks execution."
                    ),
                )
            elif task.status in (
                constants.TASK_STATUS_RUNNING,
                constants.TASK_STATUS_FAILED_TO_CANCEL,
            ):
                # cancel any currently running non-error tasks:
                if not task.on_error:
                    LOG.debug(
                        "Sending cancellation request for  %s non-error task  "
                        "'%s' as part of cancellation of execution '%s'",
                        task.status,
                        task.id,
                        execution.id,
                    )
                    db_api.set_task_status(
                        ctxt, task.id, constants.TASK_STATUS_CANCELLING
                    )
                    try:
                        worker_rpc = rpc_worker_client.WorkerClient(
                            # NOTE: we intetionally lowball the timeout for the
                            # cancellation call to prevent the conductor from
                            # hanging an excessive amount of time:
                            host=task.host,
                            timeout=10,
                        )
                        worker_rpc.cancel_task(ctxt, task.id, task.process_id, force)
                    except (Exception, KeyboardInterrupt):
                        msg = (
                            "Failed to send cancellation request for task '%s'"
                            "to worker host '%s' as part of cancellation of "
                            "execution '%s'. Marking task as '%s' for now and "
                            "awaiting any eventual worker replies later."
                            % (
                                task.id,
                                task.host,
                                execution.id,
                                constants.TASK_STATUS_FAILED_TO_CANCEL,
                            )
                        )
                        LOG.error(
                            "%s. Exception was: %s", msg, utils.get_exception_details()
                        )
                        db_api.set_task_status(
                            ctxt,
                            task.id,
                            constants.TASK_STATUS_FAILED_TO_CANCEL,
                            exception_details=msg,
                        )

                # let any on-error tasks run to completion but mark
                # them as CANCELLING_AFTER_COMPLETION so they will
                # be marked as cancelled once they are completed:
                else:
                    LOG.debug(
                        "Marking %s on-error task %s as %s as part of "
                        "cancellation of execution  %s",
                        task.status,
                        task.id,
                        constants.TASK_STATUS_CANCELLING_AFTER_COMPLETION,
                        execution.id,
                    )
                    db_api.set_task_status(
                        ctxt,
                        task.id,
                        constants.TASK_STATUS_CANCELLING_AFTER_COMPLETION,
                        exception_details=(
                            "Task will be marked as cancelled after completion"
                            " as it is a cleanup task."
                        ),
                    )
            elif task.status == constants.TASK_STATUS_ON_ERROR_ONLY:
                # mark all on-error-only tasks as scheduled:
                LOG.debug(
                    "Marking on-error-only task '%s' as scheduled following "
                    "cancellation of execution '%s'",
                    task.id,
                    execution.id,
                )
                db_api.set_task_status(ctxt, task.id, constants.TASK_STATUS_SCHEDULED)
            else:
                LOG.debug(
                    "No action currently taken with respect to task '%s' "
                    "(status '%s', on_error=%s) during cancellation of "
                    "execution '%s'",
                    task.id,
                    task.status,
                    task.on_error,
                    execution.id,
                )

        started_tasks = self._advance_execution_state(ctxt, execution, requery=True)
        if started_tasks:
            LOG.info(
                "The following tasks were started after state advancement "
                "of execution '%s' after cancellation request: %s",
                execution.id,
                started_tasks,
            )
        else:
            LOG.debug(
                "No new tasks were started for execution '%s' following "
                "state advancement after cancellation.",
                execution.id,
            )

    def _abort_peer_sync_barrier_tasks_on_error(
        self,
        ctxt: context.RequestContext,
        execution: models.TasksExecution,
        errored_task: models.Task,
        error_message: str,
    ) -> None:
        """Mark peer tasks stuck in SYNCING on the same barrier as failed."""
        if errored_task.task_type not in constants.TASK_TYPES_TO_SYNC:
            return
        action = db_api.get_action(ctxt, execution.action_id, include_task_info=True)
        if not bool(getattr(action, "clustered", False)):
            return
        execution = db_api.get_tasks_execution(ctxt, execution.id)
        for peer in execution.tasks:
            if peer.id == errored_task.id:
                continue
            if peer.status != constants.TASK_STATUS_SYNCING:
                continue
            if peer.task_type != errored_task.task_type:
                continue
            db_api.set_task_status(
                ctxt,
                peer.id,
                constants.TASK_STATUS_ERROR,
                exception_details=(
                    "Aborted: peer task '%s' failed during clustered "
                    "execution. Original error: %s" % (errored_task.id, error_message)
                ),
            )

    def _update_reservation_fulfillment_for_execution(
        self, ctxt: context.RequestContext, execution: models.TasksExecution
    ) -> None:
        """Updates the reservation fulfillment status for the parent
        transfer action of the given execution based on its type.

        Replica transfers are marked as fulfilled as soon as a Transfer
        Execution is successfully completed.
        Live migration transfers are marked as fulfilled as soon as they
        are deployed for the first (and only) time.
        """
        if execution.type not in (
            constants.EXECUTION_TYPE_TRANSFER_EXECUTION,
            constants.EXECUTION_TYPE_DEPLOYMENT,
        ):
            LOG.debug(
                f"Skipping setting reservation fulfillment for execution "
                f"'{execution.id}' of type '{execution.type}'."
            )
            return

        if execution.type not in (
            constants.EXECUTION_TYPE_TRANSFER_EXECUTION,
            constants.EXECUTION_TYPE_DEPLOYMENT,
        ):
            LOG.debug(
                f"Skipping setting transfer fulfillment for execution "
                f"'{execution.id}' of type '{execution.type}'."
            )
            return

        transfer_action = execution.action
        transfer_id = transfer_action.base_id
        if transfer_action.type == constants.TRANSFER_ACTION_TYPE_DEPLOYMENT:
            deployment = self._get_deployment(ctxt, transfer_id)
            transfer_id = deployment.transfer_id
            transfer_action = self._get_transfer(
                ctxt, transfer_id, include_task_info=False
            )
        else:
            transfer_action = self._get_transfer(
                ctxt, execution.action_id, include_task_info=False
            )

        scenario = transfer_action.scenario
        if scenario == constants.TRANSFER_SCENARIO_REPLICA and (
            execution.type == constants.EXECUTION_TYPE_TRANSFER_EXECUTION
        ):
            self._check_mark_reservation_fulfilled(
                transfer_action, must_unfulfilled=False
            )
        elif scenario == constants.TRANSFER_SCENARIO_LIVE_MIGRATION and (
            execution.type == constants.EXECUTION_TYPE_DEPLOYMENT
        ):
            self._check_mark_reservation_fulfilled(
                transfer_action, must_unfulfilled=False
            )
        else:
            LOG.debug(
                f"Skipping setting transfer fulfillment for execution "
                f"'{execution.id}' of type '{execution.type}' on parent"
                f"action {transfer_id} of scenario type "
                f"{transfer_action.scenario}."
            )

    def _set_tasks_execution_status(
        self,
        ctxt: context.RequestContext,
        execution: models.TasksExecution,
        new_execution_status: str,
    ) -> None:
        previous_execution_status = execution.status
        LOG.info(
            "Tasks execution %(id)s (action %(action)s) status updated "
            "from %(old_status)s to %(new_status)s",
            {
                "id": execution.id,
                "new_status": new_execution_status,
                "action": execution.action_id,
                "old_status": previous_execution_status,
            },
        )

        if new_execution_status == constants.EXECUTION_STATUS_COMPLETED:
            self._update_reservation_fulfillment_for_execution(ctxt, execution)

        if new_execution_status in constants.FINALIZED_EXECUTION_STATUSES:
            # NOTE(aznashwan): because the taskflow flows within the minion
            # manager cannot [currently] be cancelled and are destined to
            # run to completion, we prevent explicitly requesting their
            # deallocation. As a result, the machines will be freed once
            # the minion manager attempts to confirm their allocation
            # (which the conductor shall refuse)
            if previous_execution_status == (
                constants.EXECUTION_STATUS_AWAITING_MINION_ALLOCATIONS
            ):
                LOG.warn(
                    "Execution '%s' was in '%s' status at time of transition "
                    "to '%s' status. NOT requesting minion machine "
                    "deallocation from the minion manager."
                    % (execution.id, previous_execution_status, new_execution_status)
                )
            else:
                LOG.debug(
                    "Attempting to deallocate minion machines for finalized "
                    "Execution '%s' of type '%s' (action '%s') following "
                    "its transition into finalized status '%s'",
                    execution.id,
                    execution.type,
                    execution.action_id,
                    new_execution_status,
                )
                action = db_api.get_action(ctxt, execution.action_id)
                self._deallocate_minion_machines_for_action(ctxt, action)

            if ctxt.delete_trust_id:
                LOG.debug(
                    "Deleting Keystone trust following status change "
                    "for Execution '%s' (action '%s') from '%s' to '%s'",
                    execution.id,
                    execution.action_id,
                    previous_execution_status,
                    new_execution_status,
                )
                try:
                    keystone.delete_trust(ctxt)
                except Exception:
                    # NOTE: a failed trust cleanup should not be allowed to propagate
                    # out of here. This also runs inside task_completed, whose RPC
                    # caller treats any exception as its own task failure, which would
                    # cause it to erroneously report a failure for a task that already
                    # finalized successfully.
                    LOG.warning(
                        "Failed to delete Keystone trust '%s' for Execution '%s' "
                        "(action '%s'). The trust may be leaked and require manual "
                        "cleanup. Error was: %s",
                        ctxt.trust_id,
                        execution.id,
                        execution.action_id,
                        utils.get_exception_details(),
                    )
        else:
            LOG.debug(
                "Not deallocating minion machines for Execution '%s' "
                "of type '%s' (action '%s') yet as it is still in an "
                "active Execution status (%s)",
                execution.id,
                execution.type,
                execution.action_id,
                new_execution_status,
            )

        execution = db_api.set_execution_status(
            ctxt, execution.id, new_execution_status
        )

    @parent_tasks_execution_synchronized
    def set_task_host(
        self, ctxt: context.RequestContext, task_id: str, host: str
    ) -> None:
        """Saves the ID of the worker host which has accepted
        the task to the DB and marks the task as STARTING."""
        task = db_api.get_task(ctxt, task_id)
        new_status = constants.TASK_STATUS_STARTING
        exception_details = None
        if task.status == constants.TASK_STATUS_CANCELLING:
            raise exception.TaskIsCancelling(task_id=task_id)
        elif task.status == constants.TASK_STATUS_CANCELLING_AFTER_COMPLETION:
            if not task.on_error:
                LOG.warn(
                    "Non-error task '%s' was in '%s' status although it should"
                    " not have been. Setting a task host for it anyway.",
                    task.id,
                    task.status,
                )
            LOG.debug(
                "Task '%s' is in %s status, so it will be allowed to "
                "have a host set for it and run to completion.",
                task.id,
                task.status,
            )
            new_status = constants.TASK_STATUS_CANCELLING_AFTER_COMPLETION
            exception_details = (
                "This is a cleanup task so it will be allowed to run to "
                "completion despite user-cancellation."
            )
        elif task.status != constants.TASK_STATUS_PENDING:
            raise exception.InvalidTaskState(
                "Task with ID '%s' is in '%s' status instead of the "
                "expected '%s' required for it to have a task host set."
                % (task_id, task.status, constants.TASK_STATUS_PENDING)
            )
        LOG.info("Setting host for task with ID '%s' to '%s'", task_id, host)
        db_api.set_task_host_properties(ctxt, task_id, host=host)
        db_api.set_task_status(
            ctxt, task_id, new_status, exception_details=exception_details
        )
        LOG.info("Successfully set host for task with ID '%s' to '%s'", task_id, host)

    @parent_tasks_execution_synchronized
    def set_task_process(
        self, ctxt: context.RequestContext, task_id: str, process_id: int
    ) -> None:
        """Sets the ID of the Worker-side process for the given task,
        and marks the task as actually 'RUNNING'."""
        task = db_api.get_task(ctxt, task_id)
        if not task.host:
            raise exception.InvalidTaskState(
                "Task with ID '%s' (current status '%s') has no host set "
                "for it. Cannot set host process." % (task_id, task.status)
            )
        acceptable_statuses = [
            constants.TASK_STATUS_STARTING,
            constants.TASK_STATUS_CANCELLING_AFTER_COMPLETION,
        ]
        if task.status not in acceptable_statuses:
            raise exception.InvalidTaskState(
                "Task with ID '%s' is in '%s' status instead of the "
                "expected statuses (%s) required for it to have a task "
                "process set." % (task_id, task.status, acceptable_statuses)
            )

        LOG.info(
            "Setting process '%s' (host %s) for task '%s' and transitioning "
            "it from status '%s' to '%s'",
            process_id,
            task.host,
            task_id,
            task.status,
            constants.TASK_STATUS_RUNNING,
        )
        db_api.set_task_host_properties(ctxt, task_id, process_id=process_id)
        db_api.set_task_status(ctxt, task_id, constants.TASK_STATUS_RUNNING)
        LOG.info(
            "Successfully set task process for task with ID '%s' to '%s'",
            task_id,
            process_id,
        )

    def _check_clean_execution_deadlock(
        self,
        ctxt: context.RequestContext,
        execution: models.TasksExecution,
        task_statuses: dict | None = None,
        requery: bool = True,
    ) -> str:
        """Checks whether an execution is deadlocked.
        Deadlocked executions have no currently running/pending tasks
        but some remaining scheduled tasks.
        If this occurs, all pending/error-only tasks are marked
        as DEADLOCKED, and the execution is marked as such too.
        Returns the state of the execution when the check occured
        (either RUNNING or DEADLOCKED)
        """
        if requery:
            execution = db_api.get_tasks_execution(ctxt, execution.id)
        if not task_statuses:
            task_statuses = {}
            for task in execution.tasks:
                task_statuses[task.id] = task.status

        determined_state = constants.EXECUTION_STATUS_RUNNING
        status_vals = task_statuses.values()
        if constants.TASK_STATUS_SCHEDULED in status_vals and not (
            any([stat in status_vals for stat in constants.ACTIVE_TASK_STATUSES])
        ):
            LOG.warn(
                "Execution '%s' is deadlocked. Cleaning up now. Task statuses are: %s",
                execution.id,
                task_statuses,
            )
            for task_id, stat in task_statuses.items():
                if stat in (
                    constants.TASK_STATUS_SCHEDULED,
                    constants.TASK_STATUS_ON_ERROR_ONLY,
                ):
                    LOG.warn(
                        "Marking deadlocked task '%s' as that (current state: %s)",
                        task_id,
                        stat,
                    )
                    db_api.set_task_status(
                        ctxt,
                        task_id,
                        constants.TASK_STATUS_CANCELED_FROM_DEADLOCK,
                        exception_details=TASK_DEADLOCK_ERROR_MESSAGE,
                    )
            LOG.warn("Marking deadlocked execution '%s' as DEADLOCKED", execution.id)
            self._set_tasks_execution_status(
                ctxt, execution, constants.EXECUTION_STATUS_DEADLOCKED
            )
            LOG.error(
                "Execution '%s' is deadlocked. Cleanup has been performed. "
                "Task statuses at time of deadlock were: %s",
                execution.id,
                task_statuses,
            )
            determined_state = constants.EXECUTION_STATUS_DEADLOCKED
        return determined_state

    def _get_execution_status(
        self,
        ctxt: context.RequestContext,
        execution: models.TasksExecution,
        requery: bool = False,
    ) -> str:
        """Returns the global status of an execution.
        RUNNING - at least one task is RUNNING, STARTING, PENDING or CANCELLING
        COMPLETED - all non-error-only tasks are COMPLETED
        CANCELED - no more RUNNING/PENDING/SCHEDULED tasks but some CANCELED
        CANCELIING - at least one task in CANCELLING status
        ERROR - not RUNNING and at least one is ERROR'd
        DEADLOCKED - has SCHEDULED tasks but none RUNNING/PENDING/CANCELLING
        """
        is_running = False
        is_canceled = False
        is_cancelling = False
        is_errord = False
        has_scheduled_tasks = False
        task_stat_map = {}
        if requery:
            execution = db_api.get_tasks_execution(ctxt, execution.id)
        for task in execution.tasks:
            task_stat_map[task.id] = task.status
            if task.status in constants.ACTIVE_TASK_STATUSES:
                is_running = True
            if task.status in constants.CANCELED_TASK_STATUSES:
                is_canceled = True
            if task.status in (
                constants.TASK_STATUS_ERROR,
                constants.TASK_STATUS_FAILED_TO_SCHEDULE,
            ):
                is_errord = True
            if task.status in (
                constants.TASK_STATUS_CANCELLING,
                constants.TASK_STATUS_CANCELLING_AFTER_COMPLETION,
            ):
                is_cancelling = True
            if task.status == constants.TASK_STATUS_SCHEDULED:
                has_scheduled_tasks = True

        status = constants.EXECUTION_STATUS_COMPLETED
        if has_scheduled_tasks and not is_running:
            status = constants.EXECUTION_STATUS_DEADLOCKED
        elif is_cancelling:
            status = constants.EXECUTION_STATUS_CANCELLING
        elif is_running:
            if is_canceled:
                # means that a cancel was issued but some cleanup tasks are
                # currently being run, so the final status is CANCELLING:
                status = constants.EXECUTION_STATUS_CANCELLING
            else:
                status = constants.EXECUTION_STATUS_RUNNING
        elif is_errord:
            status = constants.EXECUTION_STATUS_ERROR
        # NOTE: user-canceled executions should never have ERROR'd tasks
        # (they should also be marked as CANCELED) so this comes last:
        elif is_canceled:
            status = constants.EXECUTION_STATUS_CANCELED

        LOG.debug(
            "Overall status for Execution '%s' determined to be '%s'."
            "Task statuses at time of decision: %s",
            execution.id,
            status,
            task_stat_map,
        )
        return status

    def _advance_execution_state(
        self,
        ctxt: context.RequestContext,
        execution: models.TasksExecution,
        requery: bool = True,
        instance: str | None = None,
    ) -> list[str]:
        """Advances the state of the execution by starting/refreshing
        the state of all child tasks.
        If the execution has finalized (either completed or error'd),
        updates its state to the finalized one.
        Returns a list of all the tasks which were started.
        NOTE: should only be called with a lock on the Execution!

        Requirements for a task to be started:
        - any SCHEDULED task with no deps will be instantly started
        - any task where all parent tasks got UNSCHEDULED will
          also be UNSCHEDULED
        - normal tasks (task.on_error==False & task.status==SCHEDULED):
            * started if all parent dependency tasks have been COMPLETED
            * instantly unscheduled if all parents finalized but some
              didn't complete successfuly.
        - on-error tasks (task.on_error==True & task.status==SCHEDULED):
            * all parent tasks (including on-error parents) must have
              reached a terminal state
            * at least one non-error parent task must have been COMPLETED
        """
        if requery:
            execution = db_api.get_tasks_execution(ctxt, execution.id)
        if execution.status not in constants.ACTIVE_EXECUTION_STATUSES:
            LOG.warn(
                "Execution state advancement called on Execution '%s' which "
                "is not in an active status in the DB (it's currently '%s'). "
                "Double-checking for deadlock and returning early.",
                execution.id,
                execution.status,
            )
            if self._check_clean_execution_deadlock(
                ctxt, execution, task_statuses=None, requery=not requery
            ) == (constants.EXECUTION_STATUS_DEADLOCKED):
                LOG.error(
                    "Execution '%s' deadlocked even before Transfer state "
                    "advancement . Cleanup has been perfomed. Returning.",
                    execution.id,
                )
            return []

        tasks_to_process = execution.tasks
        if instance:
            tasks_to_process = [
                task for task in execution.tasks if task.instance == instance
            ]
        if not tasks_to_process:
            raise exception.InvalidActionTasksExecutionState(
                "State advancement requested for execution '%s' for "
                "instance '%s', which has no tasks defined for it."
                % (execution.id, instance)
            )

        LOG.debug(
            "State of execution '%s' before state advancement is: %s",
            execution.id,
            execution.status,
        )

        origin = self._get_task_origin(ctxt, execution.action)
        destination = self._get_task_destination(ctxt, execution.action)
        action = db_api.get_action(ctxt, execution.action_id, include_task_info=True)
        origin_endpoint = db_api.get_endpoint(ctxt, execution.action.origin_endpoint_id)
        destination_endpoint = db_api.get_endpoint(
            ctxt, execution.action.destination_endpoint_id
        )

        started_tasks = []

        def _start_task(task: models.Task) -> str:
            task_info = None
            if task.instance not in action.info:
                LOG.error(
                    "No info present for instance '%s' in action '%s' for task"
                    " '%s' (type '%s') of execution '%s' (type '%s'). "
                    "Defaulting to empty dict."
                    % (
                        task.instance,
                        action.id,
                        task.id,
                        task.task_type,
                        execution.id,
                        execution.type,
                    )
                )
                task_info = {}
            else:
                task_info = action.info[task.instance]
            db_api.set_task_status(ctxt, task.id, constants.TASK_STATUS_PENDING)
            try:
                worker_rpc = self._get_worker_service_rpc_for_task(
                    ctxt, task, origin_endpoint, destination_endpoint
                )
                worker_rpc.begin_task(
                    ctxt,
                    task_id=task.id,
                    task_type=task.task_type,
                    origin=origin,
                    destination=destination,
                    instance=task.instance,
                    task_info=task_info,
                )
                LOG.debug(
                    "Successfully started task with ID '%s' (type '%s') "
                    "for execution '%s'",
                    task.id,
                    task.task_type,
                    execution.id,
                )
                started_tasks.append(task.id)
                return constants.TASK_STATUS_PENDING
            except Exception:
                LOG.warn(
                    "Error occured while starting new task '%s'. "
                    "Cancelling execution '%s'. Error was: %s",
                    task.id,
                    execution.id,
                    utils.get_exception_details(),
                )
                self._cancel_tasks_execution(ctxt, execution, requery=True)
                raise

        # aggregate all tasks and statuses:
        task_statuses = {}
        task_deps = {}
        on_error_tasks = []
        for task in execution.tasks:
            task_statuses[task.id] = task.status

            if task.depends_on:
                task_deps[task.id] = task.depends_on
            else:
                task_deps[task.id] = []

            if task.on_error:
                on_error_tasks.append(task.id)

        LOG.debug(
            "All task statuses before execution '%s' lifecycle iteration "
            "(for tasks of instance '%s'): %s",
            execution.id,
            instance,
            task_statuses,
        )

        # NOTE: the tasks are saved in a random order in the DB, which
        # complicates the processing logic so we just pre-sort:
        for task in sorted(tasks_to_process, key=lambda t: t.index):
            if task_statuses[task.id] == constants.TASK_STATUS_SCHEDULED:
                # immediately start depency-less tasks (on-error or otherwise)
                if not task_deps[task.id]:
                    LOG.info("Starting depency-less task '%s'", task.id)
                    task_statuses[task.id] = _start_task(task)
                    continue

                parent_task_statuses = {
                    dep_id: task_statuses[dep_id] for dep_id in task_deps[task.id]
                }

                # immediately unschedule tasks (on-error or otherwise)
                # if all of their parent tasks got un-scheduled:
                if task_deps[task.id] and all(
                    [
                        dep_stat == constants.TASK_STATUS_UNSCHEDULED
                        for dep_stat in parent_task_statuses.values()
                    ]
                ):
                    LOG.info(
                        "Unscheduling task '%s' as all parent "
                        "tasks got unscheduled: %s",
                        task.id,
                        parent_task_statuses,
                    )
                    db_api.set_task_status(
                        ctxt,
                        task.id,
                        constants.TASK_STATUS_UNSCHEDULED,
                        exception_details=(
                            "Unscheduled due to the unscheduling of all parent tasks."
                        ),
                    )
                    task_statuses[task.id] = constants.TASK_STATUS_UNSCHEDULED
                    continue

                # check all parents have finalized:
                if all(
                    [
                        dep_stat in constants.FINALIZED_TASK_STATUSES
                        for dep_stat in parent_task_statuses.values()
                    ]
                ):
                    # handle non-error tasks:
                    if task.id not in on_error_tasks:
                        # start non-error tasks whose parents have
                        # all completed successfully:
                        if all(
                            [
                                dep_stat == constants.TASK_STATUS_COMPLETED
                                for dep_stat in (parent_task_statuses.values())
                            ]
                        ):
                            LOG.info(
                                "Starting task '%s' as all dependencies have "
                                "completed successfully: %s",
                                task.id,
                                parent_task_statuses,
                            )
                            task_statuses[task.id] = _start_task(task)
                        else:
                            # it means one/more parents error'd/unscheduled
                            # so we mark this task as unscheduled:
                            LOG.info(
                                "Unscheduling plain task '%s' as not all "
                                "parent tasks completed successfully: %s",
                                task.id,
                                parent_task_statuses,
                            )
                            db_api.set_task_status(
                                ctxt,
                                task.id,
                                constants.TASK_STATUS_UNSCHEDULED,
                                exception_details=(
                                    "Unscheduled due to some parent tasks not "
                                    "having completed successfully."
                                ),
                            )
                            task_statuses[task.id] = constants.TASK_STATUS_UNSCHEDULED

                    # handle on-error tasks:
                    else:
                        non_error_parents = {
                            dep_id: task_statuses[dep_id]
                            for dep_id in parent_task_statuses.keys()
                            if dep_id not in on_error_tasks
                        }

                        # if there are no non-error parents whatsoever, it
                        # means that one or more of the parent on-error tasks
                        # [should] have a parent non-error task which failed:
                        if not non_error_parents and (
                            constants.TASK_STATUS_COMPLETED
                            in (parent_task_statuses.values())
                        ):
                            LOG.info(
                                "Starting on-error task '%s' as all parent "
                                "tasks have been finalized and there are "
                                "no non-error parents to directly depend on, "
                                "but one or more on-error tasks have completed"
                                " successfully: %s",
                                task.id,
                                parent_task_statuses,
                            )
                            task_statuses[task.id] = _start_task(task)
                        # start on-error tasks only if at least one non-error
                        # parent task has completed (COMPLETED or
                        # CANCELED_AFTER_COMPLETION both mean the task
                        # finished its work and may have created resources
                        # that need cleaning up):
                        elif any(
                            s in constants.CLEANUP_TASK_TRIGGER_STATUSES
                            for s in non_error_parents.values()
                        ):
                            LOG.info(
                                "Starting on-error task '%s' as all parent "
                                "tasks have been finalized and at least one "
                                "non-error parent (%s) was completed: %s",
                                task.id,
                                list(non_error_parents.keys()),
                                parent_task_statuses,
                            )
                            task_statuses[task.id] = _start_task(task)
                        else:
                            LOG.info(
                                "Unscheduling on-error task '%s' as none of "
                                "its parent non-error tasks (%s) have "
                                "completed successfully: %s",
                                task.id,
                                list(non_error_parents.keys()),
                                parent_task_statuses,
                            )
                            db_api.set_task_status(
                                ctxt,
                                task.id,
                                constants.TASK_STATUS_UNSCHEDULED,
                                exception_details=(
                                    "Unscheduled due to no non-error parent "
                                    "tasks having completed successfully."
                                ),
                            )
                            task_statuses[task.id] = constants.TASK_STATUS_UNSCHEDULED

                else:
                    LOG.debug(
                        "No lifecycle decision was taken with respect to task "
                        "%s of execution %s as not all parent tasks have "
                        "reached a terminal state: %s",
                        task.id,
                        execution.id,
                        parent_task_statuses,
                    )
            else:
                LOG.debug(
                    "No lifecycle decision to make for task '%s' of execution "
                    "'%s' as it is not in a position to be scheduled: %s",
                    task.id,
                    execution.id,
                    task_statuses[task.id],
                )

        if started_tasks:
            LOG.debug(
                "Started the following tasks for execution '%s': %s",
                execution.id,
                started_tasks,
            )
        else:
            # check for deadlock:
            if self._check_clean_execution_deadlock(
                ctxt, execution, task_statuses=task_statuses
            ) == (constants.EXECUTION_STATUS_DEADLOCKED):
                LOG.error(
                    "Execution '%s' deadlocked after Transfer state "
                    "advancement. Cleanup has been performed. "
                    "Returning early.",
                    execution.id,
                )
                return []
            LOG.debug("No new tasks were started for execution '%s'", execution.id)

        # check if execution status has changed:
        latest_execution_status = self._get_execution_status(
            ctxt, execution, requery=True
        )
        if latest_execution_status != execution.status:
            LOG.info(
                "Execution '%s' transitioned from status %s to %s "
                "following the updated task statuses: %s",
                execution.id,
                execution.status,
                latest_execution_status,
                task_statuses,
            )
            self._set_tasks_execution_status(ctxt, execution, latest_execution_status)
        else:
            LOG.debug(
                "Execution '%s' has remained in status '%s' following "
                "state advancement. task statuses are: %s",
                execution.id,
                latest_execution_status,
                task_statuses,
            )

        return started_tasks

    @staticmethod
    def _update_transfer_volumes_info(
        ctxt: context.RequestContext,
        transfer_id: str,
        instance: str,
        updated_task_info: dict[str, list],
    ) -> None:
        """WARN: the lock for the Transfer must be pre-acquired."""
        db_api.update_transfer_action_info_for_instance(
            ctxt, transfer_id, instance, updated_task_info
        )

    def _update_volumes_info_for_deployment_parent_transfer(
        self,
        ctxt: context.RequestContext,
        deployment_id: str,
        instance: str,
        updated_task_info: dict[str, list],
    ) -> None:
        deployment = db_api.get_deployment(ctxt, deployment_id)
        transfer_id = deployment.transfer_id

        with lockutils.lock(
            constants.TRANSFER_LOCK_NAME_FORMAT % transfer_id, external=True
        ):
            LOG.debug(
                "Updating volume_info in transfer due to snapshot "
                "restore during deployment. transfer id: %s",
                transfer_id,
            )
            self._update_transfer_volumes_info(
                ctxt, transfer_id, instance, updated_task_info
            )

    def _handle_task_sync_barrier(
        self,
        ctxt: context.RequestContext,
        task: models.Task,
        execution: models.TasksExecution,
        action: models.Deployment | models.Transfer,
    ) -> bool:
        """Implements a cross-instance sync barrier for clustered actions.

        If the completed task's type is in TASK_TYPES_TO_SYNC and the
        action is clustered, the task is set to SYNCING instead of
        remaining COMPLETED. Once all instances' tasks of the same type
        reach SYNCING, _handle_synced_tasks runs the type-specific sync
        logic, then all tasks are set to COMPLETED and their execution
        states are advanced.

        Returns True if the barrier was activated (caller should return
        early), False otherwise.
        """
        if task.task_type not in constants.TASK_TYPES_TO_SYNC:
            return False
        if not bool(getattr(action, "clustered", False)):
            return False

        db_api.set_task_status(ctxt, task.id, constants.TASK_STATUS_SYNCING)

        peer_tasks = [
            t
            for t in execution.tasks
            if t.task_type == task.task_type and t.id != task.id
        ]
        all_syncing = all(t.status == constants.TASK_STATUS_SYNCING for t in peer_tasks)
        if not all_syncing:
            LOG.info(
                "Task '%s' (type '%s') for instance '%s' is now SYNCING. "
                "Waiting for peer tasks of other instances to reach SYNCING.",
                task.id,
                task.task_type,
                task.instance,
            )
            return True

        LOG.info(
            "All tasks of type '%s' across all instances have reached "
            "SYNCING for execution '%s'. Running sync handler.",
            task.task_type,
            execution.id,
        )

        action = db_api.get_action(ctxt, execution.action_id, include_task_info=True)
        self._handle_synced_tasks(ctxt, task.task_type, execution, action)

        # NOTE: the sync handler may have updated the action info in the
        # DB through separate sessions (detaching the above `action` ORM
        # object in the process), so re-fetch it to get both a session-bound
        # object and the freshest task info for the post-task actions below:
        action = db_api.get_action(ctxt, execution.action_id, include_task_info=True)

        synced_tasks = [task] + peer_tasks
        for synced_task in synced_tasks:
            db_api.set_task_status(
                ctxt, synced_task.id, constants.TASK_STATUS_COMPLETED
            )

        for synced_task in synced_tasks:
            self._handle_post_task_actions(
                ctxt, synced_task, execution, action.info.get(synced_task.instance, {})
            )
            self._advance_execution_state(
                ctxt, execution, instance=synced_task.instance, requery=True
            )

        return True

    def _assign_clustered_export_disk_owners(
        self,
        ctxt: context.RequestContext,
        execution: models.TasksExecution,
        action: models.Transfer,
    ) -> None:
        """Assign an ``owner`` to every disk in each instance's export_info.

        The owner of a disk is the first instance (in ``action.instances``
        order) whose ``export_info`` reports that disk ``id``. For regular
        (non-shared) disks the owner is the only instance exposing them;
        for shared disks (same ``id`` reported by multiple instances),
        only the owner's DEPLOY_TRANSFER_DISKS task will create a destination
        volume and replicate data into it, while the other instances' tasks
        will only record a placeholder ``volumes_info`` entry with
        ``replicate_disk_data`` set to False (handled provider-side).
        """
        # NOTE: snapshot everything needed from the `action` ORM object
        # before any DB writes below:
        # update_transfer_action_info_for_instance runs in a separate
        # session, which leaves the passed-in `action` object detached from
        # its own session, so any lazy attribute access on it afterwards
        # would raise a DetachedInstanceError.
        action_id = execution.action_id
        instances = list(action.instances)
        action_info = action.info

        disk_owners_map = {}
        for instance_id in instances:
            export_info = action_info.get(instance_id, {}).get("export_info")
            if not export_info:
                LOG.warning(
                    "No export_info found for instance '%s' of action '%s' "
                    "while assigning clustered disk owners. Skipping it.",
                    instance_id,
                    action_id,
                )
                continue
            disks = export_info.get("devices", {}).get("disks", [])
            updated = False
            for disk in disks:
                disk_id = disk.get("id")
                if not disk_id:
                    continue
                if disk_id not in disk_owners_map:
                    disk_owners_map[disk_id] = instance_id
                owner = disk_owners_map[disk_id]
                if disk.get("owner") != owner:
                    disk["owner"] = owner
                    updated = True
            if updated:
                db_api.update_transfer_action_info_for_instance(
                    ctxt, action_id, instance_id, {"export_info": export_info}
                )
                LOG.info(
                    "Assigned disk owners in export_info of instance '%s' "
                    "for clustered action '%s': %s",
                    instance_id,
                    action_id,
                    {d.get("id"): d.get("owner") for d in disks},
                )

    def _handle_synced_tasks(
        self,
        ctxt: context.RequestContext,
        task_type: str,
        execution: models.TasksExecution,
        action: models.Transfer,
    ) -> None:
        """Runs type-specific logic after all instances reach a sync barrier.

        Called once all tasks of a given type across all instances have
        reached SYNCING. The handler can inspect and modify action info
        (e.g. export_info/volumes_info) for all instances.
        """
        if task_type == constants.TASK_TYPE_GET_INSTANCE_INFO:
            self._assign_clustered_export_disk_owners(ctxt, execution, action)
        elif task_type == constants.TASK_TYPE_SHUTDOWN_INSTANCE:
            LOG.info(
                "All instances have been shut down for clustered execution "
                "'%s'. No additional sync handling required for shutdown.",
                execution.id,
            )

    def _handle_post_task_actions(
        self,
        ctxt: context.RequestContext,
        task: models.Task,
        execution: models.TasksExecution,
        task_info: dict,
    ) -> None:
        task_type = task.task_type

        def _check_other_tasks_running(
            execution: models.TasksExecution, current_task: models.Task
        ) -> bool:
            still_running = False
            for other_task in execution.tasks:
                if other_task.id == current_task.id:
                    continue
                if other_task.status in constants.ACTIVE_TASK_STATUSES:
                    still_running = True
                    break
            return still_running

        if task_type == constants.TASK_TYPE_RESTORE_TRANSFER_DISK_SNAPSHOTS:
            # When restoring a snapshot in some import providers (OpenStack),
            # a new volume_id is generated. This needs to be updated in the
            # Transfer instance as well.
            volumes_info = task_info.get('volumes_info')
            if not volumes_info:
                LOG.warn(
                    "No volumes_info was provided by task '%s' (type '%s') "
                    "after completion. NOT updating parent action '%s'",
                    task.id,
                    task_type,
                    execution.action_id,
                )
            else:
                LOG.debug(
                    "Updating volumes_info for instance '%s' in parent action "
                    "'%s' following completion of task '%s' (type '%s'): %s",
                    task.instance,
                    execution.action_id,
                    task.id,
                    task_type,
                    utils.sanitize_task_info({'volumes_info': volumes_info}),
                )
                self._update_volumes_info_for_deployment_parent_transfer(
                    ctxt,
                    execution.action_id,
                    task.instance,
                    {"volumes_info": volumes_info},
                )

        elif task_type == (constants.TASK_TYPE_DELETE_TRANSFER_TARGET_DISK_SNAPSHOTS):
            if not task_info.get("clone_disks"):
                # The deployment completed. If the transfer is executed again,
                # new volumes need to be created in place of the deployed
                # ones.
                LOG.info(
                    "Unsetting 'volumes_info' for instance '%s' in Transfer "
                    "'%s' after completion of Transfer task '%s' "
                    "(type '%s') with clone_disks=False.",
                    task.instance,
                    execution.action_id,
                    task.id,
                    task_type,
                )
                self._update_volumes_info_for_deployment_parent_transfer(
                    ctxt, execution.action_id, task.instance, {"volumes_info": []}
                )

        elif task_type == constants.TASK_TYPE_FINALIZE_INSTANCE_DEPLOYMENT:
            # set 'transfer_result' in the 'base_transfer_action'
            # table if the task returned a result.
            if "transfer_result" in task_info:
                transfer_result = task_info.get("transfer_result")
                try:
                    schemas.validate_value(
                        transfer_result, schemas.CORIOLIS_VM_EXPORT_INFO_SCHEMA
                    )
                    LOG.debug(
                        "Setting result for transfer action '%s': %s",
                        execution.action_id,
                        transfer_result,
                    )
                    db_api.set_transfer_action_result(
                        ctxt, execution.action_id, task.instance, transfer_result
                    )
                except exception.SchemaValidationException:
                    LOG.warn(
                        "Could not validate transfer result '%s' against the "
                        "VM export info schema. NOT saving value in Database. "
                        "Exception details: %s",
                        transfer_result,
                        utils.get_exception_details(),
                    )
            else:
                LOG.debug(
                    "No 'transfer_result' was returned for task type '%s' "
                    "for transfer action '%s'",
                    task_type,
                    execution.action_id,
                )
        elif task_type in (
            constants.TASK_TYPE_UPDATE_SOURCE_TRANSFER,
            constants.TASK_TYPE_UPDATE_DESTINATION_TRANSFER,
        ):
            # NOTE: remember to update the `volumes_info`:
            # NOTE: considering this method is only called with a lock on the
            # `execution.action_id` (in a Transfer update tasks' case that's
            # the ID of the Transfer itself) we can safely call
            # `_update_transfer_volumes_info` below:
            self._update_transfer_volumes_info(
                ctxt,
                execution.action_id,
                task.instance,
                {"volumes_info": task_info.get("volumes_info", [])},
            )

            if task_type == constants.TASK_TYPE_UPDATE_DESTINATION_TRANSFER:
                # check if this was the last task in the update execution:
                still_running = _check_other_tasks_running(execution, task)
                if not still_running:
                    # it means this was the last update task in the Execution
                    # and we may safely update the params of the Transfer
                    # as they are in the DB:
                    LOG.info(
                        "All tasks of the '%s' Transfer update procedure have "
                        "completed successfully.  Setting the updated "
                        "parameter values on the parent Transfer itself.",
                        execution.action_id,
                    )
                    # NOTE: considering all the instances of the Transfer get
                    # the same params, it doesn't matter which instance's
                    # update task finishes last:
                    db_api.update_transfer(ctxt, execution.action_id, task_info)

        elif task_type in (
            constants.TASK_TYPE_ATTACH_VOLUMES_TO_SOURCE_MINION,
            constants.TASK_TYPE_DETACH_VOLUMES_FROM_SOURCE_MINION,
        ):
            updated_values = {
                "provider_properties": task_info["origin_minion_provider_properties"]
            }

            LOG.debug(
                "Updating minion provider properties of minion machine '%s' "
                "following the completion of task '%s' (type '%s') to %s",
                task_info['origin_minion_machine_id'],
                task.id,
                task_type,
                updated_values,
            )
            db_api.update_minion_machine(
                ctxt, task_info['origin_minion_machine_id'], updated_values
            )

        elif task_type in (
            constants.TASK_TYPE_ATTACH_VOLUMES_TO_DESTINATION_MINION,
            constants.TASK_TYPE_DETACH_VOLUMES_FROM_DESTINATION_MINION,
        ):
            updated_values = {
                "provider_properties": task_info[
                    "destination_minion_provider_properties"
                ]
            }

            LOG.debug(
                "Updating minion provider properties of minion machine '%s' "
                "following the completion of task '%s' (type '%s') to %s",
                task_info['destination_minion_machine_id'],
                task.id,
                task_type,
                updated_values,
            )
            db_api.update_minion_machine(
                ctxt, task_info['destination_minion_machine_id'], updated_values
            )

        elif task_type in (
            constants.TASK_TYPE_ATTACH_VOLUMES_TO_OSMORPHING_MINION,
            constants.TASK_TYPE_DETACH_VOLUMES_FROM_OSMORPHING_MINION,
        ):
            updated_values = {
                "provider_properties": task_info[
                    "osmorphing_minion_provider_properties"
                ]
            }

            LOG.debug(
                "Updating minion provider properties of minion machine '%s' "
                "following the completion of task '%s' (type '%s') to %s",
                task_info['osmorphing_minion_machine_id'],
                task.id,
                task_type,
                updated_values,
            )
            db_api.update_minion_machine(
                ctxt, task_info['osmorphing_minion_machine_id'], updated_values
            )

        elif task_type == constants.TASK_TYPE_RELEASE_SOURCE_MINION:
            LOG.debug(
                "Releasing source minion '%s' following the completion of "
                "task with ID '%s' (type '%s')",
                task_info['origin_minion_machine_id'],
                task.id,
                task_type,
            )
            self._minion_manager_client.deallocate_minion_machine(
                ctxt, task_info['origin_minion_machine_id']
            )

        elif task_type == constants.TASK_TYPE_RELEASE_DESTINATION_MINION:
            if task_info['destination_minion_machine_id'] != task_info.get(
                "osmorphing_minion_machine_id"
            ):
                LOG.debug(
                    "Releasing destination minion '%s' following the "
                    "completion of task with ID '%s' (type '%s')",
                    task_info['destination_minion_machine_id'],
                    task.id,
                    task_type,
                )
                self._minion_manager_client.deallocate_minion_machine(
                    ctxt, task_info['destination_minion_machine_id']
                )
            else:
                LOG.debug(
                    "NOT releasing destination minion with ID '%s' following "
                    "the completion of task with ID '%s' (type '%s') as it "
                    "also to be used as the OSMorphing minion.",
                    task_info['destination_minion_machine_id'],
                    task.id,
                    task_type,
                )

        elif task_type == constants.TASK_TYPE_RELEASE_OSMORPHING_MINION:
            LOG.debug(
                "Releasing OSMorphing minion '%s' following the completion of "
                "task with ID '%s' (type '%s')",
                task_info['osmorphing_minion_machine_id'],
                task.id,
                task_type,
            )
            self._minion_manager_client.deallocate_minion_machine(
                ctxt, task_info['osmorphing_minion_machine_id']
            )

        else:
            LOG.debug(
                "No post-task actions required for task '%s' of type '%s'",
                task.id,
                task_type,
            )

    @parent_tasks_execution_synchronized
    def task_completed(
        self, ctxt: context.RequestContext, task_id: str, task_result: dict
    ) -> bool:
        """Processes the result of the given task, and advances its execution.

        :returns: whether the worker service must clean up the resources created
            by the task by itself, as nothing else will.
        """
        LOG.info("Task completed: %s", task_id)

        task = db_api.get_task(ctxt, task_id)
        if task.status == constants.TASK_STATUS_CANCELLING_AFTER_COMPLETION:
            if not task.on_error:
                LOG.warn(
                    "Non-error task '%s' was marked as %s although it should "
                    "not have. It was run to completion anyway.",
                    task.id,
                    task.status,
                )
            LOG.info(
                "On-error task '%s' which was '%s' has just completed "
                "successfully.  Marking it as '%s' as a final status, "
                "but processing its result as if it completed successfully.",
                task_id,
                task.status,
                constants.TASK_STATUS_CANCELED_AFTER_COMPLETION,
            )
            db_api.set_task_status(
                ctxt,
                task_id,
                constants.TASK_STATUS_CANCELED_AFTER_COMPLETION,
                exception_details=(
                    "This is a cleanup task so it was allowed to run to "
                    "completion after user-cancellation."
                ),
            )
        elif task.status == constants.TASK_STATUS_CANCELLING:
            LOG.error(
                "Received confirmation that presumably cancelling task '%s' "
                "(status '%s') has just completed successfully. "
                "This should have never happened, indicates that its worker "
                "host ('%s') has either failed to cancel it properly, or it "
                "was completed before the cancellation request was received. "
                "Please check the worker logs for more details. "
                "Marking as %s and processing its result as if it completed "
                "successfully.",
                task.id,
                task.status,
                task.host,
                constants.TASK_STATUS_CANCELED_AFTER_COMPLETION,
            )
            db_api.set_task_status(
                ctxt,
                task_id,
                constants.TASK_STATUS_CANCELED_AFTER_COMPLETION,
                exception_details=(
                    "The worker host for this task ('%s') has either failed "
                    "at cancelling it or the cancellation request arrived "
                    "after it was already completed so this task was run to "
                    "completion. Please review the worker logs for "
                    "more relevant details." % (task.host)
                ),
            )
        elif task.status == constants.TASK_STATUS_FAILED_TO_CANCEL:
            LOG.error(
                "Received confirmation '%s' task '%s' has presumably just "
                "completed successfully. Marking as '%s' and processing its "
                "result as if it had completed normally.",
                task.status,
                task.id,
                constants.TASK_STATUS_CANCELED_AFTER_COMPLETION,
            )
            db_api.set_task_status(
                ctxt,
                task_id,
                constants.TASK_STATUS_CANCELED_AFTER_COMPLETION,
                exception_details=(
                    "The worker host for this task ('%s') had not either not "
                    "accepted task cancellation request when it was asked to "
                    "or had failed to receive the request, so this task was "
                    "run to completion. Please review the worker logs for "
                    "more relevant details." % (task.host)
                ),
            )
        elif task.status in constants.FINALIZED_TASK_STATUSES:
            LOG.error(
                "Received confirmation that presumably finalized task '%s' "
                "(status '%s') has just completed successfully from worker "
                "host '%s'. This should have never happened and indicates "
                "that there is an inconsistency with the task scheduling. "
                "Check the rest of the logs for further details. "
                "The results of this task will NOT be processed.",
                task.id,
                task.status,
                task.host,
            )
            return task.status not in constants.CLEANUP_TASK_TRIGGER_STATUSES
        else:
            if task.status != constants.TASK_STATUS_RUNNING:
                LOG.warn(
                    "Just-completed task '%s' was in '%s' state instead of "
                    "the expected '%s' state. Marking as '%s' anyway.",
                    task_id,
                    task.status,
                    constants.TASK_STATUS_RUNNING,
                    constants.TASK_STATUS_COMPLETED,
                )
            db_api.set_task_status(ctxt, task_id, constants.TASK_STATUS_COMPLETED)

        execution = db_api.get_tasks_execution(ctxt, task.execution_id)
        if self._is_worker_cleanup_unscheduled(execution, task):
            # NOTE: the result is not recorded either, as the action's info may
            # already refer to the workers of a newer execution:
            LOG.warning(
                "The task which would have deleted the worker deployed by task "
                "'%s' (type '%s') was already unscheduled. Leaving its deletion "
                "to worker host '%s'.",
                task.id,
                task.task_type,
                task.host,
            )
            return True

        with lockutils.lock(
            constants.EXECUTION_TYPE_TO_ACTION_LOCK_NAME_FORMAT_MAP[execution.type]
            % execution.action_id,
            external=True,
        ):
            action_id = execution.action_id
            action = db_api.get_action(ctxt, action_id, include_task_info=True)

            updated_task_info = None
            if task_result:
                LOG.info(
                    "Setting task %(task_id)s (type %(task_type)s)result for "
                    "instance %(instance)s into action %(action_id)s info: "
                    "%(task_result)s",
                    {
                        "task_id": task_id,
                        "instance": task.instance,
                        "task_type": task.task_type,
                        "action_id": action_id,
                        "task_result": utils.sanitize_task_info(task_result),
                    },
                )
                updated_task_info = db_api.update_transfer_action_info_for_instance(
                    ctxt, action_id, task.instance, task_result
                )
            else:
                action = db_api.get_action(ctxt, action_id, include_task_info=True)
                updated_task_info = action.info[task.instance]
                LOG.info(
                    "Task '%s' for instance '%s' of transfer action '%s' "
                    "has completed successfuly but has not returned "
                    "any result.",
                    task.id,
                    task.instance,
                    action_id,
                )

            # NOTE: refresh the execution just in case:
            execution = db_api.get_tasks_execution(ctxt, task.execution_id)

            if self._handle_task_sync_barrier(ctxt, task, execution, action):
                return False

            self._handle_post_task_actions(ctxt, task, execution, updated_task_info)

            newly_started_tasks = self._advance_execution_state(
                ctxt, execution, instance=task.instance, requery=False
            )
            if newly_started_tasks:
                LOG.info(
                    "The following tasks were started for execution '%s' "
                    "following the completion of task '%s' for instance %s: "
                    "%s" % (execution.id, task.id, task.instance, newly_started_tasks)
                )
            else:
                LOG.debug(
                    "No new tasks started for execution '%s' for instance "
                    "'%s' following the successful completion of task '%s'.",
                    execution.id,
                    task.instance,
                    task.id,
                )

        return False

    @staticmethod
    def _is_worker_cleanup_unscheduled(execution, task):
        """Whether the task meant to delete the worker deployed by the given task
        got unscheduled, as the latter was not expected to complete anymore."""
        cleanup_task_type = constants.TEMPORARY_WORKER_CLEANUP_TASK_TYPES.get(
            task.task_type
        )
        return any(
            t.task_type == cleanup_task_type
            and t.instance == task.instance
            and t.status == constants.TASK_STATUS_UNSCHEDULED
            for t in execution.tasks
        )

    def _cancel_execution_for_osmorphing_debugging(
        self, ctxt: context.RequestContext, execution
    ):
        # go through all scheduled tasks and cancel them:
        for subtask in execution.tasks:
            if subtask.task_type == constants.TASK_TYPE_OS_MORPHING:
                continue

            if subtask.status in constants.ACTIVE_TASK_STATUSES:
                raise exception.CoriolisException(
                    "Task %s is still in an active state (%s) although "
                    "it should not!" % (subtask.id, subtask.status)
                )

            if subtask.status in [
                constants.TASK_STATUS_SCHEDULED,
                constants.TASK_STATUS_ON_ERROR_ONLY,
            ]:
                msg = (
                    "This task was unscheduled for debugging an error in the "
                    "OSMorphing process."
                )
                if subtask.on_error:
                    msg = (
                        "%s Please note that any cleanup operations this task "
                        "should have included will need to performed manually "
                        "once the debugging process has been completed." % (msg)
                    )
                db_api.set_task_status(
                    ctxt,
                    subtask.id,
                    constants.TASK_STATUS_CANCELED_FOR_DEBUGGING,
                    exception_details=msg,
                )

    @parent_tasks_execution_synchronized
    def confirm_task_cancellation(
        self, ctxt: context.RequestContext, task_id, cancellation_details
    ):
        LOG.info(
            "Received confirmation of cancellation for task '%s': %s",
            task_id,
            cancellation_details,
        )
        task = db_api.get_task(ctxt, task_id)

        final_status = constants.TASK_STATUS_CANCELED
        exception_details = (
            "This task was user-cancelled. Additional cancellation "
            "info from worker service: '%s'" % cancellation_details
        )
        if task.status == constants.TASK_STATUS_CANCELLING_AFTER_COMPLETION:
            LOG.error(
                "Received cancellation confirmation for task '%s' which was "
                "in '%s' state. This likely means that a double-cancellation "
                "occurred. Marking task as '%s' either way.",
                task.id,
                task.status,
                final_status,
            )
        elif task.status == constants.TASK_STATUS_FORCE_CANCELED:
            # it means a force cancel has been issued before the
            # confirmation that the task was canceled came in:
            LOG.warn(
                "Only just received cancellation confirmation for "
                "force-canceled task '%s'. Leaving marked as "
                "force-cancelled.",
                task.id,
            )
            final_status = constants.TASK_STATUS_FORCE_CANCELED
            exception_details = (
                "This task was force-cancelled. Confirmation of its "
                "cancellation did eventually come in. Additional details on "
                "the cancellation: %s" % cancellation_details
            )
        elif task.status == constants.TASK_STATUS_FAILED_TO_CANCEL:
            final_status = constants.TASK_STATUS_CANCELED
            LOG.warn(
                "Only just received cancellation confirmation for task '%s' "
                "despite it being marked as '%s'. Marking as '%s' anyway. "
                "Error reported by worker was: %s",
                task.id,
                task.status,
                final_status,
                exception_details,
            )
            exception_details = (
                "The worker service for this task (%s) had either failed to "
                "cancel this task when it was initially asked to or did not "
                "receive the cancellation request, but it did eventually "
                "confirm the task's cancellation with the following "
                "details: %s" % (task.host, cancellation_details)
            )
        elif task.status in constants.FINALIZED_TASK_STATUSES:
            LOG.warn(
                "Received confirmation of cancellation for already finalized "
                "task '%s' (status '%s') from host '%s'. NOT modifying "
                "its status.",
                task.id,
                task.status,
                task.host,
            )
            final_status = task.status
        elif task.status != constants.TASK_STATUS_CANCELLING:
            LOG.warn(
                "Received confirmation of cancellation for non-CANCELLING "
                "task '%s' (status '%s'). Marking as '%s' anyway.",
                task.id,
                task.status,
                final_status,
            )

        db_api.set_task_status(
            ctxt, task.id, final_status, exception_details=exception_details
        )

        if final_status == task.status:
            LOG.debug(
                "NOT altering state of finalized task '%s' ('%s') following "
                "confirmation of cancellation. Updating its exception "
                "details though: %s",
                task.id,
                task.status,
                exception_details,
            )
        else:
            LOG.info(
                "Transitioning canceled task '%s' from '%s' to '%s' following "
                "confirmation of its cancellation.",
                task.id,
                task.status,
                final_status,
            )
            execution = db_api.get_tasks_execution(ctxt, task.execution_id)
            self._advance_execution_state(ctxt, execution, requery=False)

    @parent_tasks_execution_synchronized
    def set_task_error(
        self, ctxt: context.RequestContext, task_id: str, exception_details: str
    ) -> None:
        LOG.error(
            "Received error confirmation for task: %(task_id)s - %(ex)s",
            {"task_id": task_id, "ex": exception_details},
        )

        task = db_api.get_task(ctxt, task_id)

        final_status = constants.TASK_STATUS_ERROR
        if task.status == constants.TASK_STATUS_CANCELLING:
            final_status = constants.TASK_STATUS_CANCELED
        elif task.status == constants.TASK_STATUS_CANCELLING_AFTER_COMPLETION:
            final_status = constants.TASK_STATUS_CANCELED
            if not task.on_error:
                LOG.warn(
                    "Non-error '%s' was in '%s' status although it should "
                    "never have been marked as such. Marking as '%s' anyway.",
                    task.id,
                    task.status,
                    final_status,
                )
            else:
                LOG.warn(
                    "On-error task '%s' which was in '%s' status ended up "
                    "error-ing. Marking as '%s'",
                    task.id,
                    task.status,
                    final_status,
                )
                exception_details = (
                    "This is a cleanup task so was allowed to complete "
                    "following user-cancellation, but encountered an "
                    "error: %s" % exception_details
                )
        elif task.status == constants.TASK_STATUS_FORCE_CANCELED:
            # it means a force cancel has been issued priorly but
            # the task has error'd anyway:
            LOG.warn(
                "Only just received error confirmation for force-cancelled "
                "task '%s'. Leaving marked as force-cancelled.",
                task.id,
            )
            final_status = constants.TASK_STATUS_FORCE_CANCELED
            exception_details = (
                "This task was force-cancelled but ended up errorring anyway. "
                "The error details were: '%s'" % exception_details
            )
        elif task.status == constants.TASK_STATUS_FAILED_TO_CANCEL:
            final_status = constants.TASK_STATUS_CANCELED
            LOG.warn(
                "Only just received error confirmation for task '%s' despite "
                "it being marked as '%s'. Marking as '%s' anyway. Error "
                "reported by worker was: %s",
                task.id,
                task.status,
                final_status,
                exception_details,
            )
            exception_details = (
                "The worker service for this task (%s) has failed to cancel "
                "this task when it was asked to, and the task eventually "
                "exited with an error. The error details were: %s"
                % (task.host, exception_details)
            )
        elif task.status in constants.FINALIZED_TASK_STATUSES:
            LOG.error(
                "Error confirmation on task '%s' arrived despite it being "
                "in a terminal state ('%s'). This should never happen and "
                "indicates an issue with its scheduling/handling. Error "
                "was: %s",
                task.id,
                task.status,
                exception_details,
            )
            exception_details = (
                "Error confirmation came in for this task despite it having "
                "already been marked as %s. Please notify support of this "
                "occurence and share the Conductor and Worker logs. "
                "Error message in confirmation was: %s"
                % (task.status, exception_details)
            )

        LOG.debug(
            "Transitioning errored task '%s' from '%s' to '%s'",
            task.id,
            task.status,
            final_status,
        )
        db_api.set_task_status(ctxt, task_id, final_status, exception_details)

        task = db_api.get_task(ctxt, task_id)
        execution = db_api.get_tasks_execution(ctxt, task.execution_id)

        action_id = execution.action_id
        action = db_api.get_action(ctxt, action_id, include_task_info=True)
        with lockutils.lock(
            constants.EXECUTION_TYPE_TO_ACTION_LOCK_NAME_FORMAT_MAP[execution.type]
            % action_id,
            external=True,
        ):
            if task.task_type == constants.TASK_TYPE_OS_MORPHING and (
                CONF.conductor.debug_os_morphing_errors
            ):
                LOG.debug(
                    "Attempting to cancel execution '%s' of action '%s' "
                    "for OSMorphing debugging.",
                    execution.id,
                    action_id,
                )
                # NOTE: the OSMorphing task always runs by itself so no
                # further tasks should be running, but we double-check here:
                running = [
                    t
                    for t in execution.tasks
                    if t.status in constants.ACTIVE_TASK_STATUSES
                    and t.task_type != constants.TASK_TYPE_OS_MORPHING
                ]
                if not running:
                    self._cancel_execution_for_osmorphing_debugging(ctxt, execution)
                    db_api.set_task_status(
                        ctxt,
                        task_id,
                        final_status,
                        exception_details=(
                            "An error has occured during OSMorphing. Cleanup "
                            "will not be performed for debugging reasons. "
                            "Please review the Conductor logs for the debug "
                            "connection info. Original error was: %s"
                            % (exception_details)
                        ),
                    )
                    LOG.warn(
                        "All subtasks for Deployment '%s' have been cancelled "
                        "to allow for OSMorphing debugging. The connection "
                        "info for the worker VM is: %s",
                        action_id,
                        action.info.get(task.instance, {}).get(
                            'osmorphing_connection_info', {}
                        ),
                    )
                    self._set_tasks_execution_status(
                        ctxt,
                        execution,
                        constants.EXECUTION_STATUS_CANCELED_FOR_DEBUGGING,
                    )
                else:
                    LOG.warn(
                        "Some tasks are running in parallel with the "
                        "OSMorphing task, a debug setup cannot be safely "
                        "achieved. Proceeding with cleanup tasks as usual."
                    )
                    self._abort_peer_sync_barrier_tasks_on_error(
                        ctxt, execution, task, exception_details
                    )
                    self._cancel_tasks_execution(ctxt, execution)
            else:
                self._abort_peer_sync_barrier_tasks_on_error(
                    ctxt, execution, task, exception_details
                )
                self._cancel_tasks_execution(ctxt, execution)

    @task_synchronized
    def add_task_event(self, ctxt: context.RequestContext, task_id, level, message):
        LOG.info("Adding event for task '%s': %s", task_id, message)
        task = db_api.get_task(ctxt, task_id)
        if task.status not in constants.ACTIVE_TASK_STATUSES:
            raise exception.InvalidTaskState(
                "Task with ID '%s' is in a non-running state ('%s') but it "
                "has received a task event from its task host ('%s'). "
                "Refusing task event. The event string was: %s"
                % (task.id, task.status, task.host, message)
            )
        db_api.add_task_event(ctxt, task_id, level, message)

    @task_synchronized
    def add_task_progress_update(
        self,
        ctxt: context.RequestContext,
        task_id: str,
        message: str,
        initial_step: int = 0,
        total_steps: int = 0,
    ) -> models.TaskProgressUpdate:
        LOG.info("Adding task progress update: %s", task_id)
        task = db_api.get_task(ctxt, task_id)
        if task.status not in constants.ACTIVE_TASK_STATUSES:
            raise exception.InvalidTaskState(
                "Task with ID '%s' is in a non-running state ('%s') but it "
                "has received a progress update from its task host ('%s'). "
                "Refusing progress update. The progress update string "
                "was: %s" % (task.id, task.status, task.host, message)
            )
        return db_api.add_task_progress_update(
            ctxt, task_id, message, initial_step=initial_step, total_steps=total_steps
        )

    @task_synchronized
    def update_task_progress_update(
        self,
        ctxt: context.RequestContext,
        task_id: str,
        progress_update_index: int,
        new_current_step: int,
        new_total_steps=None,
        new_message=None,
    ) -> None:
        LOG.info(
            "Updating progress update with index '%s' for task %s: %s",
            progress_update_index,
            task_id,
            new_current_step,
        )
        db_api.update_task_progress_update(
            ctxt,
            task_id,
            progress_update_index,
            new_current_step,
            new_total_steps=new_total_steps,
            new_message=new_message,
        )

    @staticmethod
    def _get_transfer_schedule(
        ctxt: context.RequestContext,
        transfer_id: str,
        schedule_id: str,
        expired: bool = True,
    ) -> models.TransferSchedule:
        schedule = db_api.get_transfer_schedule(
            ctxt, transfer_id, schedule_id, expired=expired
        )
        if not schedule:
            raise exception.NotFound(
                "Schedule with ID '%s' for Transfer '%s' not found."
                % (schedule_id, transfer_id)
            )
        return schedule

    def create_transfer_schedule(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        schedule: dict[str, int],
        enabled: bool,
        exp_date,
        shutdown_instance: bool,
        auto_deploy: bool,
    ) -> models.TransferSchedule:
        keystone.create_trust(ctxt)
        transfer = self._get_transfer(ctxt, transfer_id)
        transfer_schedule = models.TransferSchedule()
        transfer_schedule.id = str(uuid.uuid4())
        transfer_schedule.transfer = transfer
        transfer_schedule.transfer_id = transfer_id
        transfer_schedule.schedule = schedule
        transfer_schedule.expiration_date = exp_date
        transfer_schedule.enabled = enabled
        transfer_schedule.shutdown_instance = shutdown_instance
        transfer_schedule.auto_deploy = auto_deploy
        transfer_schedule.trust_id = ctxt.trust_id

        db_api.add_transfer_schedule(
            ctxt,
            transfer_schedule,
            lambda ctxt, sched: self._transfer_cron_client.register(ctxt, sched),
        )
        return self.get_transfer_schedule(ctxt, transfer_id, transfer_schedule.id)

    @schedule_synchronized
    def update_transfer_schedule(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        schedule_id: str,
        updated_values: dict,
    ) -> models.TransferSchedule:
        db_api.update_transfer_schedule(
            ctxt,
            transfer_id,
            schedule_id,
            updated_values,
            None,
            lambda ctxt, sched: self._transfer_cron_client.register(ctxt, sched),
        )
        return self._get_transfer_schedule(ctxt, transfer_id, schedule_id)

    def _cleanup_schedule_resources(
        self, ctxt: context.RequestContext, schedule: models.TransferSchedule
    ) -> None:
        self._transfer_cron_client.unregister(ctxt, schedule)
        if schedule.trust_id:
            tmp_trust = context.get_admin_context(trust_id=schedule.trust_id)
            try:
                keystone.delete_trust(tmp_trust)
            except Exception:
                LOG.warning(
                    f"Failed to delete schedule's trust_id. Trust might "
                    f"already be deleted. Error was: "
                    f"{utils.get_exception_details()}"
                )

    @schedule_synchronized
    def delete_transfer_schedule(
        self, ctxt: context.RequestContext, transfer_id: str, schedule_id: str
    ) -> None:
        transfer = self._get_transfer(ctxt, transfer_id)
        transfer_status = transfer.last_execution_status
        valid_statuses = list(
            itertools.chain(
                constants.FINALIZED_EXECUTION_STATUSES,
                [constants.EXECUTION_STATUS_UNEXECUTED],
            )
        )
        if transfer_status not in valid_statuses:
            raise exception.InvalidTransferState(
                'Transfer Schedule cannot be deleted while the Transfer is in '
                '%s state. Please wait for the Transfer execution to finish'
                % (transfer_status)
            )
        db_api.delete_transfer_schedule(
            ctxt,
            transfer_id,
            schedule_id,
            None,
            lambda ctxt, sched: self._cleanup_schedule_resources(ctxt, sched),
        )

    @transfer_synchronized
    def get_transfer_schedules(
        self,
        ctxt: context.RequestContext,
        transfer_id: str | None = None,
        expired: bool = True,
    ) -> list[models.TransferSchedule]:
        return db_api.get_transfer_schedules(
            ctxt, transfer_id=transfer_id, expired=expired
        )

    @schedule_synchronized
    def get_transfer_schedule(
        self,
        ctxt: context.RequestContext,
        transfer_id: str,
        schedule_id: str,
        expired: bool = True,
    ) -> models.TransferSchedule | None:
        return self._get_transfer_schedule(
            ctxt, transfer_id, schedule_id, expired=expired
        )

    @transfer_synchronized
    def update_transfer(
        self, ctxt: context.RequestContext, transfer_id: str, updated_properties: dict
    ) -> dict:
        transfer = self._get_transfer(ctxt, transfer_id, include_task_info=True)

        minion_pool_fields = [
            "origin_minion_pool_id",
            "destination_minion_pool_id",
            "instance_osmorphing_minion_pool_mappings",
        ]
        if any([mpf in updated_properties for mpf in minion_pool_fields]):
            # NOTE: this is just a dummy Transfer model to use for validation:
            dummy = models.Transfer()
            dummy.id = transfer.id
            dummy.instances = transfer.instances
            dummy.origin_endpoint_id = transfer.origin_endpoint_id
            dummy.destination_endpoint_id = transfer.destination_endpoint_id
            dummy.origin_minion_pool_id = updated_properties.get(
                'origin_minion_pool_id'
            )
            dummy.destination_minion_pool_id = updated_properties.get(
                'destination_minion_pool_id'
            )
            dummy.instance_osmorphing_minion_pool_mappings = updated_properties.get(
                'instance_osmorphing_minion_pool_mappings'
            )
            self._check_minion_pools_for_action(ctxt, dummy)

        self._check_transfer_running_executions(ctxt, transfer)
        if updated_properties.get('user_scripts'):
            transfer.user_scripts = updated_properties['user_scripts']
        execution = models.TasksExecution()
        execution.id = str(uuid.uuid4())
        execution.status = constants.EXECUTION_STATUS_UNEXECUTED
        execution.action = transfer
        execution.type = constants.EXECUTION_TYPE_TRANSFER_UPDATE

        for instance in transfer.instances:
            LOG.debug(
                "Pre-transfer-update task_info for instance '%s' of Transfer '%s': %s",
                instance,
                transfer_id,
                utils.sanitize_task_info(transfer.info[instance]),
            )

            # NOTE: "circular assignment" would lead to a `None` value
            # so we must operate on a copy:
            inst_info_copy = copy.deepcopy(transfer.info[instance])

            # NOTE: we update the various values in the task info itself
            # As a result, the values within the task_info will be the updated
            # values which will be checked. The old values will be sent to the
            # tasks through the origin/destination parameters for them to be
            # compared to the new ones.
            # The actual values on the Transfer object itself will be set
            # during _handle_post_task_actions once the final destination-side
            # update task will be completed.
            inst_info_copy.update(
                {
                    key: updated_properties[key]
                    for key in updated_properties
                    if key != "destination_environment"
                }
            )
            # NOTE: the API service labels the target-env as the
            # "destination_environment":
            if "destination_environment" in updated_properties:
                inst_info_copy["target_environment"] = updated_properties[
                    "destination_environment"
                ]
            transfer.info[instance] = inst_info_copy

            LOG.debug(
                "Updated task_info for instance '%s' of Transfer "
                "'%s' which will be verified during update procedure: %s",
                instance,
                transfer_id,
                utils.sanitize_task_info(transfer.info[instance]),
            )

            get_instance_info_task = self._create_task(
                instance, constants.TASK_TYPE_GET_INSTANCE_INFO, execution
            )
            update_source_transfer_task = self._create_task(
                instance, constants.TASK_TYPE_UPDATE_SOURCE_TRANSFER, execution
            )
            self._create_task(
                instance,
                constants.TASK_TYPE_UPDATE_DESTINATION_TRANSFER,
                execution,
                depends_on=[
                    get_instance_info_task.id,
                    # NOTE: the dest-side update task must be done after
                    # the source-side one as both can potentially modify
                    # the 'volumes_info' together:
                    update_source_transfer_task.id,
                ],
            )

        self._check_execution_tasks_sanity(execution, transfer.info)

        # update the action info for all of the instances in the Transfer:
        for instance in execution.action.instances:
            db_api.update_transfer_action_info_for_instance(
                ctxt, transfer.id, instance, transfer.info[instance]
            )

        db_api.add_transfer_tasks_execution(ctxt, execution)
        LOG.debug("Execution for Transfer update tasks created: %s", execution.id)

        self._begin_tasks(ctxt, transfer, execution)

        return self.get_transfer_tasks_execution(ctxt, transfer_id, execution.id)

    def get_diagnostics(self, ctxt: context.RequestContext) -> dict:
        diagnostics = utils.get_diagnostics_info()
        if self._licensing_client:
            diagnostics['licensing_status'] = (
                self._licensing_client.get_licence_status()
            )
            diagnostics['licences'] = self._licensing_client.get_licences()
            diagnostics['reservations'] = self._licensing_client.get_reservations()
        else:
            LOG.debug(
                "Licensing client not instantiated. Cannot add licensing "
                "information to diagnostics."
            )
        return diagnostics

    def create_region(
        self,
        ctxt: context.RequestContext,
        region_name: str,
        description: str = "",
        enabled: bool = True,
    ) -> models.Region:
        region = models.Region()
        region.id = str(uuid.uuid4())
        region.name = region_name
        region.description = description
        region.enabled = enabled
        db_api.add_region(ctxt, region)
        return self.get_region(ctxt, region.id)

    def get_regions(self, ctxt: context.RequestContext) -> list[models.Region]:
        return db_api.get_regions(ctxt)

    @region_synchronized
    def get_region(
        self, ctxt: context.RequestContext, region_id: str
    ) -> models.Region | None:
        region = db_api.get_region(ctxt, region_id)
        if not region:
            raise exception.NotFound("Region with ID '%s' not found." % region_id)
        return region

    @region_synchronized
    def update_region(
        self,
        ctxt: context.RequestContext,
        region_id: str,
        updated_values: dict[str, str],
    ) -> models.Region:
        LOG.info(
            "Attempting to update region '%s' with payload: %s",
            region_id,
            updated_values,
        )
        db_api.update_region(ctxt, region_id, updated_values)
        LOG.info("Region '%s' successfully updated", region_id)
        return db_api.get_region(ctxt, region_id)

    @region_synchronized
    def delete_region(self, ctxt: context.RequestContext, region_id: str) -> None:
        # TODO(aznashwan): add checks for endpoints/services
        # associated to the region before deletion:
        db_api.delete_region(ctxt, region_id)

    def register_service(
        self,
        ctxt: context.RequestContext,
        host: str,
        binary: str,
        topic: str,
        enabled: bool,
        mapped_regions: list | None = None,
        providers: dict | None = None,
        specs: dict | None = None,
    ) -> models.Service:
        service = db_api.find_service(ctxt, host, binary, topic=topic)
        if service:
            raise exception.Conflict(
                "A Service with the specified parameters (host %s, binary %s, "
                "topic %s) has already been registered under ID: %s"
                % (host, binary, topic, service.id)
            )

        service = models.Service()
        service.id = str(uuid.uuid4())
        service.host = host
        service.binary = binary
        service.enabled = enabled
        service.topic = topic
        service.status = constants.SERVICE_STATUS_UP

        if None in (providers, specs):
            worker_rpc = rpc_worker_client.WorkerClient(host=service.host)
            status = worker_rpc.get_service_status(ctxt)

            service.providers = status["providers"]
            service.specs = status["specs"]
        else:
            service.providers = providers
            service.specs = specs

        # create the service:
        try:
            db_api.add_service(ctxt, service)
        except db_exception.DBDuplicateEntry:
            raise exception.Conflict(
                "A Service with the specified parameters (host %s, binary %s, "
                "topic %s) has already been registered." % (host, binary, topic)
            )
        LOG.debug("Added new service to DB: %s", service.id)

        # add region associations:
        if mapped_regions:
            try:
                db_api.update_service(
                    ctxt, service.id, {"mapped_regions": mapped_regions}
                )
            except Exception:
                LOG.warn(
                    "Error adding region mappings during new service "
                    "registration (host: %s), cleaning up endpoint and "
                    "all created mappings for regions: %s",
                    service.host,
                    mapped_regions,
                )
                db_api.delete_service(ctxt, service.id)
                raise

        return self.get_service(ctxt, service.id)

    def check_service_registered(
        self, ctxt: context.RequestContext, host: str, binary: str, topic: str
    ) -> models.Service | None:
        props = "host='%s', binary='%s', topic='%s'" % (host, binary, topic)
        LOG.debug("Checking for existence of service with properties: %s", props)
        service = db_api.find_service(ctxt, host, binary, topic=topic)
        if service:
            LOG.debug("Found service '%s' for properties %s", service.id, props)
        else:
            LOG.debug(
                "Could not find any service with the specified properties: %s", props
            )
        return service

    def get_services(self, ctxt: context.RequestContext) -> list[models.Service]:
        return db_api.get_services(ctxt)

    @service_synchronized
    def get_service(
        self, ctxt: context.RequestContext, service_id: str
    ) -> models.Service:
        service = db_api.get_service(ctxt, service_id)
        if not service:
            raise exception.NotFound("Service with ID '%s' not found." % service_id)
        return service

    @service_synchronized
    def update_service(
        self, ctxt: context.RequestContext, service_id: str, updated_values: dict
    ) -> models.Service:
        LOG.info(
            "Attempting to update service '%s' with payload: %s",
            service_id,
            updated_values,
        )
        db_api.update_service(ctxt, service_id, updated_values)
        LOG.info("Successfully updated service '%s'", service_id)
        return db_api.get_service(ctxt, service_id)

    @service_synchronized
    def delete_service(self, ctxt: context.RequestContext, service_id: str) -> None:
        db_api.delete_service(ctxt, service_id)
