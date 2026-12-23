# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
Base test classes for the Coriolis integration tests.

Ensures the shared ``_IntegrationHarness`` is running (started once per
process) and exposes its port and paths as class attributes. The heavy
lifting - CONF overrides, DB sync, service startup - happens inside the
harness and is not repeated for each subclass.

Subclasses must be run as root.
"""

import atexit
import os
import threading
import time
import traceback
import unittest
from typing import Any
from unittest import mock

import oslo_messaging as messaging
from coriolisclient import client as coriolis_client
from keystoneauth1 import session as ks_session
from oslo_config import cfg
from oslo_db.sqlalchemy import models
from oslo_log import log as logging

from coriolis import constants, context, exception, utils
from coriolis.db import api as db_api
from coriolis.providers import backup_writers
from coriolis.providers import factory as providers_factory
from coriolis.tests import test_base
from coriolis.tests.integration import harness

CONF = cfg.CONF
LOG = logging.getLogger(__name__)

# Statuses that represent a completed allocation attempt.
MINION_ALLOCATED_TERMINAL = {
    constants.MINION_POOL_STATUS_ALLOCATED,
    constants.MINION_POOL_STATUS_ERROR,
}

# Statuses that represent a completed deallocation attempt.
MINION_DEALLOCATED_TERMINAL = {
    constants.MINION_POOL_STATUS_DEALLOCATED,
    constants.MINION_POOL_STATUS_ERROR,
}

# We'll be creating a minion pool per provider (for providers that support them), and
# we'll be using them for most of the integration tests. Some transfer / OS morphing
# tests will run without minion pools, as those scenarios still have to be tested.
_DEFAULT_POOL_MINIMUM_MINIONS = 1
_DEFAULT_POOL_MAXIMUM_MINIONS = 1
_DEFAULT_POOL_MINION_MAX_IDLE_TIME = 3600
_DEFAULT_POOL_MINION_RETENTION_STRATEGY = (
    constants.MINION_POOL_MACHINE_RETENTION_STRATEGY_DELETE
)

# Default endpoints / pools, created lazily once per run as needed
# (_get_shared_endpoint / _get_shared_pool), keyed by provider platform
# (constants.PROVIDER_PLATFORM_SOURCE / _DESTINATION).
_SHARED_ENDPOINTS: dict[str, Any] = {}
_SHARED_POOL_IDS: dict[str, str] = {}


class CoriolisIntegrationTestBase(test_base.CoriolisBaseTestCase):
    """Base class for integration tests."""

    @classmethod
    def setUpClass(cls):
        if os.geteuid() != 0:
            raise unittest.SkipTest("Integration tests must run as root")

        super().setUpClass()
        cls._harness = harness._IntegrationHarness.get()
        cls._workdir = cls._harness.workdir
        cls._lock_path = cls._harness.lock_path
        cls._api_port = cls._harness.api_port
        cls._exp_provider = cls._harness.exp_provider
        cls._exp_platform = cls._harness.exp_provider_platform
        cls._exp_conn_info = cls._harness.exp_conn_info
        cls._exp_env_options = cls._harness.exp_env_options

        cls._imp_provider = cls._harness.imp_provider
        cls._imp_platform = cls._harness.imp_provider_platform
        cls._imp_conn_info = cls._harness.imp_conn_info
        cls._imp_env_options = cls._harness.imp_env_options
        cls._storage_mappings = cls._harness.imp_storage_mappings
        cls._imp_pool_env = cls._harness.imp_minion_pool_environment
        cls._imp_windows_pool_env = cls._harness.imp_windows_minion_pool_environment
        cls._exp_pool_env = cls._harness.exp_minion_pool_environment

        cls._client = cls.get_client()

    def setUp(self):
        super().setUp()

        to_patch = [
            # Prevent the test runner from being killed by Coriolis sending
            # SIGINT to in-process workers.
            "psutil.Process.send_signal",
        ]
        for thing in to_patch:
            patcher = mock.patch(thing)
            patcher.start()
            self.addCleanup(patcher.stop)

        # fake:// oslo_messaging doesn't serialize objects. After calls, some
        # actions may remain as objects, yet they are expected to be dicts.
        self._patch_rpc_client_method("call")
        self._patch_rpc_client_method("cast")

    def _patch_rpc_client_method(self, method):
        original_call = getattr(messaging.RPCClient, method)

        def _call(self, ctxt, method, **kwargs):
            for key, value in kwargs.items():
                if isinstance(value, models.ModelBase):
                    kwargs[key] = dict(value.items())

            return original_call(self, ctxt, method, **kwargs)

        self._patch_method(messaging.RPCClient, method, _call)

    def _patch_method(self, obj, method_name, new):
        """Replace the method of *obj* until the test ends.

        Patching a method which is already patched chains the replacements, as
        long as each of them calls the method it replaced.
        """
        patcher = mock.patch.object(obj, method_name, new)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _wait_for(self, condition, timeout=300, message=""):
        """Wait until *condition* returns true, failing the test on timeout."""
        deadline = time.monotonic() + timeout
        while not condition():
            if time.monotonic() > deadline:
                self.fail(f"Timed out waiting for {message}")

            time.sleep(0.5)

    # Helpers for subclasses
    @classmethod
    def get_client(cls):
        """Return a coriolisclient.Client pointed at the in-process API."""
        auth = cls._harness.keystone.get_auth()
        return coriolis_client.Client(
            session=ks_session.Session(auth=auth),
            project_id=cls._harness.keystone.project_id,
            # Not "endpoint": that appends "/v1", which the test router doesn't use.
            endpoint_override='http://127.0.0.1:%d' % cls._api_port,
        )

    @classmethod
    def _create_endpoint(cls, **kwargs):
        endpoint_kwargs = {
            "description": "",
            "regions": [],
        }
        endpoint_kwargs.update(kwargs)
        endpoint = cls._client.endpoints.create(**endpoint_kwargs)
        cls.addClassCleanup(cls._client.endpoints.delete, endpoint.id)

        return endpoint

    def _create_transfer(
        self,
        src_id,
        dst_id,
        instances,
        source_environment=None,
        destination_environment=None,
        **kwargs,
    ):
        """Create a Replica transfer object and return its ID."""

        destination_environment = destination_environment or self._imp_env_options

        transfer = self._client.transfers.create(
            origin_endpoint_id=src_id,
            destination_endpoint_id=dst_id,
            source_environment=source_environment or {},
            destination_environment=destination_environment,
            instances=instances,
            transfer_scenario=constants.TRANSFER_SCENARIO_REPLICA,
            network_map={},
            storage_mappings=self._storage_mappings,
            notes="integration test replica",
            skip_os_morphing=True,
            **kwargs,
        )
        self.addCleanup(self._ignoreExc(self._client.transfers.delete), transfer.id)

        return transfer

    @classmethod
    def _create_pool(
        cls,
        endpoint_id,
        name="test-pool",
        skip_allocation=True,
        wait_for_allocation=False,
        platform=constants.PROVIDER_PLATFORM_DESTINATION,
        os_type=constants.OS_TYPE_LINUX,
        minimum_minions=_DEFAULT_POOL_MINIMUM_MINIONS,
        maximum_minions=_DEFAULT_POOL_MAXIMUM_MINIONS,
        minion_max_idle_time=_DEFAULT_POOL_MINION_MAX_IDLE_TIME,
        minion_retention_strategy=_DEFAULT_POOL_MINION_RETENTION_STRATEGY,
        class_cleanup=True,
    ):
        """Create a pool, deleted at class teardown if *class_cleanup*."""
        if platform != constants.PROVIDER_PLATFORM_DESTINATION:
            env_options = cls._exp_pool_env
        elif os_type == constants.OS_TYPE_WINDOWS:
            env_options = cls._imp_windows_pool_env
        else:
            env_options = cls._imp_pool_env

        pool = cls._client.minion_pools.create(
            name=name,
            endpoint=endpoint_id,
            platform=platform,
            os_type=os_type,
            environment_options=env_options,
            minimum_minions=minimum_minions,
            maximum_minions=maximum_minions,
            minion_max_idle_time=minion_max_idle_time,
            minion_retention_strategy=minion_retention_strategy,
            skip_allocation=skip_allocation,
        )
        if class_cleanup:
            cls.addClassCleanup(cls._safe_delete_pool, pool.id)

        if wait_for_allocation:
            pool_obj = cls._wait_for_pool(pool.id, MINION_ALLOCATED_TERMINAL)
            if pool_obj.status != constants.MINION_POOL_STATUS_ALLOCATED:
                raise AssertionError(
                    "Pool did not reach ALLOCATED (got %s)" % pool_obj.status
                )

        return pool

    @classmethod
    def _safe_delete_pool(cls, pool_id):
        """Delete pool, force-deallocating first if needed."""
        try:
            pool = cls._client.minion_pools.get(pool_id)
        except Exception:
            LOG.info("[Cleanup]: Pool '%s' not found. Skip delete.")
            return

        # NOTE: checked before the forced deallocation, which cleans them up:
        leaks = cls._get_pool_leaks(pool_id)

        if pool.status not in MINION_DEALLOCATED_TERMINAL:
            cls._client.minion_pools.deallocate_minion_pool(pool_id, force=True)
            cls._wait_for_pool(pool_id, MINION_DEALLOCATED_TERMINAL)

        cls._client.minion_pools.delete(pool_id)

        if leaks:
            raise AssertionError(
                "Minion pool %s was left with: %s" % (pool_id, "; ".join(leaks))
            )

    @classmethod
    def _get_pool_leaks(cls, pool_id):
        """Return what the transfers left behind on the machines of the pool.

        These are the disks still attached to its minions, as listed by the test
        provider of the pool's platform. Only the Linux minions which are powered
        on can be checked.
        """
        pool = db_api.get_minion_pool(
            cls._get_db_context(), pool_id, include_machines=True
        )

        provider = cls._harness.exp_provider
        if pool.platform == constants.PROVIDER_PLATFORM_DESTINATION:
            provider = cls._harness.imp_provider

        leaks = []
        for machine in pool.minion_machines:
            if (
                pool.os_type != constants.OS_TYPE_LINUX
                or machine.power_status
                != constants.MINION_MACHINE_POWER_STATUS_POWERED_ON
                or not machine.connection_info
            ):
                continue

            try:
                disks = provider.get_minion_disks(machine.connection_info)
                if disks:
                    leaks.append("machine %s attached to %s" % (machine.id, disks))
            except Exception:
                # NOTE: e.g. the minion died, as some tests make them do:
                LOG.warning(
                    "Could not list the disks of minion machine %s of pool %s. "
                    "Error was: %s",
                    machine.id,
                    pool_id,
                    utils.get_exception_details(),
                )
                continue

        return leaks

    @classmethod
    def _wait_for_pool(cls, pool_id, terminal_statuses, timeout=600):
        """Poll the DB until *pool_id* reaches one of *terminal_statuses*.

        :returns: minion pool ORM object.
        :raises: AssertionError on timeout.
        """
        ctxt = cls._get_db_context()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            pool = db_api.get_minion_pool(ctxt, pool_id)
            if pool and pool.status in terminal_statuses:
                return pool
            time.sleep(1)
        pool = db_api.get_minion_pool(ctxt, pool_id)
        last = pool.status if pool else "not found"
        raise AssertionError(
            "Pool %s did not reach one of %r within %ds (last: %s)"
            % (pool_id, terminal_statuses, timeout, last)
        )

    @classmethod
    def _get_db_context(cls):
        return context.RequestContext(
            user='int-test',
            project_id=cls._harness.keystone.project_id,
            is_admin=True,
        )

    def assertPoolAllocated(self, pool_id):
        """Assert the pool is healthy and still in ALLOCATED status."""
        ctxt = self._get_db_context()
        pool = db_api.get_minion_pool(ctxt, pool_id)
        self.assertIsNotNone(pool, "Pool %s not found" % pool_id)
        self.assertEqual(
            constants.MINION_POOL_STATUS_ALLOCATED,
            pool.status,
            "Pool %s is not ALLOCATED (got %s)" % (pool_id, pool.status),
        )

    def _wait_for_machines_available(self, pool_id, timeout=30):
        """Wait until all the machines of the pool are AVAILABLE.

        :returns: whether they are available within *timeout* seconds.
        """
        ctxt = self._get_db_context()
        deadline = time.monotonic() + timeout
        while True:
            pool = db_api.get_minion_pool(ctxt, pool_id, include_machines=True)
            if pool is None or all(
                m.allocation_status == constants.MINION_MACHINE_STATUS_AVAILABLE
                for m in pool.minion_machines
            ):
                return True

            if time.monotonic() >= deadline:
                return False

            time.sleep(1)

    def assertMachinesAvailable(self, pool_id, timeout=30):
        """Assert all machines in the pool are AVAILABLE and have been used.

        Machines are healthchecked asynchronously after being released, so wait
        up to *timeout* seconds for them to settle before asserting.
        """
        self._wait_for_machines_available(pool_id, timeout)

        ctxt = self._get_db_context()
        pool = db_api.get_minion_pool(ctxt, pool_id, include_machines=True)
        self.assertIsNotNone(pool, "Pool %s not found" % pool_id)
        self.assertTrue(
            pool.minion_machines,
            "Pool %s has no minion machines" % pool_id,
        )
        for machine in pool.minion_machines:
            self.assertEqual(
                constants.MINION_MACHINE_STATUS_AVAILABLE,
                machine.allocation_status,
                "Machine %s in pool %s is not AVAILABLE (got %s)"
                % (machine.id, pool_id, machine.allocation_status),
            )
            self.assertIsNotNone(
                machine.last_used_at,
                "Machine %s in pool %s has no last_used_at; "
                "it may not have been used by the transfer" % (machine.id, pool_id),
            )

    @staticmethod
    def _ignoreExc(func, ignored_exc=Exception):
        """Wrap the given function, ignoring exceptions."""

        def f(*args, **kwargs):
            try:
                return func(*args, **kwargs)
            except ignored_exc as ex:
                LOG.warn("Exception encountered: %s", ex)

        return f

    @classmethod
    def _get_shared_endpoint(cls, platform):
        """Lazily create and cache (once per run) the default endpoint.

        *platform* is constants.PROVIDER_PLATFORM_SOURCE or _DESTINATION.
        Created once for the whole run and reused by test classes. Torn down via
        atexit, not addClassCleanup.

        Tests that mutate endpoint state (e.g.: mapped_regions) must create their own
        endpoint instead of using this one.
        """
        endpoint = _SHARED_ENDPOINTS.get(platform)
        if endpoint is not None:
            return endpoint

        if platform == constants.PROVIDER_PLATFORM_SOURCE:
            endpoint = cls._client.endpoints.create(
                name="shared-test-src",
                endpoint_type=cls._exp_platform,
                description="shared integration source endpoint",
                connection_info=cls._exp_conn_info,
                regions=[],
            )
        else:
            endpoint = cls._client.endpoints.create(
                name="shared-test-dest",
                endpoint_type=cls._imp_platform,
                description="shared integration destination endpoint",
                connection_info=cls._imp_conn_info,
                regions=[],
            )

        atexit.register(
            cls._ignoreExc(lambda: cls._client.endpoints.delete(endpoint.id))
        )
        _SHARED_ENDPOINTS[platform] = endpoint

        return endpoint

    @classmethod
    def _get_shared_pool(cls, platform):
        """Lazily create and cache (once per run) the default pool.

        *platform* is constants.PROVIDER_PLATFORM_SOURCE or _DESTINATION. Bound to the
        shared endpoint for that platform. Torn down via atexit, not addClassCleanup.

        Tests that need different pool sizing, or that exercise the pool mechanism
        disruptively, must create their own dedicated pool instead.
        """
        pool_id = _SHARED_POOL_IDS.get(platform)
        if pool_id is not None:
            return pool_id

        is_dst = platform == constants.PROVIDER_PLATFORM_DESTINATION
        endpoint = cls._get_shared_endpoint(platform)
        pool = cls._create_pool(
            endpoint.id,
            "shared-dst-transfer-pool" if is_dst else "shared-src-transfer-pool",
            skip_allocation=False,
            wait_for_allocation=True,
            platform=platform,
            class_cleanup=False,
        )
        # NOTE: registered after the harness' teardown, so runs before it:
        atexit.register(cls._delete_shared_pool, pool.id)
        _SHARED_POOL_IDS[platform] = pool.id

        return pool.id

    @classmethod
    def _delete_shared_pool(cls, pool_id):
        """Delete a shared pool at exit, failing the test run if it leaked."""
        try:
            cls._safe_delete_pool(pool_id)
        except Exception:
            LOG.exception("Failed to delete the shared minion pool %s.", pool_id)
            cls._harness.report_teardown_error(traceback.format_exc())

    @classmethod
    def _src_minion_pool_supported(cls):
        """Whether the export provider advertises source pool support."""
        available = providers_factory.get_available_providers()
        exp_types = available.get(cls._exp_platform, {}).get("types", [])
        return constants.PROVIDER_TYPE_SOURCE_MINION_POOL in exp_types

    @classmethod
    def _dst_minion_pool_supported(cls):
        """Whether the import provider advertises destination pool support."""
        available = providers_factory.get_available_providers()
        imp_types = available.get(cls._imp_platform, {}).get("types", [])
        return constants.PROVIDER_TYPE_DESTINATION_MINION_POOL in imp_types

    @classmethod
    def _get_src_endpoint(cls):
        return cls._get_shared_endpoint(constants.PROVIDER_PLATFORM_SOURCE)

    @classmethod
    def _get_dst_endpoint(cls):
        return cls._get_shared_endpoint(constants.PROVIDER_PLATFORM_DESTINATION)

    @classmethod
    def _get_src_pool_id(cls):
        return cls._get_shared_pool(constants.PROVIDER_PLATFORM_SOURCE)

    @classmethod
    def _get_dst_pool_id(cls):
        return cls._get_shared_pool(constants.PROVIDER_PLATFORM_DESTINATION)


class ReplicaIntegrationTestBase(CoriolisIntegrationTestBase):
    # Minion pools are used by default if the provider supports them, falling back to
    # temporary workers if not. Tests that specifically exercise the temporary workers
    # (e.g.: transfer-specific tests) must set these to False.
    _CREATE_DST_MINION_POOL = True
    _CREATE_SRC_MINION_POOL = True

    # Whether the OS Morphing phase of a deployment uses the destination pool
    # (when there is one) instead of a temporary OS Morphing minion. Tests without
    # a destination pool always use a temporary minion.
    _USE_MINION_POOL_FOR_OSMORPHING = True
    _SRC_DEVICE_SIZE_MB = 16

    # Extra source_environment entries merged into the default transfer's
    # source_environment.
    _EXTRA_SOURCE_ENVIRONMENT: dict = {}

    @classmethod
    def setUpClass(cls):
        super().setUpClass()

        cls._src_endpoint = cls._get_src_endpoint()
        cls._dst_endpoint = cls._get_dst_endpoint()

        # Create minion pools whenever the provider supports them and the subclass did
        # not opt out, otherwise transfers will use temporary workers.
        cls._dst_pool_id = None
        if cls._CREATE_DST_MINION_POOL and cls._dst_minion_pool_supported():
            cls._dst_pool_id = cls._get_dst_pool_id()

        cls._src_pool_id = None
        if cls._CREATE_SRC_MINION_POOL and cls._src_minion_pool_supported():
            cls._src_pool_id = cls._get_src_pool_id()

    def setUp(self):
        super().setUp()

        self._instance_name, extra_source_env = self._exp_provider.get_test_instance(
            size_mb=self._SRC_DEVICE_SIZE_MB,
        )
        self.addCleanup(self._exp_provider.delete_test_instance, self._instance_name)

        self._transfer = self._create_transfer(
            self._src_endpoint.id,
            self._dst_endpoint.id,
            instances=[self._instance_name],
            destination_minion_pool_id=self._dst_pool_id,
            origin_minion_pool_id=self._src_pool_id,
            source_environment={
                **extra_source_env,
                **self._exp_env_options,
                **self._EXTRA_SOURCE_ENVIRONMENT,
            },
        )
        # Safety-net cleanup for destination devices allocated by the provider.
        # Must be registered after the transfer, so it runs (LIFO) before the
        # transfer delete, while the volumes_info is still in the DB.
        self.addCleanup(self._cleanup_provider_dst_devices, self._transfer.id)

        # mock a few commands that are going to be ran through ssh; they won't
        # pass anyway.
        bkup = "coriolis.providers.backup_writers.HTTPBackupWriterBootstrapper"
        for prop in [
            "coriolis.providers.backup_writers._disable_lvm2_lvmetad",
            f"{bkup}._add_firewalld_port",
        ]:
            mocker = mock.patch(prop)
            mocker.start()
            self.addCleanup(mocker.stop)

    @property
    def _src_device(self):
        """Local loop device path backing the source instance, if any."""
        return self._exp_provider.get_test_instance_device(self._instance_name)

    @property
    def _dst_device(self):
        """First destination dev path from the transfer's volumes_info."""
        ctxt = self._get_db_context()

        transfer = db_api.get_transfer(ctxt, self._transfer.id, include_task_info=True)
        info = transfer.get("info", {}).get(self._instance_name, {})
        for vol in info.get("volumes_info", []):
            # NOTE: the in-tree test provider's "volume_dev" is the path inside
            # the minion the disk was last attached to:
            device = vol.get("host_device") or vol.get("volume_dev")
            if device:
                return device

        return None

    @property
    def _transfer_disk_ids(self):
        """The "disk_id" of every disk in the transfer's volumes_info."""
        ctxt = self._get_db_context()

        transfer = db_api.get_transfer(ctxt, self._transfer.id, include_task_info=True)
        info = transfer.get("info", {}).get(self._instance_name, {})
        return [
            vol["disk_id"] for vol in info.get("volumes_info", []) if vol.get("disk_id")
        ]

    def _cleanup_provider_dst_devices(self, transfer_id):
        """Remove any devices the provider allocated for this transfer."""
        ctxt = self._get_db_context()

        try:
            executions = db_api.get_transfer_tasks_executions(
                ctxt,
                transfer_id,
                sort_keys=["number"],
                sort_dirs=["desc"],
                limit=1,
            )
            if executions:
                self._cleanup_execution(transfer_id, executions[0].id)
        except Exception as ex:
            LOG.warn("Could not cancel execution during cleanup. Ex: %s", ex)

        try:
            deletion = self._client.transfers.delete_disks(transfer_id)
            self.wait_for_execution(deletion.id, timeout=60)
        except Exception as ex:
            LOG.warn("Could not clean up provider dest devices. Ex: %s", ex)

    def _execute_and_wait(self, transfer_id, timeout=600):
        """Trigger one execution of *transfer_id* and wait for completion."""
        execution = self._client.transfer_executions.create(
            transfer_id, shutdown_instances=False
        )
        self.assertExecutionCompleted(execution.id, timeout=timeout)

    def _execute_and_spy_on_writer(self, transfer_id):
        """Execute *transfer_id*, recording what the HTTP backup writer did.

        Returns a ``(checksummed_disk_ids, bytes_written)`` tuple.
        """
        checksummed_disks = []
        written = []
        writer_cls = backup_writers.HTTPBackupWriterImpl
        original_get_disk_checksum = writer_cls.get_disk_checksum
        original_write = writer_cls.write

        def _record_get_disk_checksum(writer, *args, **kwargs):
            checksummed_disks.append(writer._disk_id)
            return original_get_disk_checksum(writer, *args, **kwargs)

        def _record_write(writer, data, encoding=None, uncompressed_size=None):
            written.append(uncompressed_size or len(data))
            return original_write(writer, data, encoding, uncompressed_size)

        with (
            mock.patch.object(
                writer_cls, "get_disk_checksum", _record_get_disk_checksum
            ),
            mock.patch.object(writer_cls, "write", _record_write),
        ):
            self._execute_and_wait(transfer_id)

        return checksummed_disks, sum(written)

    def _get_dst_pool_machines(self):
        """Return the machines of the destination minion pool."""
        pool = db_api.get_minion_pool(
            self._get_db_context(), self._dst_pool_id, include_machines=True
        )

        return pool.minion_machines

    def _block_replication(self, transfer):
        """Block the replication of the disks of the transfer's first instance
        until released.

        :returns: tuple of events: one set once the replication was reached,
            the other one to set to release it.
        """
        reached, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        instance_name = transfer.instances[0]
        provider_class = self._harness.exp_provider_class
        original = provider_class.replicate_disks

        def _replicate_disks(provider, ctxt, conn_info, src_env, instance, *args):
            if instance == instance_name:
                reached.set()
                self.assertTrue(release.wait(timeout=600))

            return original(provider, ctxt, conn_info, src_env, instance, *args)

        self._patch_method(provider_class, "replicate_disks", _replicate_disks)

        return reached, release

    def _start_executions(self, transfer_ids):
        """Start one execution per transfer id without waiting on any."""
        return [
            self._client.transfer_executions.create(
                transfer_id, shutdown_instances=False
            )
            for transfer_id in transfer_ids
        ]

    def _execute_concurrently_and_wait(self, transfer_ids, timeout=600):
        """Start one execution per transfer id before waiting on any."""
        for execution in self._start_executions(transfer_ids):
            self.assertExecutionCompleted(
                execution.id, timeout=timeout, check_pools=False
            )

        self._assertMinionPoolsHealthy()

    def _execute_transfer_and_deployment(self, deployment_kwargs=None):
        deployment_kwargs = dict(deployment_kwargs or {})

        self._execute_and_wait(self._transfer.id)

        # Reuse the transfer's destination pool for the OS Morphing phase too, unless
        # the test class opts out. Callers that need a specific OS Morphing pool can
        # pass their own mapping to override this.
        if (
            self._USE_MINION_POOL_FOR_OSMORPHING
            and self._dst_pool_id
            and "instance_osmorphing_minion_pool_mappings" not in deployment_kwargs
        ):
            deployment_kwargs["instance_osmorphing_minion_pool_mappings"] = {
                self._instance_name: self._dst_pool_id,
            }

        deployment = self._client.deployments.create_from_transfer(
            self._transfer.id,
            skip_os_morphing=False,
            **deployment_kwargs,
        )
        self.addCleanup(self._cleanup_deployment, deployment.id, deployment.instances)
        self.assertDeploymentCompleted(deployment.id)

    def _cleanup_execution(self, transfer_id, execution_id):
        """Cancel a running execution if needed, then delete it.

        Cancels the transfer execution if it has not yet reached a terminal
        state, waits up to 60s for it to finish, then deletes it.

        This avoids the 400 HTTP "cannot delete a RUNNING execution" error that
        occurs when an execution is still in-flight at cleanup time, which can
        happen with slow providers when a test fails or times out before the
        execution completes.
        """
        ctxt = self._get_db_context()
        try:
            execution = db_api.get_tasks_execution(ctxt, execution_id)
        except exception.NotFound:
            LOG.info("Task execution '%s' not found. Skip cleanup.", execution_id)
            return

        if execution.status not in constants.FINALIZED_EXECUTION_STATUSES:
            self._client.transfer_executions.cancel(transfer_id, execution_id)
            try:
                self.wait_for_execution(execution_id, timeout=60)
            except AssertionError:
                LOG.warning(
                    "Execution '%s' did not cancel in time, forcing it.", execution_id
                )
                self._client.transfer_executions.cancel(
                    transfer_id, execution_id, force=True
                )
                self.wait_for_execution(execution_id, timeout=60)

        self._client.transfer_executions.delete(transfer_id, execution_id)
        self._wait_for_pools_released()

    def _wait_for_pools_released(self, timeout=120):
        """Wait for the pool machines used by this test to become AVAILABLE again.

        The pools are shared across tests, so a machine left allocated to a cancelled
        execution or deployment would make the following tests fail with pool
        exhaustion. Failing here instead attributes the problem to the test that
        caused it.
        """
        for pool_id in (self._dst_pool_id, self._src_pool_id):
            if pool_id and not self._wait_for_machines_available(pool_id, timeout):
                self.fail(
                    "Minion machines of pool %s were not released within %ds after "
                    "cleanup; they would break the next tests using it."
                    % (pool_id, timeout)
                )

    def wait_for_execution(self, execution_id, timeout=600, desired_statuses=None):
        """Block until *execution_id* reaches a terminal state.

        Polls the DB directly and yields on each iteration so in-process
        services can make progress.

        Returns the finalised TasksExecution ORM object.
        Raises ``AssertionError`` on timeout.
        """
        if not desired_statuses:
            desired_statuses = constants.FINALIZED_EXECUTION_STATUSES

        ctxt = self._get_db_context()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            execution = db_api.get_tasks_execution(ctxt, execution_id)
            if execution.status in desired_statuses:
                return execution
            time.sleep(1)
        self.fail(
            "Execution %s did not reach one of the states %r within %ds "
            "(last status: %s)"
            % (execution_id, desired_statuses, timeout, execution.status)
        )

    def _assertMinionPoolsHealthy(self):
        """Assert that any pool(s) used by this test are still usable.

        No-op for pools that weren't created (e.g.: provider doesn't support them, or
        the subclass opted out via _CREATE_DST_MINION_POOL / _CREATE_SRC_MINION_POOL).
        """
        if self._dst_pool_id:
            self.assertPoolAllocated(self._dst_pool_id)
            self.assertMachinesAvailable(self._dst_pool_id)

        if self._src_pool_id:
            self.assertPoolAllocated(self._src_pool_id)
            self.assertMachinesAvailable(self._src_pool_id)

    def assertExecutionCompleted(self, execution_id, timeout=600, check_pools=True):
        """Assert that *execution_id* completes successfully.

        :param check_pools: also assert that the minion pools are healthy. Callers
            waiting on several concurrent executions should disable this and call
            _assertMinionPoolsHealthy() once all of them completed, since machines
            of running executions are still in use.
        """
        execution = self.wait_for_execution(execution_id, timeout=timeout)
        self.assertEqual(
            constants.EXECUTION_STATUS_COMPLETED,
            execution.status,
            "Execution %s ended with status %s; task details: %s"
            % (
                execution_id,
                execution.status,
                [
                    (t.task_type, t.status, t.exception_details)
                    for t in execution.tasks
                    if t.status
                    not in (
                        constants.TASK_STATUS_COMPLETED,
                        constants.TASK_STATUS_CANCELED,
                    )
                ],
            ),
        )

        if check_pools:
            self._assertMinionPoolsHealthy()

    def assertExecutionErrored(self, execution_id, timeout=600):
        """Assert that *execution_id* ends in an error state."""
        execution = self.wait_for_execution(execution_id, timeout=timeout)
        self.assertIn(
            execution.status,
            [
                constants.EXECUTION_STATUS_ERROR,
                constants.EXECUTION_STATUS_DEADLOCKED,
                constants.EXECUTION_STATUS_ERROR_ALLOCATING_MINIONS,
            ],
            "Expected an error status for execution %s, got %s"
            % (execution_id, execution.status),
        )

    def _cleanup_deployment(self, deployment_id, instances=None):
        """Cancel a running deployment if needed, then delete it.

        Cancels the deployment if it has not yet reached a terminal state,
        waits up to 60s for it to finish, then deletes it.

        This avoids the 400 HTTP "cannot delete a RUNNING deployment" error
        that occurs when a deployment is still in-flight at cleanup time, which
        can happen with slow providers when a test fails or times out before
        the deployment completes.

        Calls ``_imp_provider.delete_deployed_instance`` for every deployment
        instance, so that finalized VMs at the destination are destroyed.

        *instances* is a fallback instance name list, used when the test has
        already deleted the deployment (e.g. to exercise the delete API)
        before this cleanup runs; callers should pass the instance list
        captured right after deployment creation so destination VMs still
        get cleaned up even though the deployment record is gone.
        """
        ctxt = self._get_db_context()
        deployment = db_api.get_deployment(ctxt, deployment_id)
        if deployment is None:
            LOG.info(
                "Deployment '%s' not found; using instances captured at "
                "registration time for VM cleanup.",
                deployment_id,
            )
            instances = list(instances or [])
        else:
            instances = list(deployment.instances or instances or [])

            if deployment.last_execution_status in (
                constants.ACTIVE_EXECUTION_STATUSES
            ):
                self._client.deployments.cancel(deployment_id)
                try:
                    self.wait_for_deployment(deployment_id, timeout=60)
                except AssertionError:
                    LOG.warning(
                        "Deployment '%s' did not cancel in time, forcing it.",
                        deployment_id,
                    )
                    self._client.deployments.cancel(deployment_id, force=True)
                    self.wait_for_deployment(deployment_id, timeout=60)

            self._client.deployments.delete(deployment_id)

        for instance_name in instances:
            try:
                self._imp_provider.delete_deployed_instance(
                    self._imp_conn_info, instance_name
                )
            except Exception as ex:
                LOG.warning(
                    "Could not clean up deployed instance '%s': %s", instance_name, ex
                )

        self._wait_for_pools_released()

    def wait_for_deployment(self, deployment_id, timeout=600, desired_statuses=None):
        """Block until *deployment_id* reaches any terminal state.

        Returns the finalised deployment ORM object.
        Raises ``AssertionError`` on timeout.
        """
        if not desired_statuses:
            desired_statuses = constants.FINALIZED_EXECUTION_STATUSES

        ctxt = self._get_db_context()
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            deployment = db_api.get_deployment(ctxt, deployment_id)
            if deployment.last_execution_status in desired_statuses:
                return deployment
            time.sleep(1)
        self.fail(
            "Deployment %s did not reach one of the states %r within %ds "
            "(last status: %s)"
            % (
                deployment_id,
                desired_statuses,
                timeout,
                deployment.last_execution_status,
            )
        )

    def assertDeploymentCompleted(self, deployment_id, timeout=600):
        """Assert that *deployment_id* finishes with a completed status."""
        deployment = self.wait_for_deployment(deployment_id, timeout=timeout)
        self.assertEqual(
            constants.EXECUTION_STATUS_COMPLETED,
            deployment.last_execution_status,
            "Deployment %s ended with status %s"
            % (deployment_id, deployment.last_execution_status),
        )
        self._assertMinionPoolsHealthy()

    def assertDeploymentErrored(self, deployment_id, timeout=600):
        """Assert that *deployment_id* ends in an error state."""
        deployment = self.wait_for_deployment(deployment_id, timeout=timeout)
        self.assertIn(
            deployment.last_execution_status,
            [
                constants.EXECUTION_STATUS_ERROR,
                constants.EXECUTION_STATUS_DEADLOCKED,
                constants.EXECUTION_STATUS_ERROR_ALLOCATING_MINIONS,
            ],
            "Expected an error status for deployment %s, got %s"
            % (deployment_id, deployment.last_execution_status),
        )

    def _patch_add_delay(self, obj, method_name):
        _orig = getattr(obj, method_name)

        def _slow_call(*args, **kwargs):
            time.sleep(10)
            return _orig(*args, **kwargs)

        self._execute_and_wait(self._transfer.id)

        patcher = mock.patch.object(
            obj,
            method_name,
            side_effect=_slow_call,
            autospec=True,
        )
        patcher.start()
        self.addCleanup(patcher.stop)


class SourceMinionPoolTestBase(CoriolisIntegrationTestBase):
    """Base class for source minion pool integration tests.

    Skips the entire test class when the export provider does not advertise
    ``PROVIDER_TYPE_SOURCE_MINION_POOL`` support. Use for tests that *need*
    source pools (a hard skip, rather than the silent fallback to temporary
    workers that ReplicaIntegrationTestBase's opt-in pool usage gives you).
    """

    @classmethod
    def setUpClass(cls):
        # Check before super(), so that ReplicaIntegrationTestBase.setUpClass
        # does not attempt pool creation against a provider that doesn't
        # support it.
        h = harness._IntegrationHarness.get()
        available = providers_factory.get_available_providers()
        exp_types = available.get(h.exp_provider_platform, {}).get("types", [])
        if constants.PROVIDER_TYPE_SOURCE_MINION_POOL not in exp_types:
            raise unittest.SkipTest(
                "Export provider '%s' does not support minion pools"
                % h.exp_provider_platform
            )

        super().setUpClass()


class DestinationMinionPoolTestBase(CoriolisIntegrationTestBase):
    """Base class for minion pool integration tests.

    Skips the entire test class when the import provider does not advertise
    ``PROVIDER_TYPE_DESTINATION_MINION_POOL`` support. Use for tests that *need*
    destination pools (a hard skip, rather than the silent fallback to
    temporary workers that ReplicaIntegrationTestBase's opt-in pool usage gives you).
    """

    @classmethod
    def setUpClass(cls):
        # Check before super(), so that ReplicaIntegrationTestBase.setUpClass
        # does not attempt pool creation against a provider that doesn't
        # support it.
        h = harness._IntegrationHarness.get()
        available = providers_factory.get_available_providers()
        imp_types = available.get(h.imp_provider_platform, {}).get("types", [])
        if constants.PROVIDER_TYPE_DESTINATION_MINION_POOL not in imp_types:
            raise unittest.SkipTest(
                "Import provider '%s' does not support minion pools"
                % h.imp_provider_platform
            )

        super().setUpClass()


class AnyMinionPoolMixin:
    """Skips the test class if neither the source nor the destination has minion pools.

    For tests that use minion pools on each side that supports them. Must come before
    ReplicaIntegrationTestBase in the bases list.
    """

    @classmethod
    def setUpClass(cls):
        super().setUpClass()

        if not (cls._dst_pool_id or cls._src_pool_id):
            raise unittest.SkipTest(
                "Neither the source nor the destination provider supports minion pools"
            )


class DedicatedMinionPoolsMixin:
    """Gives a ReplicaIntegrationTestBase subclass its own pool(s).

    For tests that are disruptive to the pool or need a sizing other than the
    shared pool's configurations. Must come before the test base in the bases list.
    """

    # Overridable params for the dedicated pool(s) created by _create_dedicated_pool,
    # e.g.: to exercise pool machine power-cycling via small idle time and the
    # "poweroff" strategy.
    _POOL_MINIMUM_MINIONS = _DEFAULT_POOL_MINIMUM_MINIONS
    _POOL_MAXIMUM_MINIONS = _DEFAULT_POOL_MAXIMUM_MINIONS
    _POOL_MINION_MAX_IDLE_TIME = _DEFAULT_POOL_MINION_MAX_IDLE_TIME
    _POOL_MINION_RETENTION_STRATEGY = _DEFAULT_POOL_MINION_RETENTION_STRATEGY

    @classmethod
    def _create_dedicated_pool(cls, platform):
        """Create a class-scoped pool on the class's endpoint of *platform*.

        Sized per the _POOL_* configurations.
        """
        is_dst = platform == constants.PROVIDER_PLATFORM_DESTINATION
        endpoint = cls._get_shared_endpoint(platform)
        pool = cls._create_pool(
            endpoint.id,
            "dst-transfer-pool" if is_dst else "src-transfer-pool",
            skip_allocation=False,
            wait_for_allocation=True,
            platform=platform,
            minimum_minions=cls._POOL_MINIMUM_MINIONS,
            maximum_minions=cls._POOL_MAXIMUM_MINIONS,
            minion_max_idle_time=cls._POOL_MINION_MAX_IDLE_TIME,
            minion_retention_strategy=cls._POOL_MINION_RETENTION_STRATEGY,
        )
        return pool.id

    @classmethod
    def _get_src_pool_id(cls):
        return cls._create_dedicated_pool(constants.PROVIDER_PLATFORM_SOURCE)

    @classmethod
    def _get_dst_pool_id(cls):
        return cls._create_dedicated_pool(constants.PROVIDER_PLATFORM_DESTINATION)
