# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
Integration test for failure handling and cleanup.

Tests two symmetrical error-path scenarios:

- deploy_replica_target_resources is delayed then raises -> source task
  completes first (creating real source resources) -> execution errors ->
  source cleanup (DELETE_TRANSFER_SOURCE_RESOURCES) must run,
  source_resources zeroed out.

- deploy_replica_source_resources is delayed then raises -> target task
  completes first (creating real target resources) -> execution errors ->
  destination cleanup (DELETE_TRANSFER_TARGET_RESOURCES) must run,
  target_resources zeroed out.

Must be run as root; requires losetup support (loop devices).
"""

import threading
import time
from unittest import mock

import ddt

from coriolis import constants
from coriolis.db import api as db_api
from coriolis.tests.integration import base
from coriolis.worker.rpc import client as rpc_worker_client


class TransferFailureIntegrationTest(base.ReplicaIntegrationTestBase):
    """Error path and resource cleanup."""

    # Patches deploy_replica_{target,source}_resources, which are not used for
    # pool-backed transfers.
    _CREATE_DST_MINION_POOL = False
    _CREATE_SRC_MINION_POOL = False

    def _assertResourcesCleaned(self, execution_id, task_type, resource_key):
        ctxt = self._get_db_context()
        execution = db_api.get_tasks_execution(ctxt, execution_id)

        cleanup_task = next(
            (t for t in execution.tasks if t.task_type == task_type),
            None,
        )
        self.assertIsNotNone(
            cleanup_task,
            "%s task not found in execution %s" % (task_type, execution_id),
        )

        self.assertIn(
            cleanup_task.status,
            constants.CLEANUP_TASK_TRIGGER_STATUSES,
            "%s task did not complete (status: %s); %s may have leaked"
            % (task_type, cleanup_task.status, resource_key),
        )

        action = db_api.get_action(ctxt, execution.action_id, include_task_info=True)
        for instance in execution.action.instances:
            self.assertIsNone(
                action.info.get(instance, {}).get(resource_key),
                "%s not cleared for instance '%s' after cleanup task completed"
                % (resource_key, instance),
            )

    def assertSourceResourcesCleaned(self, execution_id):
        self._assertResourcesCleaned(
            execution_id,
            constants.TASK_TYPE_DELETE_TRANSFER_SOURCE_RESOURCES,
            "source_resources",
        )

    def assertTargetResourcesCleaned(self, execution_id):
        self._assertResourcesCleaned(
            execution_id,
            constants.TASK_TYPE_DELETE_TRANSFER_TARGET_RESOURCES,
            "target_resources",
        )

    def test_source_resources_cleaned_on_target_failure(self):
        """Source cleanup runs when target resource deployment fails.

        deploy_replica_target_resources is delayed so that
        deploy_replica_source_resources has time to finish (creating real
        source resources) before the target task eventually raises. The
        conductor must schedule DELETE_TRANSFER_SOURCE_RESOURCES and zero out
        source_resources in the action info.
        """
        injected_error = Exception("injected target resource failure")

        def _slow_then_fail(self_provider, *args, **kwargs):
            time.sleep(15)
            raise injected_error

        with mock.patch.object(
            self._harness.imp_provider_class,
            "deploy_replica_target_resources",
            _slow_then_fail,
        ):
            execution = self._client.transfer_executions.create(
                self._transfer.id, shutdown_instances=False
            )
            self.assertExecutionErrored(execution.id)

        self.assertSourceResourcesCleaned(execution.id)

    def test_target_resources_cleaned_on_source_failure(self):
        """Target cleanup runs when source resource deployment fails.

        deploy_replica_source_resources is delayed so that
        deploy_replica_target_resources has time to finish (creating real
        target resources) before the source task eventually raises. The
        conductor must schedule DELETE_TRANSFER_TARGET_RESOURCES and zero out
        target_resources in the action info.
        """
        injected_error = Exception("injected source resource failure")

        def _slow_then_fail(self_provider, *args, **kwargs):
            time.sleep(15)
            raise injected_error

        with mock.patch.object(
            self._harness.exp_provider_class,
            "deploy_replica_source_resources",
            _slow_then_fail,
        ):
            execution = self._client.transfer_executions.create(
                self._transfer.id, shutdown_instances=False
            )
            self.assertExecutionErrored(execution.id)

        self.assertTargetResourcesCleaned(execution.id)


@ddt.ddt
class LateWorkerCleanupTest(base.ReplicaIntegrationTestBase):
    """Cleanup of workers deployed after their execution was finalized."""

    # Patches deploy_replica_{target,source}_resources, which are not used for
    # pool-backed transfers.
    _CREATE_DST_MINION_POOL = False
    _CREATE_SRC_MINION_POOL = False

    def _patch_provider_method(self, provider_class, method_name, new):
        patcher = mock.patch.object(provider_class, method_name, new)
        patcher.start()
        self.addCleanup(patcher.stop)

    def _block_worker_deployment(self, provider_class, side, release):
        """Blocks the deployment of workers until released.

        :returns: the event set once the deployment started, along with the lists
            of resources of the deployed and deleted workers.
        """
        deploy_method = "deploy_replica_%s_resources" % side
        delete_method = "delete_replica_%s_resources" % side
        original_deploy = getattr(provider_class, deploy_method)
        original_delete = getattr(provider_class, delete_method)
        started, deployed, deleted = threading.Event(), [], []

        def _deploy(provider, *args, **kwargs):
            started.set()
            release.wait(timeout=120)
            result = original_deploy(provider, *args, **kwargs)
            deployed.append(result["migr_resources"])
            return result

        def _delete(provider, ctxt, connection_info, environment, resources):
            original_delete(provider, ctxt, connection_info, environment, resources)
            deleted.append(resources)

        self._patch_provider_method(provider_class, deploy_method, _deploy)
        self._patch_provider_method(provider_class, delete_method, _delete)
        return started, deployed, deleted

    @ddt.data(True, False)
    def test_workers_of_cancelled_tasks_still_running_deleted(self, force):
        """Neither force-cancelled tasks nor the ones which could not be cancelled
        stop running. The execution gets finalized regardless, so the workers they
        go on to deploy must be deleted without it.
        """
        if not force:
            patcher = mock.patch.object(
                rpc_worker_client.WorkerClient,
                "cancel_task",
                side_effect=Exception("Injected cancellation failure"),
            )
            patcher.start()
            self.addCleanup(patcher.stop)

        release = threading.Event()
        self.addCleanup(release.set)
        workers = [
            self._block_worker_deployment(
                self._harness.exp_provider_class, "source", release
            ),
            self._block_worker_deployment(
                self._harness.imp_provider_class, "target", release
            ),
        ]

        execution = self._client.transfer_executions.create(
            self._transfer.id, shutdown_instances=False
        )
        self.addCleanup(self._cleanup_execution, self._transfer.id, execution.id)
        for started, _, _ in workers:
            self.assertTrue(started.wait(timeout=300))

        self._client.transfer_executions.cancel(
            self._transfer.id, execution.id, force=force
        )
        execution = self.wait_for_execution(execution.id)
        self.assertEqual(constants.EXECUTION_STATUS_CANCELED, execution.status)
        release.set()

        deadline = time.monotonic() + 120
        while time.monotonic() < deadline and not all(w[2] for w in workers):
            time.sleep(1)

        for _, deployed, deleted in workers:
            self.assertEqual(1, len(deployed))
            self.assertEqual(deployed, deleted)


class MinionPoolAllocationFailureTest(
    base.DedicatedMinionPoolsMixin,
    base.DestinationMinionPoolTestBase,
    base.ReplicaIntegrationTestBase,
):
    """Transfer minion pool allocation failure tests.

    Deliberately breaks its pool's only machine, so it needs a dedicated pool
    rather than the shared one.
    """

    _CREATE_SRC_MINION_POOL = False

    def test_transfer_minion_allocation_failure_cleans_up(self):
        """Transfer minion pool allocation fail test.

        Steps:
        1. healthcheck_minion on the pool's pre-existing machine fails.
        2. The healthcheck decider falls back to deallocate + recreate;
           create_minion fails too, so the recreation attempt is exhausted.
        3. Allocation for the transfer execution fails and the execution
           errors out.
        4. The machine that failed both attempts is cleaned up, rather than
           left dangling in a broken intermediate status. The pool itself
           stays ALLOCATED and usable.
        """
        injected_error = Exception("injected minion failure")

        with (
            mock.patch.object(
                self._harness.imp_provider_class,
                "healthcheck_minion",
                side_effect=injected_error,
            ) as mock_healthcheck,
            mock.patch.object(
                self._harness.imp_provider_class,
                "create_minion",
                side_effect=injected_error,
            ) as mock_create,
        ):
            execution = self._client.transfer_executions.create(
                self._transfer.id, shutdown_instances=False
            )
            self.assertExecutionErrored(execution.id)

        mock_healthcheck.assert_called()
        mock_create.assert_called()

        # The pool itself stays usable.
        self.assertPoolAllocated(self._dst_pool_id)

        # Its only machine failed both the healthcheck and the recreation
        # attempt. ending up as UNINITIALIZED. It then gets deleted, rather
        # than left dangling in a broken intermediate status.
        ctxt = self._get_db_context()
        pool = db_api.get_minion_pool(ctxt, self._dst_pool_id, include_machines=True)
        self.assertEqual(
            [],
            pool.minion_machines,
            "Minion machine(s) left in an inconsistent state after "
            "allocation failure: %s"
            % [(m.id, m.allocation_status) for m in pool.minion_machines],
        )


class MinionDiskAttachmentFailureTest(
    base.DedicatedMinionPoolsMixin,
    base.DestinationMinionPoolTestBase,
    base.ReplicaIntegrationTestBase,
):
    """Disks of minion attachments which fail once the disks got attached.

    The tasks detaching the disks only run once their attachment completed, so
    the failing attachments must detach them. Breaks its pool's disk attachments,
    so it needs a dedicated pool rather than the shared one.
    """

    _CREATE_SRC_MINION_POOL = False

    def _fail_attachments(self):
        """Make the import provider fail to attach disks to minions once it
        attached them.

        :returns: list of the volumes of the failed attachments.
        """
        provider_class = self._harness.imp_provider_class
        original = provider_class.attach_volumes_to_minion
        failed = []

        def _attach(provider, *args):
            res = original(provider, *args)
            failed.append(res["volumes_info"])
            raise Exception("Injected minion disk attachment failure")

        patcher = mock.patch.object(provider_class, "attach_volumes_to_minion", _attach)
        patcher.start()
        self.addCleanup(patcher.stop)

        return failed

    def test_failed_transfer_attachment_detached(self):
        failed = self._fail_attachments()

        execution = self._client.transfer_executions.create(
            self._transfer.id, shutdown_instances=False
        )
        self.assertExecutionErrored(execution.id)

        self.assertEqual(1, len(failed))
        self.assertEqual([], self._get_pool_leaks(self._dst_pool_id))

    def test_failed_osmorphing_attachment_detached(self):
        self._execute_and_wait(self._transfer.id)
        failed = self._fail_attachments()

        deployment = self._client.deployments.create_from_transfer(
            self._transfer.id,
            skip_os_morphing=False,
            instance_osmorphing_minion_pool_mappings={
                self._instance_name: self._dst_pool_id,
            },
        )
        self.addCleanup(self._cleanup_deployment, deployment.id, deployment.instances)
        self.assertDeploymentErrored(deployment.id)

        self.assertEqual(1, len(failed))
        self.assertEqual([], self._get_pool_leaks(self._dst_pool_id))
