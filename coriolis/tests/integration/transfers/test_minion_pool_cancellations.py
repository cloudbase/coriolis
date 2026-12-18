# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
Integration tests for the minions of cancelled transfer executions.

Neither minion allocations nor the tasks of force-cancelled executions can be
stopped, so they may still run once their executions got cancelled. These
tests check that they neither take minions away from the executions which
followed, nor leave disks attached to the minions.

Must be run as root; requires losetup support (loop devices).
"""

import threading

from coriolis import constants
from coriolis.conductor.rpc import client as rpc_conductor_client
from coriolis.db import api as db_api
from coriolis.tests.integration import base


class SingleMinionPoolTestMixin:
    """Tests starting from a pool with a single available minion.

    Must come before the test base in the bases list.
    """

    _POOL_MAXIMUM_MINIONS = 2
    _POOL_MINION_MAX_IDLE_TIME = 1

    def setUp(self):
        super().setUp()
        # start from the pool's single pre-existing minion:
        self._client.minion_pools.refresh_minion_pool(self._dst_pool_id)
        self._wait_for(
            lambda: (
                [m.allocation_status for m in self._get_dst_pool_machines()]
                == [constants.MINION_MACHINE_STATUS_AVAILABLE]
            ),
            message="the pool being downscaled to a single available minion",
        )
        self._existing_machine = self._get_dst_pool_machines()[0]

    def _block_first_healthcheck(self, error=None):
        """Block the next minion healthcheck until released, optionally failing it.

        :returns: tuple of an event set once the healthcheck was reached, and
            one to set to release it.
        """
        reached, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        provider_class = self._harness.imp_provider_class
        original = provider_class.healthcheck_minion
        calls = []

        def _healthcheck(provider, *args):
            calls.append(args)
            if len(calls) == 1:
                reached.set()
                self.assertTrue(release.wait(timeout=600))
                if error:
                    raise error

            return original(provider, *args)

        self._patch_method(provider_class, "healthcheck_minion", _healthcheck)

        return reached, release

    def _get_machines_by_id(self):
        return {m.id: m for m in self._get_dst_pool_machines()}


class RestartedExecutionMinionsTest(
    SingleMinionPoolTestMixin,
    base.DedicatedMinionPoolsMixin,
    base.DestinationMinionPoolTestBase,
    base.ReplicaIntegrationTestBase,
):
    """Minions of transfers executed again after being cancelled while awaiting
    them, whose allocation for the cancelled execution keeps going meanwhile.
    """

    # NOTE: only the destination minions are tested, the source ones being
    # temporary workers:
    _CREATE_SRC_MINION_POOL = False

    def _get_used_machine_id(self):
        transfer = db_api.get_transfer(
            self._get_db_context(), self._transfer.id, include_task_info=True
        )

        return transfer.info[self._instance_name]["destination_minion_machine_id"]

    def _block_first_minion_creation(self, later_error=None):
        """Block the next minion creation until released.

        :param later_error: error which the later minion creations fail with.
        :returns: tuple of an event set once the creation was reached, and one
            to set to release it.
        """
        reached, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        provider_class = self._harness.imp_provider_class
        original = provider_class.create_minion
        calls = []

        def _create_minion(provider, *args):
            calls.append(args)
            if len(calls) == 1:
                reached.set()
                self.assertTrue(release.wait(timeout=600))
            elif later_error:
                raise later_error

            return original(provider, *args)

        self._patch_method(provider_class, "create_minion", _create_minion)

        return reached, release

    def _restart_while_awaiting_minions(self, healthcheck_error=None):
        """Cancel the transfer's execution while the pool's minion gets
        healthchecked for it, then execute the transfer again, which gets a new
        minion created for it.

        :param healthcheck_error: error which the healthcheck fails with once
            released, as well as the redeployment of the minion which follows.
        :returns: tuple of the new execution, and the events to set to release
            the healthcheck and the new minion's creation.
        """
        healthchecking, release_healthcheck = self._block_first_healthcheck(
            error=healthcheck_error
        )
        creating, release_creation = self._block_first_minion_creation(
            later_error=healthcheck_error
        )
        cancelled = self._start_executions([self._transfer.id])[0]
        self.assertTrue(healthchecking.wait(timeout=300))
        self._client.transfer_executions.cancel(self._transfer.id, cancelled.id)
        self.assertEqual(
            constants.EXECUTION_STATUS_CANCELED,
            self.wait_for_execution(cancelled.id).status,
        )

        execution = self._start_executions([self._transfer.id])[0]
        self.assertTrue(creating.wait(timeout=300))

        return execution, release_healthcheck, release_creation

    def test_restarted_execution_keeps_its_own_minion(self):
        execution, release_healthcheck, release_creation = (
            self._restart_while_awaiting_minions()
        )
        replicating, release_replication = self._block_replication(self._transfer)

        # the cancelled execution's allocation is refused, releasing its minion:
        release_healthcheck.set()
        self._wait_for(
            lambda: (
                not self._get_machines_by_id()[
                    self._existing_machine.id
                ].allocated_action
            ),
            timeout=90,
            message="the minion allocated for the cancelled execution being released",
        )

        release_creation.set()
        self.assertTrue(replicating.wait(timeout=300))
        machine_id = self._get_used_machine_id()
        self.assertNotEqual(self._existing_machine.id, machine_id)
        self.assertEqual(
            self._transfer.id,
            self._get_machines_by_id()[machine_id].allocated_action,
        )

        release_replication.set()
        self.assertExecutionCompleted(execution.id)

    def test_restarted_execution_not_failed_by_cancelled_one(self):
        reports = []
        client_class = rpc_conductor_client.ConductorClient
        original = client_class.report_transfer_minions_allocation_error

        def _report(client, ctxt, *args, **kwargs):
            try:
                return original(client, ctxt, *args, **kwargs)
            finally:
                reports.append(args)

        self._patch_method(
            client_class, "report_transfer_minions_allocation_error", _report
        )
        # the cancelled execution's allocation fails, as the pool's minion fails
        # both its healthcheck and its redeployment:
        execution, release_healthcheck, release_creation = (
            self._restart_while_awaiting_minions(
                healthcheck_error=Exception("Injected minion failure")
            )
        )

        release_healthcheck.set()
        self._wait_for(
            lambda: reports,
            timeout=90,
            message="the allocation failure of the cancelled execution being reported",
        )
        self.assertEqual(
            constants.EXECUTION_STATUS_AWAITING_MINION_ALLOCATIONS,
            self._client.transfer_executions.get(
                self._transfer.id, execution.id
            ).status,
        )

        release_creation.set()
        self.assertExecutionCompleted(execution.id)


class GivenUpAttachmentTest(
    base.DedicatedMinionPoolsMixin,
    base.DestinationMinionPoolTestBase,
    base.ReplicaIntegrationTestBase,
):
    """Disks attached by tasks which complete after being force-cancelled.

    Their executions being finalized, nothing else detaches the disks. The tests
    force-cancel executions, so they use a destination pool of their own.
    """

    # NOTE: only the destination minions are tested, the source ones being
    # temporary workers:
    _CREATE_SRC_MINION_POOL = False

    def _force_cancel_once_completed(self, task_type):
        """Force-cancel the transfer's execution once its task of the given type
        completed, before its completion reaches the conductor.

        :returns: list of the IDs of the tasks which completed once cancelled.
        """
        original = rpc_conductor_client.ConductorClient.task_completed
        cancelled = []

        def _task_completed(client, ctxt, task_id, task_result):
            task = db_api.get_task(self._get_db_context(), task_id)
            if task.task_type == task_type and not cancelled:
                cancelled.append(task_id)
                self._client.transfer_executions.cancel(
                    self._transfer.id, task.execution_id, force=True
                )
                self._wait_for(
                    lambda: (
                        db_api.get_task(self._get_db_context(), task_id).status
                        == constants.TASK_STATUS_FORCE_CANCELED
                    ),
                    message="the task being force-cancelled",
                )

            return original(client, ctxt, task_id, task_result)

        self._patch_method(
            rpc_conductor_client.ConductorClient, "task_completed", _task_completed
        )

        return cancelled

    def test_disks_attached_once_force_cancelled_detached(self):
        machine = self._get_dst_pool_machines()[0]
        cancelled = self._force_cancel_once_completed(
            constants.TASK_TYPE_ATTACH_VOLUMES_TO_DESTINATION_MINION
        )

        execution = self._start_executions([self._transfer.id])[0]
        execution = self.wait_for_execution(execution.id)
        self.assertEqual(constants.EXECUTION_STATUS_CANCELED, execution.status)
        self.assertEqual(1, len(cancelled))
        self._wait_for(
            lambda: not self._imp_provider.get_minion_disks(machine.connection_info),
            timeout=90,
            message="the disks of the force-cancelled attachment being detached",
        )
        self.assertMachinesAvailable(self._dst_pool_id)

        # the transfer's disks can be attached again:
        self._execute_and_wait(self._transfer.id)
