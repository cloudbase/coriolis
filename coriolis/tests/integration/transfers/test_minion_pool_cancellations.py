# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
Integration tests for the minions of cancelled transfer executions.

The tasks of force-cancelled executions cannot be stopped, so they may still
run once their executions got cancelled. These tests check that they do not
leave disks attached to the minions.

Must be run as root; requires losetup support (loop devices).
"""

import time
from unittest import mock

from coriolis import constants
from coriolis.conductor.rpc import client as rpc_conductor_client
from coriolis.db import api as db_api
from coriolis.tests.integration import base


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

    def _wait_for(self, condition, timeout=300, message=""):
        deadline = time.monotonic() + timeout
        while not condition():
            if time.monotonic() > deadline:
                self.fail(f"Timed out waiting for {message}")

            time.sleep(0.5)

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

        patcher = mock.patch.object(
            rpc_conductor_client.ConductorClient, "task_completed", _task_completed
        )
        patcher.start()
        self.addCleanup(patcher.stop)

        return cancelled

    def test_disks_attached_once_force_cancelled_detached(self):
        pool = db_api.get_minion_pool(
            self._get_db_context(), self._dst_pool_id, include_machines=True
        )
        machine = pool.minion_machines[0]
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
