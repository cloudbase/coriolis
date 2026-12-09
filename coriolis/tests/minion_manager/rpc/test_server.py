# Copyright 2023 Cloudbase Solutions Srl
# All Rights Reserved.

import datetime
import uuid
from unittest import mock

import ddt
from taskflow.patterns import linear_flow

from coriolis import constants, exception
from coriolis.db import api as db_api
from coriolis.minion_manager.rpc import server
from coriolis.minion_manager.rpc import tasks as minion_mgr_tasks
from coriolis.tests import test_base, testutils


@ddt.ddt
class MinionManagerServerEndpointTestCase(test_base.CoriolisBaseTestCase):
    """Test suite for the Coriolis Minion Manager RPC server."""

    def setUp(self, *_, **__):
        super(MinionManagerServerEndpointTestCase, self).setUp()
        self.server = server.MinionManagerServerEndpoint()

    @mock.patch.object(
        server.MinionManagerServerEndpoint, '_check_keys_for_action_dict'
    )
    @mock.patch.object(db_api, "get_minion_pools")
    @ddt.file_data("data/validate_minion_pool_selections_for_action_config.yaml")
    @ddt.unpack
    def test_validate_minion_pool_selections_for_action(
        self,
        mock_get_minion_pools,
        mock_check_keys_for_action_dict,
        config,
        expected_exception,
    ):
        action = config.get("action")
        minion_pools = config.get("minion_pools", [])

        mock_get_minion_pools.return_value = [
            mock.MagicMock(
                **pool,
            )
            for pool in minion_pools
        ]

        if expected_exception:
            exception_type = getattr(exception, expected_exception)
            self.assertRaises(
                exception_type,
                self.server.validate_minion_pool_selections_for_action,
                mock.sentinel.context,
                action,
            )
            return

        self.server.validate_minion_pool_selections_for_action(
            mock.sentinel.context,
            action,
        )

        mock_check_keys_for_action_dict.assert_called_once_with(
            action, mock.ANY, operation="minion pool selection validation"
        )

        mock_get_minion_pools.assert_called_once_with(
            mock.sentinel.context,
            include_machines=False,
            include_events=False,
            include_progress_updates=False,
            to_dict=False,
        )

    @mock.patch.object(uuid, "uuid4", return_value="new_machine")
    @mock.patch.object(server.MinionManagerServerEndpoint, "_add_minion_pool_event")
    @mock.patch.object(db_api, "add_minion_machine")
    @mock.patch.object(db_api, "set_minion_machines_allocation_statuses")
    @ddt.file_data("data/make_minion_machine_allocation_subflow_for_action.yaml")
    @ddt.unpack
    def test_make_minion_machine_allocation_subflow_for_action(
        self,
        mock_set_minion_machines_allocation_statuses,
        mock_add_minion_machine,
        mock_add_minion_pool_event,
        mock_uuid4,
        config,
        expect,
    ):
        expected_exception = expect.get("exception")
        expected_result = expect.get("result")

        minion_pool = testutils.DictToObject(config.get("minion_pool"))
        action_instances = config.get("action_instances")

        args = [
            mock.sentinel.context,
            minion_pool,
            mock.sentinel.action_id,
            action_instances,
            mock.sentinel.subflow_name,
        ]

        if expected_exception:
            exception_type = getattr(exception, expected_exception)
            self.assertRaises(
                exception_type,
                self.server._make_minion_machine_allocation_subflow_for_action,
                *args,
            )
            return

        result = self.server._make_minion_machine_allocation_subflow_for_action(*args)

        mappings = expected_result.get("mappings")
        exptected_flow_tasks = expected_result.get("flow_allocations", [])

        num_new_machines = list(mappings.values()).count("new_machine")

        # db_api.add_minion_machine is called once for each new machine
        self.assertEqual(num_new_machines, mock_add_minion_machine.call_count)

        num_non_new_machines = len(mappings) - num_new_machines
        if num_non_new_machines:
            # db_api.set_minion_machines_allocation_statuses is called once
            # with the non-new machines
            mock_set_minion_machines_allocation_statuses.assert_called_once_with(
                mock.sentinel.context,
                list(mappings.values())[:num_non_new_machines],
                mock.sentinel.action_id,
                constants.MINION_MACHINE_STATUS_RESERVED,
                refresh_allocation_time=True,
            )

        # _add_minion_pool_event is called once if there're new machines,
        # twice if there's both new and non-new machines
        if num_new_machines > 0 and num_non_new_machines > 0:
            add_event_count = 2
        else:
            add_event_count = 1

        self.assertEqual(add_event_count, mock_add_minion_pool_event.call_count)
        add_event_args = [
            mock.sentinel.context,
            minion_pool.id,
            constants.TASK_EVENT_INFO,
            mock.ANY,
        ]
        if add_event_count == 1:
            mock_add_minion_pool_event.assert_called_once_with(*add_event_args)
        else:
            mock_add_minion_pool_event.assert_has_calls(
                [
                    mock.call(*add_event_args),
                    mock.call(*add_event_args),
                ]
            )

        flow_allocations = [node.name for node, _ in result.get("flow").iter_nodes()]

        self.assertEqual(exptected_flow_tasks, flow_allocations)

        self.assertEqual(
            mappings, result.get("action_instance_minion_allocation_mappings")
        )

    @mock.patch.object(db_api, "delete_minion_machine")
    @mock.patch.object(uuid, "uuid4", return_value="new_machine")
    @mock.patch.object(server.MinionManagerServerEndpoint, "_add_minion_pool_event")
    @mock.patch.object(db_api, "add_minion_machine")
    @mock.patch.object(db_api, "set_minion_machines_allocation_statuses")
    def test_make_minion_machine_allocation_subflow_for_action_delete(
        self,
        mock_set_minion_machines_allocation_statuses,
        mock_add_minion_machine,
        mock_add_minion_pool_event,
        mock_uuid4,
        mock_delete_minion_machine,
    ):
        # This test is a special case of the test above, where the added
        # minion machines are deleted when there's an exception trying to add
        # the last one.

        minion_pool = testutils.DictToObject(
            {
                "id": "minion_pool_1",
                "maximum_minions": 5,
                "minion_machines": [
                    {"id": "machine_1", "allocation_status": "AVAILABLE"},
                ],
            }
        )
        action_instances = {
            "instance_1": {"name": "Instance 1"},
            "instance_2": {"name": "Instance 2"},
            "instance_3": {"name": "Instance 3"},
            "instance_4": {"name": "Instance 4"},
        }

        # two machines are added, but the third one fails
        mock_add_minion_machine.side_effect = [
            mock.Mock(),
            mock.Mock(),
            exception.CoriolisException,
        ]

        self.assertRaises(
            exception.CoriolisException,
            self.server._make_minion_machine_allocation_subflow_for_action,
            mock.sentinel.context,
            minion_pool,
            mock.sentinel.action_id,
            action_instances,
            mock.sentinel.subflow_name,
        )

        # two machines are deleted
        delete_call = mock.call(mock.sentinel.context, "new_machine")
        mock_delete_minion_machine.assert_has_calls([delete_call, delete_call])

        mock_set_minion_machines_allocation_statuses.assert_has_calls(
            [
                mock.call(
                    mock.sentinel.context,
                    ["machine_1"],
                    mock.sentinel.action_id,
                    constants.MINION_MACHINE_STATUS_RESERVED,
                    refresh_allocation_time=True,
                ),
                mock.call(
                    mock.sentinel.context,
                    ["machine_1"],
                    None,
                    constants.MINION_MACHINE_STATUS_AVAILABLE,
                    refresh_allocation_time=False,
                ),
            ]
        )

    @mock.patch.object(db_api, "set_minion_machine_allocation_status")
    @mock.patch.object(server.MinionManagerServerEndpoint, "_add_minion_pool_event")
    @mock.patch.object(server.MinionManagerServerEndpoint, "_get_minion_pool")
    @ddt.file_data("data/get_minion_pool_refresh_flow.yaml")
    @ddt.unpack
    def test_get_minion_pool_refresh_flow(
        self,
        mock_get_minion_pool,
        mock_add_minion_pool_event,
        mock_set_minion_machine_allocation_status,
        config,
        expect,
    ):
        minion_pool_dict = config.get("minion_pool", {})
        if minion_pool_dict:
            for minion in minion_pool_dict.get("minion_machines", []):
                if minion.get("last_used_at"):
                    minion["last_used_at"] = datetime.datetime(*minion["last_used_at"])
        minion_pool = testutils.DictToObject(minion_pool_dict, {})

        expected_result = expect.get("result", {})
        expect_exception = expect.get("exception")
        exptected_flow_tasks = expected_result.get("flow_tasks", [])
        expected_db_calls = expected_result.get("db_calls", {})
        expected_db_calls_include = expected_db_calls.get("include", [])
        expected_db_calls_exclude = expected_db_calls.get("exclude", [])

        mock_get_minion_pool.return_value = minion_pool

        if expect_exception:
            exception_type = getattr(exception, expect_exception)
            self.assertRaises(
                exception_type,
                self.server._get_minion_pool_refresh_flow,
                mock.sentinel.context,
                minion_pool,
                requery=False,
            )
            mock_get_minion_pool.assert_not_called()
            return

        flow = self.server._get_minion_pool_refresh_flow(
            mock.sentinel.context,
            minion_pool,
            requery=True,
        )

        mock_get_minion_pool.assert_called_once_with(
            mock.sentinel.context,
            minion_pool.id,
            include_machines=True,
            include_events=False,
            include_progress_updates=False,
        )

        # Test the flow returned by the function
        flow_tasks = [node.name for node, _ in flow.iter_nodes()]
        self.assertEqual(exptected_flow_tasks, flow_tasks)

        # Test DB calls that should be made
        for call in expected_db_calls_include:
            for method, args in call.items():
                if method == "set_minion_machine_allocation_status":
                    mock_set_minion_machine_allocation_status.assert_any_call(
                        mock.sentinel.context,
                        args.get("id"),
                        args.get("allocation_status"),
                    )

        # Test DB calls that should not be made
        for call in expected_db_calls_exclude:
            for method, args in call.items():
                if method == "set_minion_machine_allocation_status":
                    assert (
                        mock.call(
                            mock.sentinel.context,
                            args.get("id"),
                            args.get("allocation_status"),
                        )
                        not in mock_set_minion_machine_allocation_status.mock_calls
                    ), f"Unexpected call to {method}, args: {args}"

    @ddt.data(
        {
            "available_types": [constants.PROVIDER_TYPE_DESTINATION_MINION_POOL],
            "expect_exception": False,
        },
        {
            "available_types": [constants.PROVIDER_TYPE_OS_MORPHING],
            "expect_exception": True,
        },
    )
    @ddt.unpack
    def test__check_minion_pool_capability(self, available_types, expect_exception):
        available_providers = {}
        if available_types is not None:
            available_providers = {"foo": {"types": available_types}}

        mock_conductor_client = mock.MagicMock()
        mock_conductor_client.get_available_providers.return_value = available_providers
        self.server._conductor_client_instance = mock_conductor_client

        if expect_exception:
            self.assertRaises(
                exception.NotSupportedOperation,
                self.server._check_minion_pool_capability,
                mock.sentinel.context,
                "foo",
                constants.PROVIDER_TYPE_DESTINATION_MINION_POOL,
            )
            return

        self.server._check_minion_pool_capability(
            mock.sentinel.context,
            "foo",
            constants.PROVIDER_TYPE_DESTINATION_MINION_POOL,
        )

        mock_conductor_client.get_available_providers.assert_called_once_with(
            mock.sentinel.context
        )

    @ddt.data(
        (
            "allocate_minion_machines_for_transfer",
            "report_transfer_minions_allocation_error",
            {"execution_id": "e1"},
        ),
        (
            "allocate_minion_machines_for_deployment",
            "report_deployment_minions_allocation_error",
            {},
        ),
    )
    @ddt.unpack
    @mock.patch.object(
        server.MinionManagerServerEndpoint, "deallocate_minion_machines_for_action"
    )
    @mock.patch.object(
        server.MinionManagerServerEndpoint,
        "_cleanup_machines_with_statuses_for_action",
    )
    @mock.patch.object(
        server.MinionManagerServerEndpoint,
        "_run_machine_allocation_subflow_for_action",
    )
    def test_allocate_minion_machines_failure_releases_its_machines(
        self,
        allocate_method_name,
        report_method_name,
        kwargs,
        mock_run_allocation_subflow,
        mock_cleanup_machines,
        mock_deallocate,
    ):
        self.server._conductor_client_instance = mock.Mock()

        def _run_allocation_subflow(*args, allocated_machine_ids=None, **kwargs):
            allocated_machine_ids.update(["m2", "m1"])
            raise exception.CoriolisException("err")

        mock_run_allocation_subflow.side_effect = _run_allocation_subflow

        self.assertRaises(
            exception.CoriolisException,
            getattr(self.server, allocate_method_name),
            mock.sentinel.context,
            {"id": "action1"},
            **kwargs,
        )

        # NOTE: only the machines of this allocation get released, as the other
        # machines of the action may be allocated for its other executions:
        mock_cleanup_machines.assert_called_once_with(
            mock.sentinel.context,
            "action1",
            [constants.MINION_MACHINE_STATUS_UNINITIALIZED],
            minion_machine_ids=["m1", "m2"],
        )
        mock_deallocate.assert_called_once_with(
            mock.sentinel.context, "action1", minion_machine_ids=["m1", "m2"]
        )
        getattr(
            self.server._conductor_client_instance, report_method_name
        ).assert_called_once_with(mock.sentinel.context, "action1", "err", **kwargs)

    @mock.patch.object(server.MinionManagerServerEndpoint, "_taskflow_runner")
    @mock.patch.object(
        server.MinionManagerServerEndpoint,
        "_make_minion_machine_allocation_subflow_for_action",
    )
    @mock.patch.object(
        server.MinionManagerServerEndpoint, "_get_pool_initial_taskflow_store_base"
    )
    @mock.patch.object(server.MinionManagerServerEndpoint, "_get_minion_pool")
    @mock.patch.object(server.minion_manager_utils, "get_minion_pool_lock")
    def test__run_machine_allocation_subflow_for_action_machine_ids(
        self,
        mock_get_minion_pool_lock,
        mock_get_minion_pool,
        mock_get_store,
        mock_make_subflow,
        mock_taskflow_runner,
    ):
        self.server._conductor_client_instance = mock.Mock()
        mock_get_minion_pool.return_value.status = (
            constants.MINION_POOL_STATUS_ALLOCATED
        )
        mock_make_subflow.return_value = {
            "flow": linear_flow.Flow("machines"),
            "action_instance_minion_allocation_mappings": {"i1": "m2", "i2": "m1"},
        }
        action = {
            "id": "action1",
            "instances": ["i1", "i2"],
            "origin_minion_pool_id": None,
            "destination_minion_pool_id": "pool1",
            "instance_osmorphing_minion_pool_mappings": {},
        }
        allocated_machine_ids = set()

        flow = self.server._run_machine_allocation_subflow_for_action(
            mock.sentinel.context,
            action,
            constants.TRANSFER_ACTION_TYPE_TRANSFER,
            include_osmorphing_minions=False,
            allocated_machine_ids=allocated_machine_ids,
            execution_id="e1",
        )

        self.assertEqual({"m1", "m2"}, allocated_machine_ids)
        # NOTE: a failed allocation only releases its own machines:
        report_task, _, confirm_task = list(flow)
        self.assertIsInstance(
            report_task, minion_mgr_tasks.ReportMinionAllocationFailureForReplicaTask
        )
        self.assertEqual(["m1", "m2"], report_task._minion_machine_ids)
        # NOTE: the allocation is only accepted for the execution awaiting it:
        self.assertIsInstance(
            confirm_task, minion_mgr_tasks.ConfirmMinionAllocationForReplicaTask
        )
        self.assertEqual("e1", report_task._execution_id)
        self.assertEqual("e1", confirm_task._execution_id)
        mock_taskflow_runner.run_flow_in_background.assert_called_once_with(
            flow, store={"context": mock.sentinel.context}
        )

    @mock.patch.object(server.minion_manager_utils, "get_minion_pool_lock")
    @mock.patch.object(db_api, "set_minion_machines_allocation_statuses")
    @mock.patch.object(db_api, "delete_minion_machine")
    @mock.patch.object(db_api, "get_minion_machines")
    def test_deallocate_minion_machines_for_action_of_allocation(
        self,
        mock_get_minion_machines,
        mock_delete_minion_machine,
        mock_set_allocation_statuses,
        mock_get_minion_pool_lock,
    ):
        mock_get_minion_machines.return_value = [
            mock.Mock(id=machine_id, pool_id="pool1", allocation_status=status)
            for machine_id, status in [
                ("m1", constants.MINION_MACHINE_STATUS_UNINITIALIZED),
                ("m2", constants.MINION_MACHINE_STATUS_UNINITIALIZED),
                ("m3", constants.MINION_MACHINE_STATUS_IN_USE),
                ("m4", constants.MINION_MACHINE_STATUS_IN_USE),
            ]
        ]

        # NOTE: e.g. the other machines are allocated for another execution:
        self.server.deallocate_minion_machines_for_action(
            mock.sentinel.context, "action1", minion_machine_ids=["m1", "m3"]
        )

        mock_get_minion_machines.assert_called_once_with(
            mock.sentinel.context, allocated_action_id="action1"
        )
        mock_delete_minion_machine.assert_called_once_with(mock.sentinel.context, "m1")
        mock_set_allocation_statuses.assert_called_once_with(
            mock.sentinel.context,
            ["m3"],
            None,
            constants.MINION_MACHINE_STATUS_AVAILABLE,
            refresh_allocation_time=False,
        )

    @mock.patch.object(server.minion_manager_utils, "get_minion_pool_lock")
    @mock.patch.object(db_api, "delete_minion_machine")
    @mock.patch.object(db_api, "get_minion_machines")
    def test__cleanup_machines_with_statuses_for_action_of_allocation(
        self,
        mock_get_minion_machines,
        mock_delete_minion_machine,
        mock_get_minion_pool_lock,
    ):
        mock_get_minion_machines.return_value = [
            mock.Mock(
                id=machine_id,
                pool_id="pool1",
                allocation_status=constants.MINION_MACHINE_STATUS_UNINITIALIZED,
            )
            for machine_id in ("m1", "m2")
        ]

        # NOTE: e.g. the other machine is being created for another execution:
        self.server._cleanup_machines_with_statuses_for_action(
            mock.sentinel.context,
            "action1",
            [constants.MINION_MACHINE_STATUS_UNINITIALIZED],
            minion_machine_ids=["m2"],
        )

        mock_delete_minion_machine.assert_called_once_with(mock.sentinel.context, "m2")
