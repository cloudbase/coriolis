# Copyright 2024 Cloudbase Solutions Srl
# All Rights Reserved.

import logging
from unittest import mock

from coriolis import constants, exception, utils
from coriolis.providers import provider_utils
from coriolis.tests import test_base


class ProviderUtilsTestCase(test_base.CoriolisBaseTestCase):
    """Test suite for the Coriolis provider utils module."""

    def _get_mock_conn_info(self):
        return {
            "ip": "1.2.3.4",
            "port": 2222,
            "username": "someUser",
            "password": "pwned",
            "pkey": mock.Mock(),
        }

    def test_get_storage_mapping_for_disk(self):
        storage_mappings = {
            'disk_mappings': [{'disk_id': '1', 'destination': 'backend1'}],
            'backend_mappings': [{'source': 'backend1', 'destination': 'backend2'}],
            'default': 'default_backend',
        }
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}
        storage_backends = [{'name': 'backend1'}, {'name': 'backend2'}]

        expected_result = 'backend1'
        result = provider_utils.get_storage_mapping_for_disk(
            storage_mappings,
            disk_info,
            storage_backends,
            config_default='default_backend',
            error_on_missing_mapping=False,
            error_on_backend_not_found=False,
        )

        self.assertEqual(expected_result, result)

    def test_get_storage_mapping_for_disk_backend_mapping_found(self):
        storage_mappings = {
            "backend_mappings": [{"source": "source1", "destination": "backend1"}]
        }
        disk_info = {"id": "1", "storage_backend_identifier": "source1"}
        storage_backends = [{"name": "backend1"}]

        with self.assertLogs(level=logging.DEBUG):
            result = provider_utils.get_storage_mapping_for_disk(
                storage_mappings,
                disk_info,
                storage_backends,
                error_on_backend_not_found=False,
                error_on_missing_mapping=False,
            )

            self.assertEqual("backend1", result)

    def test_get_storage_mapping_for_disk_no_mapping_found(self):
        storage_mappings = {}
        disk_info = {"id": "1"}
        storage_backends = [{"name": "backend1"}]

        with self.assertLogs(level=logging.WARN):
            self.assertRaises(
                exception.DiskStorageMappingNotFound,
                provider_utils.get_storage_mapping_for_disk,
                storage_mappings,
                disk_info,
                storage_backends,
                error_on_backend_not_found=False,
                error_on_missing_mapping=True,
            )

    def test_get_storage_mapping_for_disk_backend_not_found(self):
        storage_mappings = {"default": "backend1"}
        disk_info = {"id": "1", "storage_backend_identifier": "source_backend"}
        storage_backends = [{"name": "backend2"}]

        with self.assertLogs('coriolis.providers.provider_utils', level=logging.WARN):
            self.assertRaises(
                exception.StorageBackendNotFound,
                provider_utils.get_storage_mapping_for_disk,
                storage_mappings,
                disk_info,
                storage_backends,
                error_on_backend_not_found=True,
                error_on_missing_mapping=False,
            )

    def test_get_storage_mapping_for_disk_default_backend(self):
        storage_mappings = {'default': 'default_backend'}
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}
        storage_backends = [{'name': 'default_backend'}, {'name': 'backend2'}]

        result = provider_utils.get_storage_mapping_for_disk(
            storage_mappings,
            disk_info,
            storage_backends,
            config_default='default_backend',
            error_on_missing_mapping=False,
            error_on_backend_not_found=False,
        )

        self.assertEqual(result, 'default_backend')

    def test_check_changed_storage_mappings_empty_volumes_info(self):
        old_storage_mappings = {
            'backend_mappings': [{'key': 'value'}],
            'disk_mappings': [{'key': 'value'}],
        }
        new_storage_mappings = {
            'backend_mappings': [{'key': 'value2'}],
            'disk_mappings': [{'key': 'value'}],
        }
        self.assertIsNone(
            provider_utils.check_changed_storage_mappings(
                [], old_storage_mappings, new_storage_mappings
            )
        )

    def test_check_changed_storage_mappings_no_change(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [{'key': 'value'}],
            'disk_mappings': [{'key': 'value'}],
        }
        new_storage_mappings = {
            'backend_mappings': [{'key': 'value'}],
            'disk_mappings': [{'key': 'value'}],
        }
        self.assertIsNone(
            provider_utils.check_changed_storage_mappings(
                volumes_info, old_storage_mappings, new_storage_mappings
            )
        )

    def test_check_changed_storage_mappings(self):
        old_storage_mappings = {
            'backend_mappings': [{'key': 'value'}],
            'disk_mappings': [{'key': 'value'}],
        }
        new_storage_mappings = {
            'backend_mappings': [{'key': 'value'}],
            'disk_mappings': [{'key': 'value'}],
        }
        self.assertIsNone(
            provider_utils.check_changed_storage_mappings(
                None, old_storage_mappings, new_storage_mappings
            )
        )

    def test_check_changed_storage_mappings_with_exception(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [{'key': 'value'}],
            'disk_mappings': [{'key': 'value'}],
        }
        new_storage_mappings = {
            'backend_mappings': [{'key': 'value2'}],
            'disk_mappings': [{'key': 'value2'}],
        }
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.check_changed_storage_mappings,
            volumes_info,
            old_storage_mappings,
            new_storage_mappings,
        )

    def test_check_changed_storage_mappings_adding_new_mappings_allowed(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest1'}],
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        new_storage_mappings = {
            'backend_mappings': [
                {'source': 'backend1', 'destination': 'dest1'},
                {'source': 'backend2', 'destination': 'dest2'},
            ],
            'disk_mappings': [
                {'disk_id': '1', 'destination': 'dest1'},
                {'disk_id': '2', 'destination': 'dest2'},
            ],
        }
        self.assertIsNone(
            provider_utils.check_changed_storage_mappings(
                volumes_info, old_storage_mappings, new_storage_mappings
            )
        )

    def test_check_changed_storage_mappings_backend_mappings_changed(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest1'}],
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        new_storage_mappings = {
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest2'}],
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.check_changed_storage_mappings,
            volumes_info,
            old_storage_mappings,
            new_storage_mappings,
        )

    def test_check_changed_storage_mappings_missing_backend_mapping(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [
                {'source': 'backend1', 'destination': 'dest1'},
                {'source': 'backend2', 'destination': 'dest2'},
            ],
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        new_storage_mappings = {
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest1'}],
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.check_changed_storage_mappings,
            volumes_info,
            old_storage_mappings,
            new_storage_mappings,
        )

    def test_check_changed_storage_mappings_missing_disk_mapping(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest1'}],
            'disk_mappings': [
                {'disk_id': '1', 'destination': 'dest1'},
                {'disk_id': '2', 'destination': 'dest2'},
            ],
        }
        new_storage_mappings = {
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest1'}],
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.check_changed_storage_mappings,
            volumes_info,
            old_storage_mappings,
            new_storage_mappings,
        )

    def test_check_changed_storage_mappings_empty_old_mappings(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {}
        new_storage_mappings = {
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest1'}],
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        self.assertIsNone(
            provider_utils.check_changed_storage_mappings(
                volumes_info, old_storage_mappings, new_storage_mappings
            )
        )

    def test_check_changed_storage_mappings_empty_new_mappings(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest1'}],
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        new_storage_mappings = {}
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.check_changed_storage_mappings,
            volumes_info,
            old_storage_mappings,
            new_storage_mappings,
        )

    def test_check_changed_storage_mappings_unchanged_properties(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'scsi', 'a': 1},
                }
            ],
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'sata'},
                }
            ],
        }
        # NOTE: same mappings, with different key ordering.
        new_storage_mappings = {
            'backend_mappings': [
                {
                    'additional_provider_properties': {'a': 1, 'disk_bus': 'scsi'},
                    'destination': 'dest1',
                    'source': 'backend1',
                }
            ],
            'disk_mappings': [
                {
                    'additional_provider_properties': {'disk_bus': 'sata'},
                    'destination': 'dest1',
                    'disk_id': '1',
                }
            ],
        }
        self.assertIsNone(
            provider_utils.check_changed_storage_mappings(
                volumes_info, old_storage_mappings, new_storage_mappings
            )
        )

    def test_check_changed_storage_mappings_empty_and_missing_properties(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest1'}],
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': {},
                }
            ],
        }
        new_storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {},
                }
            ],
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        self.assertIsNone(
            provider_utils.check_changed_storage_mappings(
                volumes_info, old_storage_mappings, new_storage_mappings
            )
        )

    def test_check_changed_storage_mappings_properties_added(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        new_storage_mappings = {
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'sata'},
                }
            ],
        }
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.check_changed_storage_mappings,
            volumes_info,
            old_storage_mappings,
            new_storage_mappings,
        )

    def test_check_changed_storage_mappings_properties_modified(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'sata'},
                }
            ],
        }
        new_storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'scsi'},
                }
            ],
        }
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.check_changed_storage_mappings,
            volumes_info,
            old_storage_mappings,
            new_storage_mappings,
        )

    def test_check_changed_storage_mappings_properties_removed(self):
        volumes_info = [{'volume_id': '1'}]
        old_storage_mappings = {
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'sata'},
                }
            ],
        }
        new_storage_mappings = {
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
        }
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.check_changed_storage_mappings,
            volumes_info,
            old_storage_mappings,
            new_storage_mappings,
        )

    def test_get_storage_mapping_properties_for_disk_no_mappings(self):
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}
        self.assertEqual(
            {}, provider_utils.get_storage_mapping_properties_for_disk(None, disk_info)
        )
        self.assertEqual(
            {}, provider_utils.get_storage_mapping_properties_for_disk({}, disk_info)
        )

    def test_get_storage_mapping_properties_for_disk_legacy_mappings(self):
        storage_mappings = {
            'disk_mappings': [{'disk_id': '1', 'destination': 'dest1'}],
            'backend_mappings': [{'source': 'backend1', 'destination': 'dest2'}],
            'default': 'default_backend',
        }
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )

        self.assertEqual({}, result)

    def test_get_storage_mapping_properties_for_disk_backend_only(self):
        storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'scsi'},
                }
            ],
        }
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )

        self.assertEqual({'disk_bus': 'scsi'}, result)

    def test_get_storage_mapping_properties_for_disk_disk_only(self):
        storage_mappings = {
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'sata'},
                }
            ],
        }
        # NOTE: disk IDs may be ints in the export info.
        disk_info = {'id': 1}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )

        self.assertEqual({'disk_bus': 'sata'}, result)

    def test_get_storage_mapping_properties_for_disk_merged_per_key(self):
        storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {
                        'disk_bus': 'scsi',
                        'backend_only': 'value',
                    },
                }
            ],
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': {
                        'disk_bus': 'sata',
                        'disk_only': None,
                    },
                }
            ],
        }
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )

        self.assertEqual(
            {'disk_bus': 'sata', 'backend_only': 'value', 'disk_only': None},
            result,
        )

    def test_get_storage_mapping_properties_for_disk_keeps_falsy_values(self):
        storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'a': 'x', 'b': 'y'},
                }
            ],
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'a': '', 'b': False},
                }
            ],
        }
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )

        self.assertEqual({'a': '', 'b': False}, result)

    def test_get_storage_mapping_properties_for_disk_no_backend_identifier(self):
        storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'scsi'},
                }
            ],
        }
        disk_info = {'id': '1'}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )

        self.assertEqual({}, result)

    def test_get_storage_mapping_properties_for_disk_last_duplicate_wins(self):
        storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'scsi'},
                },
                {
                    'source': 'backend1',
                    'destination': 'dest2',
                    'additional_provider_properties': {'other': 'value'},
                },
            ],
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'sata'},
                },
                # NOTE: the last entry has no properties, so it must not
                # inherit those of the earlier duplicate.
                {'disk_id': '1', 'destination': 'dest2'},
            ],
        }
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )

        self.assertEqual({'other': 'value'}, result)

    def test_get_storage_mapping_properties_for_disk_empty_last_destination(self):
        storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'scsi'},
                },
                {
                    'source': 'backend1',
                    'destination': '',
                    'additional_provider_properties': {'disk_bus': 'usb'},
                },
            ],
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'sata'},
                },
                {
                    'disk_id': '1',
                    'destination': '',
                    'additional_provider_properties': {'disk_bus': 'virtio'},
                },
            ],
            'default': 'default_backend',
        }
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )

        # NOTE: the destination resolution falls back to the default backend,
        # so no properties of the (losing) mappings must apply.
        self.assertEqual(
            'default_backend',
            provider_utils.get_storage_mapping_for_disk(
                storage_mappings,
                disk_info,
                [{'name': 'default_backend'}],
                error_on_backend_not_found=False,
            ),
        )
        self.assertEqual({}, result)

    def test_get_storage_mapping_properties_for_disk_empty_disk_destination(self):
        storage_mappings = {
            'backend_mappings': [
                {
                    'source': 'backend1',
                    'destination': 'dest1',
                    'additional_provider_properties': {'disk_bus': 'scsi'},
                }
            ],
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': '',
                    'additional_provider_properties': {'disk_bus': 'sata'},
                }
            ],
        }
        disk_info = {'id': '1', 'storage_backend_identifier': 'backend1'}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )

        self.assertEqual({'disk_bus': 'scsi'}, result)

    def test_get_storage_mapping_properties_for_disk_invalid_properties(self):
        storage_mappings = {
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': ['sata'],
                }
            ],
        }
        disk_info = {'id': '1'}

        self.assertRaises(
            exception.InvalidInput,
            provider_utils.get_storage_mapping_properties_for_disk,
            storage_mappings,
            disk_info,
        )

    def test_get_storage_mapping_properties_for_disk_does_not_mutate(self):
        disk_properties = {'disk_bus': 'sata'}
        storage_mappings = {
            'disk_mappings': [
                {
                    'disk_id': '1',
                    'destination': 'dest1',
                    'additional_provider_properties': disk_properties,
                }
            ],
        }
        disk_info = {'id': '1'}

        result = provider_utils.get_storage_mapping_properties_for_disk(
            storage_mappings, disk_info
        )
        result['disk_bus'] = 'scsi'

        self.assertEqual({'disk_bus': 'sata'}, disk_properties)

    def test_get_network_mapping_none(self):
        self.assertEqual((None, {}), provider_utils.get_network_mapping(None))

    def test_get_network_mapping_string(self):
        self.assertEqual(
            ('target-net', {}), provider_utils.get_network_mapping('target-net')
        )

    def test_get_network_mapping_destination_object(self):
        mapping = {
            'destination': 'target-net',
            'additional_provider_properties': {'nic_model': 'virtio'},
        }

        destination, properties = provider_utils.get_network_mapping(mapping)

        self.assertEqual('target-net', destination)
        self.assertEqual({'nic_model': 'virtio'}, properties)
        # NOTE: the returned properties must be a copy.
        properties['nic_model'] = 'e1000'
        self.assertEqual(
            {'nic_model': 'virtio'}, mapping['additional_provider_properties']
        )

    def test_get_network_mapping_destination_without_properties(self):
        self.assertEqual(
            ('target-net', {}),
            provider_utils.get_network_mapping({'destination': 'target-net'}),
        )

    def test_get_network_mapping_legacy_id_object(self):
        mapping = {'id': 'subnet-id', 'security_groups': ['sg1']}

        self.assertEqual(('subnet-id', {}), provider_utils.get_network_mapping(mapping))

    def test_get_network_mapping_destination_takes_precedence_over_id(self):
        mapping = {'destination': 'target-net', 'id': 'other-net'}

        self.assertEqual(
            ('target-net', {}), provider_utils.get_network_mapping(mapping)
        )

    def test_get_network_mapping_invalid_type(self):
        for mapping in (['target-net'], 123, True):
            self.assertRaises(
                exception.InvalidInput,
                provider_utils.get_network_mapping,
                mapping,
            )

    def test_get_network_mapping_invalid_destination(self):
        for mapping in (
            {},
            {'additional_provider_properties': {'nic_model': 'virtio'}},
            {'destination': ''},
            {'destination': 123},
            {'id': None},
        ):
            self.assertRaises(
                exception.InvalidInput,
                provider_utils.get_network_mapping,
                mapping,
            )

    def test_get_network_mapping_invalid_properties(self):
        mapping = {
            'destination': 'target-net',
            'additional_provider_properties': 'nic_model=virtio',
        }

        self.assertRaises(
            exception.InvalidInput,
            provider_utils.get_network_mapping,
            mapping,
        )

    @mock.patch.object(utils, "connect_ssh")
    @mock.patch.object(utils, "exec_ssh_cmd")
    @mock.patch("time.sleep")
    def test_poll_instance_ssh(
        self,
        mock_sleep,
        mock_exec_ssh,
        mock_connect,
    ):
        mock_ssh_conn = mock.Mock()
        mock_connect.side_effect = [
            Exception,
            mock_ssh_conn,
            mock_ssh_conn,
        ]
        mock_exec_ssh.side_effect = [
            Exception,
            mock.sentinel.stdout,
        ]
        poll_interval = 5

        connection_info = self._get_mock_conn_info()
        provider_utils.poll_instance_until_reachable(
            connection_info=connection_info,
            protocol=constants.PROTOCOL_SSH,
            timeout=30,
            poll_interval=poll_interval,
        )

        mock_connect.assert_has_calls(
            [
                mock.call(
                    hostname=connection_info["ip"],
                    port=connection_info["port"],
                    username=connection_info["username"],
                    password=connection_info["password"],
                    pkey=connection_info["pkey"],
                )
            ]
            * 2
        )
        mock_exec_ssh.assert_has_calls([mock.call(mock_ssh_conn, "exit 0")] * 2)
        mock_ssh_conn.close.assert_has_calls([mock.call()] * 2)
        mock_sleep.assert_has_calls([mock.call(poll_interval)] * 2)

    @mock.patch.object(utils, "connect_ssh")
    @mock.patch.object(utils, "exec_ssh_cmd")
    @mock.patch("time.sleep")
    @mock.patch("time.time")
    def test_poll_instance_ssh_timeout(
        self,
        mock_time,
        mock_sleep,
        mock_exec_ssh,
        mock_connect,
    ):
        poll_interval = 5
        mock_time.side_effect = [x * 10 for x in range(20)]
        mock_connect.side_effect = IOError
        connection_info = self._get_mock_conn_info()
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.poll_instance_until_reachable,
            connection_info=connection_info,
            protocol=constants.PROTOCOL_SSH,
            timeout=30,
            poll_interval=poll_interval,
        )

    @mock.patch("coriolis.wsman.WSManConnection", new_callable=mock.Mock)
    @mock.patch("time.sleep")
    def test_poll_instance_winrm(
        self,
        mock_sleep,
        mock_wsman,
    ):
        mock_conn = mock.Mock()
        mock_conn.exec_ps_command.side_effect = [Exception, mock.sentinel.stdout]
        mock_wsman.from_connection_info.return_value = mock_conn
        poll_interval = 5

        connection_info = self._get_mock_conn_info()
        provider_utils.poll_instance_until_reachable(
            connection_info=connection_info,
            protocol=constants.PROTOCOL_WINRM,
            timeout=30,
            poll_interval=poll_interval,
        )

        mock_wsman.from_connection_info.assert_has_calls(
            [mock.call(connection_info)] * 2, any_order=True
        )
        mock_conn.exec_ps_command.assert_has_calls([mock.call("whoami")] * 2)
        mock_sleep.assert_called_once_with(poll_interval)

    @mock.patch("coriolis.wsman.WSManConnection", new_callable=mock.Mock)
    @mock.patch("time.sleep")
    @mock.patch("time.time")
    def test_poll_instance_winrm_timeout(
        self,
        mock_time,
        mock_sleep,
        mock_wsman,
    ):
        poll_interval = 5
        mock_time.side_effect = [x * 10 for x in range(20)]
        mock_conn = mock.Mock()
        mock_conn.exec_ps_command.side_effect = IOError
        mock_wsman.from_connection_info.return_value = mock_conn
        connection_info = self._get_mock_conn_info()
        self.assertRaises(
            exception.CoriolisException,
            provider_utils.poll_instance_until_reachable,
            connection_info=connection_info,
            protocol=constants.PROTOCOL_WINRM,
            timeout=30,
            poll_interval=poll_interval,
        )
