# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

import os

from oslo_config import cfg

from coriolis.providers import common_options
from coriolis.tests import test_base

CONF = cfg.CONF


class CommonOptionsTestCase(test_base.CoriolisBaseTestCase):
    def setUp(self):
        super(CommonOptionsTestCase, self).setUp()
        group = common_options.COMMON_TARGET_OPTION_GROUP
        self.addCleanup(CONF.clear_override, "set_dhcp", group=group)
        self.addCleanup(CONF.clear_override, "retain_user_credentials", group=group)
        self.addCleanup(CONF.clear_override, "data_transfer_mechanism", group=group)
        self.addCleanup(CONF.clear_override, "cloudbase_init_plugins", group=group)

    def test_add_schema_properties(self):
        schema = {
            "type": "object",
            "properties": {"zone": {"type": "string"}},
            "oneOf": [
                {"properties": {"region": {"type": "string"}}},
                {"type": "string"},
            ],
        }

        result = common_options.add_schema_properties(schema)

        self.assertIn("zone", result["properties"])
        self.assertIn("set_dhcp", result["properties"])
        self.assertEqual("boolean", result["properties"]["set_dhcp"]["type"])
        self.assertEqual(
            ["SSH", "HTTPS"],
            result["properties"]["data_transfer_mechanism"]["enum"],
        )
        self.assertIn("set_dhcp", result["oneOf"][0]["properties"])
        self.assertNotIn("properties", result["oneOf"][1])

    def test_provider_option_names(self):
        self.assertIsNone(common_options.provider_option_names(None))
        self.assertIsNone(common_options.provider_option_names({}))
        self.assertEqual(
            ["import_node"],
            common_options.provider_option_names(
                ["import_node", "set_dhcp", "data_transfer_mechanism"]
            ),
        )
        self.assertEqual(
            [],
            common_options.provider_option_names(["set_dhcp"]),
        )

    def test_append_options(self):
        rows = common_options.append_options(
            [{"name": "import_node", "values": ["node1"]}],
            None,
        )

        names = [row["name"] for row in rows]
        self.assertEqual("import_node", names[0])
        self.assertIn("set_dhcp", names)
        self.assertIn("retain_user_credentials", names)
        self.assertIn("data_transfer_mechanism", names)
        self.assertIn("cloudbase_init_plugins", names)
        by_name = {row["name"]: row for row in rows}
        self.assertEqual(True, by_name["set_dhcp"]["config_default"])
        self.assertEqual(False, by_name["retain_user_credentials"]["config_default"])
        self.assertEqual("HTTPS", by_name["data_transfer_mechanism"]["config_default"])
        self.assertNotIn("config_default", by_name["cloudbase_init_plugins"])

    def test_append_options_filters_names(self):
        rows = common_options.append_options([], ["set_dhcp", "import_node"])

        self.assertEqual(["set_dhcp"], [row["name"] for row in rows])

    def test_append_options_uses_config(self):
        CONF.set_override(
            "set_dhcp",
            False,
            group=common_options.COMMON_TARGET_OPTION_GROUP,
        )

        rows = common_options.append_options([], ["set_dhcp"])

        self.assertEqual(False, rows[0]["config_default"])

    def test_apply_osmorphing_destination_value_wins(self):
        result = common_options.apply_osmorphing(
            {"os_type": "linux", "osmorphing_parameters": {"firmware_type": "bios"}},
            {
                "set_dhcp": False,
                "retain_user_credentials": True,
                "cloudbase_init_plugins": [],
                "data_transfer_mechanism": "SSH",
            },
        )

        self.assertEqual(False, result["nics_set_dhcp"])
        self.assertEqual(
            True, result["osmorphing_parameters"]["retain_user_credentials"]
        )
        self.assertEqual([], result["osmorphing_parameters"]["cloudbase_init_plugins"])
        self.assertEqual("bios", result["osmorphing_parameters"]["firmware_type"])
        self.assertNotIn("data_transfer_mechanism", result)
        self.assertNotIn("data_transfer_mechanism", result["osmorphing_parameters"])

    def test_apply_osmorphing_uses_config_when_key_is_missing(self):
        CONF.set_override(
            "set_dhcp",
            False,
            group=common_options.COMMON_TARGET_OPTION_GROUP,
        )
        CONF.set_override(
            "cloudbase_init_plugins",
            ["cloudbaseinit.plugins.common.mtu.MTUPlugin"],
            group=common_options.COMMON_TARGET_OPTION_GROUP,
        )

        result = common_options.apply_osmorphing({"os_type": "linux"}, {})

        self.assertEqual(False, result["nics_set_dhcp"])
        self.assertEqual(
            False, result["osmorphing_parameters"]["retain_user_credentials"]
        )
        self.assertEqual(
            ["cloudbaseinit.plugins.common.mtu.MTUPlugin"],
            result["osmorphing_parameters"]["cloudbase_init_plugins"],
        )
        self.assertNotIn("data_transfer_mechanism", result)

    def test_apply_osmorphing_omits_unset_plugin_list(self):
        result = common_options.apply_osmorphing({"os_type": "windows"}, {})

        self.assertNotIn("cloudbase_init_plugins", result["osmorphing_parameters"])

    def test_sample_config_documents_common_group(self):
        conf_path = os.path.join(
            os.path.dirname(__file__),
            "..",
            "..",
            "..",
            "etc",
            "coriolis",
            "coriolis.conf",
        )
        with open(conf_path, encoding="utf-8") as conf_file:
            sample = conf_file.read()

        self.assertIn("[common_target_options]", sample)
        self.assertIn("# set_dhcp = true", sample)
        self.assertIn("# retain_user_credentials = false", sample)
        self.assertIn("# data_transfer_mechanism = HTTPS", sample)
