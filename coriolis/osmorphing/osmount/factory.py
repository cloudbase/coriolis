# Copyright 2016 Cloudbase Solutions Srl
# All Rights Reserved.

import itertools

from oslo_log import log as logging

from coriolis import constants, exception
from coriolis.osmorphing.osmount import base, redhat, suse, ubuntu, windows

LOG = logging.getLogger(__name__)


def get_os_mount_tools(
    os_type: str,
    connection_info: dict,
    event_manager,
    ignore_devices: list[str],
    operation_timeout,
    osmorphing_info: dict | None = None,
) -> base.BaseOSMountTools:
    os_mount_tools: dict[str, list[type[base.BaseOSMountTools]]] = {
        constants.OS_TYPE_LINUX: [
            ubuntu.UbuntuOSMountTools,
            redhat.RedHatOSMountTools,
            suse.SUSEOSMountTools,
        ],
        constants.OS_TYPE_WINDOWS: [windows.WindowsMountTools],
    }

    if os_type and os_type not in os_mount_tools:
        raise exception.CoriolisException("Unsupported OS type: %s" % os_type)

    for cls in os_mount_tools.get(
        os_type, list(itertools.chain(*os_mount_tools.values()))
    ):
        tools = cls(
            connection_info,
            event_manager,
            ignore_devices,
            operation_timeout,
            osmorphing_info=osmorphing_info,
        )
        LOG.debug("Testing OS mount tools: %s", cls.__name__)
        if tools.check_os():
            return tools
    raise exception.CoriolisException("OS mount tools not found")
