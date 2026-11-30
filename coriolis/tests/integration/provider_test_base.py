# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""
Abstract base classes for test import / export providers.

Based on the Base* provider convention from coriolis/providers/base.py.

BaseTestImportProvider and BaseTestExportProvider contain provider-specific
logic not currently defined in the import / export providers, meant to be
used for testing-only purposes:
    - detect leaked resources
    - delete deployed replicas
"""

import abc
import unittest

from oslo_log import log as logging

from coriolis import context as coriolis_context
from coriolis import exception
from coriolis.tests.integration import ssh_utils

LOG = logging.getLogger(__name__)

# Writes random data to a file in the current (home) directory, and flushes it.
_MUTATE_DATA_COMMAND = "dd if=/dev/urandom of=coriolis-marker bs=512 count=8 && sync"


class BaseTestExportProvider(abc.ABC):
    """Base test provider to be used by export providers.

    The base implementation relies on a pre-existing VM referenced by
    ``source.instance_name`` in providers.yaml, which will then be used in the
    integration tests.

    Providers that need to track / clean up leaked resources around this default
    behavior (e.g.: export-side snapshots) should override ``initialize()`` /
    ``teardown()``.

    Must be mixed in ahead of the concrete ExportProvider class, and its
    own ``__init__`` called explicitly, e.g.:

        class FooTestExportProvider(BaseTestExportProvider, FooExportProvider):
            def __init__(self, event_handler=None):
                FooExportProvider.__init__(self, event_handler)
                BaseTestExportProvider.__init__(self)
    """

    def __init__(self):
        self._ctxt = coriolis_context.get_admin_context()
        self._connection_info = None
        self._instance_name = None
        self._scenarios = {}

    def initialize(self, connection_info: dict, source_config: dict):
        """One-time initialization, before any tests run.

        Can be used to list the current resources on the source provider,
        which can then be used to check if any test resources leaked and
        clean them.
        """
        self._connection_info = connection_info
        self._instance_name = source_config.get("instance_name")
        self._scenarios = source_config.get("scenarios") or {}

    def teardown(self, connection_info: dict):
        """One-time teardown called at atexit.

        Can be used to check and clean any leaked test resources.
        """

    def check_prerequisites(self):
        """Raise ``unittest.SkipTest`` if required infrastructure is absent."""
        provider_name = type(self).__name__

        if not self._connection_info:
            raise unittest.SkipTest(
                "%s requires 'source.connection_info' in providers.yaml" % provider_name
            )

        if not self._instance_name and not self._scenarios:
            raise unittest.SkipTest(
                "%s requires 'source.instance_name' or 'source.scenarios' "
                "in providers.yaml" % provider_name
            )

        try:
            self.validate_connection(self._ctxt, self._connection_info)
        except Exception as ex:
            raise unittest.SkipTest() from ex

    def get_test_instance(self, size_mb: int = None, scenario=None):
        """Return ``(instance_name, source_environment)`` to use for one test.

        *size_mb* is a hint for providers that create disposable block devices;
        providers backed by a pre-existing VM ignore it.

        When *scenario* is provided, the instance is selected from the
        ``source.scenarios`` mapping in providers.yaml. The scenario value is
        either a provider-native instance name or a mapping containing
        ``instance_name`` and an optional ``source_environment``.

        The returned ``source_environment`` is merged into the transfer's
        source_environment; it is only non-empty for providers that need to
        advertise something about the instance they just created (e.g.: the
        core test provider's ``instance_block_devices``).
        """
        if scenario is None:
            return self._instance_name, {}

        scenario_config = self.get_scenario_config(scenario)
        instance_name = scenario_config.get("instance_name")
        if not instance_name:
            raise unittest.SkipTest(
                "No source fixture for scenario %r. Add it under "
                "source.scenarios in providers.yaml." % scenario.name
            )
        return instance_name, scenario_config.get("source_environment") or {}

    def get_scenario_config(self, scenario):
        """Return the ``source.scenarios`` entry for *scenario*."""
        config = self._scenarios.get(scenario.name)
        if isinstance(config, str):
            return {"instance_name": config}
        return config or {}

    def delete_test_instance(self, instance_name: str):
        """Release resources allocated by ``get_test_instance()``, if any."""

    def get_test_instance_device(self, instance_name: str):
        """Return the local block-device path backing *instance_name*.

        Only meaningful for providers that back test instances with a host-readable
        device (the core test provider); other providers return ``None``.
        """
        return None

    def can_exec_test_vm(self) -> bool:
        """Whether ``exec_test_vm`` is implemented.

        The default is False; tests that need to run commands inside the source
        instance (e.g.: to change its data) are skipped when this is False.
        """
        return False

    def exec_test_vm(self, instance_name: str, command: str, guest_ssh: dict = None):
        """Run the shell *command* inside *instance_name*.

        Returns an ``ssh_utils.ExecResult`` (``returncode``, ``stdout``, ``stderr``).
        Only called when ``can_exec_test_vm()`` is True. Providers are expected to
        SSH into the instance, or to otherwise enter its filesystem if it is not
        reachable (e.g.: chroot for the core test provider). *guest_ssh* carries
        the fixture-specific login details when the provider needs them.
        """
        raise NotImplementedError(
            "%s does not support executing commands in test instances"
            % type(self).__name__
        )

    def mutate_test_instance_data(self, instance_name: str):
        """Change some data on *instance_name*'s primary disk.

        Called between two executions of the same transfer to force a detectable
        difference for an incremental sync to pick up. Only called when
        ``can_exec_test_vm()`` is True.
        """
        result = self.exec_test_vm(instance_name, _MUTATE_DATA_COMMAND)
        if result.returncode != 0:
            raise exception.CoriolisException(
                "Failed to mutate the data of instance '%s' (exit code %s): %s"
                % (instance_name, result.returncode, result.stderr)
            )


class BaseTestImportProvider(abc.ABC):
    def initialize(self, connection_info: dict, source_config: dict):
        """One-time initialization, before any tests run.

        Can be used to list the current resources on the target provider,
        which can then be used to check if any test resources leaked and
        clean them.
        """
        self._connection_info = connection_info

    def teardown(self, connection_info: dict):
        """One-time teardown called at atexit.

        Can be used to check and clean any leaked test resources.
        """

    def check_prerequisites(self):
        """Raise ``unittest.SkipTest`` if required infrastructure is absent."""

    def get_deployed_instance_address(
        self, connection_info: dict, instance_name: str
    ) -> str:
        """Return the address at which a deployed instance is reachable."""
        raise NotImplementedError(
            "%s does not expose deployed instance addresses" % type(self).__name__
        )

    def can_exec_test_vm(self) -> bool:
        """Whether deployed instances can be accessed with ``exec_test_vm``."""
        return True

    def exec_test_vm(self, instance_name: str, command: str, guest_ssh: dict = None):
        """Run *command* inside a deployed instance.

        Providers with a custom access path may override this. The default
        implementation connects over SSH to ``get_deployed_instance_address()``
        using the fixture-specific *guest_ssh* credentials.
        """
        if not guest_ssh:
            raise ValueError("guest_ssh credentials are required")
        address = self.get_deployed_instance_address(
            self._connection_info, instance_name
        )
        return ssh_utils.exec_ssh_command(address, command, guest_ssh)

    def delete_deployed_instance(
        self,
        connection_info: dict,
        instance_name: str,
    ):
        """Destroy the VM created at the destination by a completed deployment.

        Called during integration test cleanup after each deployment test, so
        that finalized VMs do not accumulate across runs and cause failures in
        later tests (e.g. name collisions, resource exhaustion).
        """
