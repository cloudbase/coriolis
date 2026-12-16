# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""Platform-agnostic descriptors for OS morphing integration scenarios."""

from collections import namedtuple


class OsmorphingScenario(
    namedtuple("OsmorphingScenario", "distro version firmware encryption")
):
    """A distro / firmware / encryption combination to migrate."""

    __slots__ = ()

    @property
    def name(self):
        return "%s-%s-%s-%s" % (
            self.distro,
            self.version,
            self.encryption,
            self.firmware,
        )

    def __repr__(self):
        return self.name

    def __str__(self):
        return self.name
