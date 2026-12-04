# Copyright 2026 Cloudbase Solutions Srl
# All Rights Reserved.

"""Common destination options registered with oslo.config.

One entry in ``COMMON_OPTIONS`` defines each option.
The oslo options are in the ``common_target_options`` group.
A provider deletes its own copy, then calls ``add_schema_properties``
and ``append_options``.
"""

from oslo_config import cfg

COMMON_TARGET_OPTION_GROUP = "common_target_options"

_SET_DHCP_DESCRIPTION = (
    "Sets whether or not to configure the VM to use DHCP "
    "during the OSMorphing stage. "
    "When disabled, guest static IPs will be preserved "
    "after the migration."
)
_RETAIN_USER_CREDENTIALS_DESCRIPTION = (
    "Prevents the destination cloud provisioning from resetting "
    "the pre-existing credentials. "
    "When disabled, the destination platform may also create "
    "a provisioned cloud guest user."
)
_DATA_TRANSFER_MECHANISM_DESCRIPTION = (
    "What mechanism to use when sending disk data from the "
    "Coriolis installation to the temporary VMs on the "
    "destination to be written to their respective disk. "
    "The HTTPS-based transfer mechanism (TCP/5566) is faster "
    "but might not work if there are firewalls in the way. "
    "The SSH-based transfer mechanism (TCP/22) is more costly "
    "but will be allowed by most firewalls since SSH access "
    "from the Coriolis installation to the temporary worker "
    "VM is always required. Default is HTTPS."
)
_CLOUDBASE_INIT_PLUGINS_DESCRIPTION = (
    "Cloudbase-Init plugin class names written into Windows guests "
    "during OS morphing. "
    "An empty list enables no plugins from this option. "
    "When unset, the destination provider plugin list is used."
)

# osmorphing is (location, field).
# location "info" writes the field on osmorphing_info.
# location "parameters" writes the field on osmorphing_parameters.
# None means the provider reads the destination environment itself.
COMMON_OPTIONS: dict[str, dict] = {
    "set_dhcp": {
        "schema": {
            "type": "boolean",
            "title": "Set DHCP",
            "description": _SET_DHCP_DESCRIPTION,
        },
        "values": [],
        "oslo": cfg.BoolOpt(
            "set_dhcp",
            default=True,
            help=_SET_DHCP_DESCRIPTION,
        ),
        "osmorphing": ("info", "nics_set_dhcp"),
    },
    "retain_user_credentials": {
        "schema": {
            "type": "boolean",
            "title": "Retain User Credentials",
            "description": _RETAIN_USER_CREDENTIALS_DESCRIPTION,
        },
        "values": [],
        "oslo": cfg.BoolOpt(
            "retain_user_credentials",
            default=False,
            help=_RETAIN_USER_CREDENTIALS_DESCRIPTION,
        ),
        "osmorphing": ("parameters", "retain_user_credentials"),
    },
    "data_transfer_mechanism": {
        "schema": {
            "type": "string",
            "title": "Data Transfer Mechanism",
            "enum": ["SSH", "HTTPS"],
            "description": _DATA_TRANSFER_MECHANISM_DESCRIPTION,
        },
        "values": ["SSH", "HTTPS"],
        "oslo": cfg.StrOpt(
            "data_transfer_mechanism",
            default="HTTPS",
            choices=["SSH", "HTTPS"],
            help=_DATA_TRANSFER_MECHANISM_DESCRIPTION,
        ),
        "osmorphing": None,
    },
    "cloudbase_init_plugins": {
        "schema": {
            "type": "array",
            "items": {"type": "string"},
            "title": "Cloudbase-Init Plugins",
            "description": _CLOUDBASE_INIT_PLUGINS_DESCRIPTION,
        },
        "values": [],
        "oslo": cfg.ListOpt(
            "cloudbase_init_plugins",
            default=None,
            help=_CLOUDBASE_INIT_PLUGINS_DESCRIPTION,
        ),
        "osmorphing": ("parameters", "cloudbase_init_plugins"),
    },
}

CONF = cfg.CONF
CONF.register_opts(
    [entry["oslo"] for entry in COMMON_OPTIONS.values()],
    COMMON_TARGET_OPTION_GROUP,
)


def _group():
    return getattr(CONF, COMMON_TARGET_OPTION_GROUP)


def _lists_every_option(option_names: list[str] | dict | None) -> bool:
    # The destination options API sends {} when the caller names no option.
    return option_names is None or option_names == {}


def add_schema_properties(schema: dict) -> dict:
    """Add each catalog property onto a provider destination schema.

    Adds each property on the top-level object and on each ``oneOf`` and
    ``anyOf`` object. An object with no ``properties`` field is unchanged.
    """
    _add_properties(schema)
    for key in ("oneOf", "anyOf"):
        for alternative in schema.get(key, ()):
            _add_properties(alternative)
    return schema


def _add_properties(object_schema: dict) -> None:
    properties = object_schema.get("properties")
    if properties is None:
        return
    for name, entry in COMMON_OPTIONS.items():
        properties[name] = entry["schema"]


def provider_option_names(
    option_names: list[str] | dict | None,
) -> list[str] | None:
    """Remove catalog names from a destination option request.

    ``None`` and ``{}`` list every provider option. The result is ``None``.
    A list returns the same names with catalog names removed.
    An empty result means the request named only catalog options.
    Providers treat ``[]`` as every option, so the caller must not pass
    that empty result into the provider listing.
    """
    if _lists_every_option(option_names):
        return None
    return [name for name in option_names if name not in COMMON_OPTIONS]


def append_options(
    rows: list[dict],
    option_names: list[str] | dict | None,
) -> list[dict]:
    """Append catalog wizard rows.

    ``None`` and ``{}`` append every catalog row.
    A list appends the catalog names in that list.
    ``config_default`` is the ``common_target_options`` value.
    A ``None`` config value omits ``config_default``.
    """
    group = _group()
    for name, entry in COMMON_OPTIONS.items():
        if not _lists_every_option(option_names) and name not in option_names:
            continue
        row = {"name": name, "values": entry["values"]}
        default = getattr(group, name)
        if default is not None:
            row["config_default"] = default
        rows.append(row)
    return rows


def apply_osmorphing(osmorphing_info: dict, target_environment: dict) -> dict:
    """Copy catalog fields onto OS morphing info.

    Each value uses ``target_environment.get`` with the
    ``common_target_options`` value as the default.
    ``False`` and ``[]`` are stored. ``None`` stays unset.
    """
    parameters = osmorphing_info.setdefault("osmorphing_parameters", {})
    group = _group()
    for name, entry in COMMON_OPTIONS.items():
        target = entry["osmorphing"]
        if target is None:
            continue
        value = target_environment.get(name, getattr(group, name))
        if value is None:
            continue
        location, field = target
        if location == "info":
            osmorphing_info[field] = value
        else:
            parameters[field] = value
    return osmorphing_info
