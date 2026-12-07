"""Every VASTClient method that calls VAST takes a timeout of its own, for an endpoint slower than the rest.

Without one, a method uses the client's (None at the _call seam); with one, it reaches every request the
method sends.
"""

from pathlib import Path

import pytest

from vast_api_client.models import ProtocolEnum

# each method that calls VAST, with arguments enough to send its request(s), and the responses they need
METHOD_CALLS = {
    "get_quotas": (lambda vast, **kw: vast.get_quotas(**kw), []),
    "get_quotas for a path": (lambda vast, **kw: vast.get_quotas(path=Path("/rstore/lab"), **kw), []),
    "get_quota": (lambda vast, **kw: vast.get_quota(5, **kw), []),
    "get_views": (lambda vast, **kw: vast.get_views(**kw), []),
    "get_views for a path": (lambda vast, **kw: vast.get_views(path=Path("/rstore/lab"), **kw), []),
    "add_view": (
        lambda vast, **kw: vast.add_view(path=Path("/cluster/lab"), protocols={ProtocolEnum.NFS}, policy_id=3, **kw),
        [],
    ),
    "add_view with a share": (
        lambda vast, **kw: vast.add_view(
            path=Path("/smb/lab"), protocols={ProtocolEnum.SMB}, share_name="lab$", policy_id=5, **kw
        ),
        [],
    ),
    "add_quota": (lambda vast, **kw: vast.add_quota(name="lab", path=Path("/rstore/lab"), hard_limit=1000, **kw), []),
    "add_folder": (lambda vast, **kw: vast.add_folder(Path("/rstore/lab"), group="lab_group", user="jdoe01", **kw), []),
    "modify_folder": (lambda vast, **kw: vast.modify_folder(Path("/rstore/lab"), group="lab_group", **kw), []),
    "delete_folder": (lambda vast, **kw: vast.delete_folder(Path("/rstore/lab"), **kw), []),
    "get_folder": (lambda vast, **kw: vast.get_folder(Path("/rstore/lab"), **kw), []),
    "update_quota_size": (lambda vast, **kw: vast.update_quota_size(5, 1000, **kw), []),
    "delete_quota": (lambda vast, **kw: vast.delete_quota(5, **kw), []),
    "get_total_capacity": (lambda vast, **kw: vast.get_total_capacity(**kw), []),
    "get_protected_paths": (lambda vast, **kw: vast.get_protected_paths(**kw), []),
    "get_protected_paths for a directory": (
        lambda vast, **kw: vast.get_protected_paths(source_dir=Path("/rstore/lab"), **kw),
        [],
    ),
    # looks for an existing protected path first, then adds it: two requests
    "add_protected_path": (
        lambda vast, **kw: vast.add_protected_path(
            name="lab", source_dir=Path("/rstore/lab"), protection_policy_id=2, tenant_id=1, **kw
        ),
        [[], {}],
    ),
    "get_protection_policies": (lambda vast, **kw: vast.get_protection_policies(**kw), []),
    "get_protection_policies by id": (lambda vast, **kw: vast.get_protection_policies(policy_id=2, **kw), []),
    "get_protection_policies by name": (lambda vast, **kw: vast.get_protection_policies(name="daily", **kw), []),
    "get_protection_policies by directory": (
        lambda vast, **kw: vast.get_protection_policies(source_dir=Path("/rstore/lab"), **kw),
        [],
    ),
}


@pytest.mark.parametrize("method_call", METHOD_CALLS.values(), ids=METHOD_CALLS.keys())
def test_a_given_timeout_reaches_every_request(vast, api_calls, method_call):
    send, responses = method_call
    api_calls.responses += responses

    send(vast, timeout=90)

    assert api_calls.timeouts and api_calls.timeouts == [90] * len(api_calls.timeouts)


@pytest.mark.parametrize("method_call", METHOD_CALLS.values(), ids=METHOD_CALLS.keys())
def test_without_a_timeout_the_clients_is_used(vast, api_calls, method_call):
    send, responses = method_call
    api_calls.responses += responses

    send(vast)

    assert api_calls.timeouts and api_calls.timeouts == [None] * len(api_calls.timeouts)
