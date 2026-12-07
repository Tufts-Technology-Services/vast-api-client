# vast-api-client

## Description
This is a client library for interacting with the VAST web API. VAST is the storage platform used by Tufts HPC cluster and research storage.


## Usage
Requests go through [vastpy](https://github.com/vast-data/vastpy). Authenticate with a user and password
(HTTP basic auth) or with an API token, not both. Nothing is sent until the first request.
```
from vast_api_client import VASTClient

vast = VASTClient('vast.example.edu', 'username', 'password')
vast = VASTClient('vast.example.edu', token='api_token', tenant='tenant_name')
```

The server certificate is checked against certifi's CA bundle, or `ca_file='/path/to/ca.pem'`.
`verify=False` (or the env var `VERIFY_CERTS=false`) turns checking off. The API version defaults to `v7`.

Requests give up after 10s to connect or 30s waiting for an answer, and a failed connection is tried once
more. Change these with `timeout=` (seconds, or a `urllib3.Timeout`) and `retries=` (a count, or a
`urllib3.Retry`). Every method that calls VAST also takes a keyword-only `timeout=` of its own, for one
slow call: `vast.get_quotas(timeout=urllib3.Timeout(connect=10, read=120))`. `None` means something
different in the two places: given to the client it waits indefinitely, but given to a method (or left out)
it means the client's timeout. A timeout of 0 or less, or a bool, raises `ValueError` before anything is
sent. Whatever `retries=` says, a change (POST, PATCH, PUT or DELETE) is never sent again once it has gone
out, and an SSL error is never retried; only reads and failed connections are. vastpy has no timeout of its
own yet, so `vast_api_client.transport.TimedVASTClient` adds one to a copy of its `request()`; it goes once
vastpy takes a timeout.

Failed requests raise `VastAPIError` (`VastNotFoundError` for a 404) or `VastConnectionError`, all subclasses
of `VastError`. A timeout only stops the wait, not VAST: a change (POST, PATCH or DELETE) that was sent but
got no answer, because it timed out or the connection dropped, raises `VastOutcomeUnknownError`, a
`VastConnectionError`, because VAST may still have made it. Check what's there before trying again; the
client never sends it twice itself. Endpoints without a wrapper method are reachable through vastpy
directly: `vast.api['clusters'].get()`.

Wrapped endpoints, each validating its request with a pydantic model before anything is sent:
- quotas: `get_quotas`, `get_quota` (one, by id, with its `system_id`, `default_user_quota` and user
  usage), `add_quota`, `update_quota_size`, `delete_quota`
- user quotas: `get_user_quotas`, filtered on VAST's side by `path` and `identifier` (a username, group
  name, or a UID or GID as text or a number), every page followed:
  `vast.get_user_quotas(path=Path('/homedir'), identifier='smith01')`. It returns users and groups alike,
  so a caller looking for a person checks `entity.is_group`. A malformed or changing listing raises
  `VastError`; the docstring of `_get_all_pages` has the details, and `page_size=`, `max_pages=` and
  `timeout=` tune the walk.
- views and SMB shares: `get_views`, `add_view` (ACLs from `create_acl_from_str`)
- folders: `get_folder`, `add_folder` (needs a user, group and user being set together), `modify_folder`
  (changes only what's given: a group alone keeps the owning user), `delete_folder`
- protection: `get_protected_paths`, `add_protected_path`, `get_protection_policies`
- capacity: `get_total_capacity`
- catalog: `query_catalog`

## Development
```
uv sync
uv run pytest
uv run ruff check . && uv run ruff format --check .
```
