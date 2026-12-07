import json
import logging
import os
import re
import reprlib
import urllib.parse
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import certifi
import urllib3
import vastpy
from pydantic import TypeAdapter

from vast_api_client.credentials import VastCredentials
from vast_api_client.exceptions import (
    ResourceExistsError,
    VastAPIError,
    VastConnectionError,
    VastError,
    VastNotFoundError,
    VastOutcomeUnknownError,
)
from vast_api_client.models import (
    ACL,
    ACLGrantee,
    ACLPerm,
    CatalogQuery,
    FolderCreateOrUpdate,
    PathBody,
    ProtectedPathCreate,
    ProtocolEnum,
    QuotaCreate,
    QuotaUpdate,
    ShareCreate,
    SourceDirQuery,
    StrictPositiveInt,
    UserQuotaQuery,
    ViewCreate,
)
from vast_api_client.transport import (
    CATALOG_TIMEOUT,
    DEFAULT_RETRIES,
    DEFAULT_TIMEOUT,
    RequestTimeout,
    TimedVASTClient,
    validated_timeout,
)

logger = logging.getLogger(__name__)

# the most pages one listing follows; a VAST that keeps sending next links stops here, not never
DEFAULT_MAX_PAGES = 1000

# checks max_pages as the models check page_size
PAGE_COUNT = TypeAdapter(StrictPositiveInt)

# an API version in a next link's path, which VAST may give differently from ours: v7, v7.1, 7, latest
API_VERSION_SEGMENT = re.compile(r"^(v?\d+(\.\d+)*|latest)$")

# VAST answers folders/stat_path for a path that doesn't exist with a 503, not a 404:
# {"detail": "Template directory path wasn't found", "code": "service_unavailable"}
# service_unavailable alone is any 503's code, so the detail has to say the path wasn't found too
MISSING_FOLDER_STATUS = 503
MISSING_FOLDER_CODE = "service_unavailable"
MISSING_FOLDER_DETAIL = "path wasn't found"

# urllib3 puts fields in the query string for these methods; for any other it would send them as a form body
QUERY_STRING_METHODS = {"GET", "HEAD", "OPTIONS", "DELETE"}
# requests that change nothing on VAST: the reading methods, and POSTs that only read
READ_ONLY_METHODS = {"GET", "HEAD", "OPTIONS"}
READ_ONLY_POST_ENDPOINTS = {"folders/stat_path"}


def _verify_certs_from_env() -> bool:
    """Legacy switch, read as the old client read it: anything but true, 1 or yes turns off verification."""
    return os.getenv("VERIFY_CERTS", "true").strip().lower() in ("true", "1", "yes")


def _is_whole_number(value) -> bool:
    """An int, but not a bool, which Python counts as one: get_quota(True) would ask for quotas/True."""
    return isinstance(value, int) and not isinstance(value, bool)


def _is_sent_without_answer(error: urllib3.exceptions.HTTPError) -> bool:
    """
    The request went out but no answer came: a read timeout, or the connection dropped or reset (urllib3's
    ProtocolError). urllib3's own error, or the reason retries ran out. Not an SSL error: one from a failed
    handshake, when nothing was sent, looks the same as one partway through an answer.
    """
    if isinstance(error, urllib3.exceptions.MaxRetryError):
        error = error.reason
    return isinstance(error, (urllib3.exceptions.ReadTimeoutError, urllib3.exceptions.ProtocolError))


def _is_read_only(method: str, endpoint: str) -> bool:
    return method in READ_ONLY_METHODS or (method == "POST" and endpoint in READ_ONLY_POST_ENDPOINTS)


def _require_object_id(object_id, label: str) -> int:
    """
    An id as an endpoint such as quotas/<id> needs it, checked before it goes into the URL.
    :param label: the argument's name, for the error: "quota_id"
    :raises TypeError: not an int (a bool or a numeric string included)
    :raises ValueError: negative
    """
    if not _is_whole_number(object_id):
        raise TypeError(f"{label} must be of type int")
    if object_id < 0:
        raise ValueError(f"{label} can't be negative: {object_id}")
    return object_id


def _user_quota_key(entry) -> tuple | None:
    """
    What makes two user quota entries the same one: its id, and the quota and entity it is for, so a
    user and a group, or one person in two quotas, are never taken for each other even if their ids
    match. None for an entry without a plain id, which is never taken for another.
    """
    if not isinstance(entry, dict):
        return None
    entry_id = entry.get("id")
    if not _is_whole_number(entry_id) and not isinstance(entry_id, str):
        return None
    entity = entry.get("entity")
    if not isinstance(entity, dict):
        entity = {}
    key = (entry_id, entry.get("quota_system_id"), entity.get("identifier"), entity.get("is_group"))
    try:
        hash(key)
    except TypeError:
        return None
    return key


def _without_repeats(entries: list, entry_key) -> list:
    """
    The entries in order, each once by entry_key: a page boundary that shifts between requests can repeat
    one. A repeated entry keeps its first place but its last copy, the newer, in case it changed meanwhile.
    An entry whose key is None is always kept.
    """
    places, kept = {}, []
    for entry in entries:
        key = entry_key(entry)
        if key is None:
            kept.append(entry)
        elif key in places:
            kept[places[key]] = entry
        else:
            places[key] = len(kept)
            kept.append(entry)
    return kept


def _query_key(query: dict | None) -> frozenset:
    """A request's query as something to compare, whatever order its parameters came in."""
    return frozenset(
        (name, tuple(str(item) for item in value) if isinstance(value, list) else str(value))
        for name, value in (query or {}).items()
    )


def _query_from_link(query_string: str) -> dict:
    """
    A link's query parameters. VAST's links are Django REST framework's, built with urlencode, so they
    decode the same way: + is a space, %2B a plus. A parameter given more than once becomes a list, as
    _call sends lists.
    """
    parsed = urllib.parse.parse_qs(query_string, keep_blank_values=True)
    return {name: values[0] if len(values) == 1 else values for name, values in parsed.items()}


def _quoted(answer) -> str:
    """An unexpected answer for an error message, cut short: a page can be large, and hold user data."""
    return reprlib.repr(answer)


def _reveal(secret) -> str | None:
    return secret.get_secret_value() if secret is not None else None


class VASTClient:
    """
    used to get information from the VAST storage unit.
    Requests go through vastpy. Its client is exposed as `api`, for endpoints not wrapped here:
    vast.api["quotas"].get(path="/rstore/lab")
    """

    def __init__(
        self,
        host: str,
        user: str = None,
        password: str = None,
        *,
        token: str = None,
        tenant: str = None,
        version: str = "v7",
        ca_file: str | Path = None,
        verify: bool = True,
        timeout: RequestTimeout = DEFAULT_TIMEOUT,
        retries: int | urllib3.Retry = DEFAULT_RETRIES,
    ):
        """
        supply either user and password, or an API token. Nothing is sent until the first request.
        :param host: VMS address, without scheme: "vast.example.edu"
        :param user:
        :param password:
        :param token: API token, sent as "Authorization: Api-Token <token>"
        :param tenant: tenant name, sent as X-Tenant-Name
        :param version: API version to use (default is 'v7')
        :param ca_file: CA bundle to verify the server certificate with (default is certifi's)
        :param verify: False skips certificate verification, as does setting the env var VERIFY_CERTS to
            anything but true, 1 or yes
        :param timeout: seconds, or a urllib3.Timeout for separate connect and read limits (default 10s to
            connect, 30s to read). None waits indefinitely.
        :param retries: retries, or a urllib3.Retry (default: one more try if the connection fails). Whatever
            is given, a change (POST, PATCH, PUT, DELETE) is never sent again once it has gone out, and an SSL
            error is never retried
        :raises ValueError: a timeout urllib3 won't take: 0 or less, a bool, or not a number
        """
        credentials = VastCredentials(user=user, password=password, token=token, tenant=tenant)
        self.host = host
        self.version = version

        if verify and _verify_certs_from_env():
            cert_file = str(ca_file) if ca_file is not None else certifi.where()
        else:
            # vastpy skips verification when it gets no cert_file
            logger.warning(f"TLS certificate verification is off for {host}")
            cert_file = None

        self.api = TimedVASTClient(
            user=credentials.user,
            password=_reveal(credentials.password),
            token=_reveal(credentials.token),
            tenant=credentials.tenant,
            address=host,
            cert_file=cert_file,
            version=version,
            timeout=validated_timeout(timeout),
            retries=retries,
        )

    def __repr__(self):
        return f"VASTClient(host={self.host!r}, version={self.version!r})"

    def _call(
        self,
        method: str,
        endpoint: str,
        *,
        query: dict = None,
        body: dict = None,
        timeout: RequestTimeout = None,
    ):
        """
        Send one request to the API. Every request the client makes goes through here.
        :param method: GET, POST, PATCH or DELETE
        :param endpoint: path below api/<version>/, without leading or trailing slashes: "quotas/5"
        :param query: query parameters, for GET and DELETE
        :param body: JSON body, for POST, PATCH and DELETE
        :param timeout: this request's timeout, for an endpoint slower than the rest; the client's otherwise
        :return: the parsed JSON response, or None if the response has no body or one that isn't JSON
        :raises VastNotFoundError: the API answered 404
        :raises VastAPIError: the API answered with another non-2xx status
        :raises VastConnectionError: no HTTP answer: connection refused, TLS failure, etc.
        :raises VastOutcomeUnknownError: a change that was sent but got no answer (a timeout or a dropped
            connection); it may have happened
        :raises VastError: an answer that couldn't be read: malformed JSON
        :raises ValueError: query parameters with POST or PATCH, or a timeout urllib3 won't take (0 or less, a bool);
            nothing is sent
        """
        if query and method not in QUERY_STRING_METHODS:
            raise ValueError(f"query parameters can't be sent with {method}")
        # before the try, which would report a bad one as an unreadable answer
        timeout = validated_timeout(timeout)
        logger.debug(f"{method} {endpoint} query={query} body={body}")
        try:
            result = self.api.endpoint_client(endpoint, timeout).request(method, fields=query, data=body)
        except vastpy.RESTFailure as failure:
            error_class = VastNotFoundError if failure.status == 404 else VastAPIError
            raise error_class(
                status=failure.status,
                method=method,
                endpoint=endpoint,
                body=failure.data.decode("utf-8", errors="replace"),
            ) from failure
        except urllib3.exceptions.HTTPError as error:
            if _is_sent_without_answer(error) and not _is_read_only(method, endpoint):
                raise VastOutcomeUnknownError(
                    f"{method} {endpoint} on {self.host}: sent, but no answer came, so VAST may have made the change;"
                    f" check before trying again: {error}"
                ) from error
            raise VastConnectionError(f"{method} {endpoint} on {self.host} failed: {error}") from error
        except ValueError as error:
            # vastpy's json.loads of a malformed body
            raise VastError(f"{method} {endpoint} on {self.host}: unreadable response: {error}") from error
        # vastpy returns raw bytes unless the Content-Type says JSON: b"" for a 204, but also JSON
        # under another Content-Type, which the old requests transport parsed regardless
        if isinstance(result, bytes):
            if not result:
                return None
            try:
                return json.loads(result)
            except ValueError:
                logger.warning(f"{method} {endpoint} answered with a body that isn't JSON; ignoring it")
                return None
        return result

    def get_quotas(self, path: Path = None, *, timeout: RequestTimeout = None):
        """
        Get all quotas or quotas for a specific path
        :param path: path for which to get quotas
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: list of quotas
        """
        if path is not None:
            query = PathBody(path=path).model_dump(mode="json", exclude_none=True)
            return self._call("GET", "quotas", query=query, timeout=timeout)
        return self._call("GET", "quotas", timeout=timeout)

    def get_quota(self, quota_id: int, *, timeout: RequestTimeout = None):
        """
        One quota, with what the list leaves out: its system_id, default_user_quota and user usage.
        :param quota_id: the quota's id
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: the quota
        """
        return self._call("GET", f"quotas/{_require_object_id(quota_id, 'quota_id')}", timeout=timeout)

    def get_user_quotas(
        self,
        path: Path | None = None,
        identifier: str | int | None = None,
        *,
        page_size: int | None = None,
        max_pages: int = DEFAULT_MAX_PAGES,
        timeout: RequestTimeout = None,
    ):
        """
        User and group quota entries, every page of them.
        :param path: only entries in the directory quota at this path
        :param identifier: only entries whose entity identifier is this (a username, group name, UID or GID;
            a UID or GID can be a number)
        :param page_size: entries per page, if not VAST's default: fewer requests for a long listing
        :param max_pages: the most pages to follow before giving up with VastError; at least 1
        :param timeout: each page's timeout, for big pages on a busy VMS; the client's otherwise
        :return: list of entries, users and groups alike (entity.is_group tells them apart). Filtered to one
            person in one quota, that is one page; see _get_all_pages for what a longer walk can miss.
        :raises VastError: an answer that isn't a list of entries or a page of them
        """
        query = UserQuotaQuery(path=path, entity_identifier=identifier, page_size=page_size).model_dump(
            mode="json", exclude_none=True
        )
        return self._get_all_pages(
            "userquotas", query or None, max_pages=max_pages, timeout=timeout, entry_key=_user_quota_key
        )

    def _get_all_pages(
        self,
        endpoint: str,
        query: dict = None,
        *,
        max_pages: int = DEFAULT_MAX_PAGES,
        timeout: RequestTimeout = None,
        entry_key=None,
    ) -> list:
        """
        GET an endpoint's entries, following each page's next link as VAST gives it, so whatever paging
        it uses (page numbers, page_size, offsets, cursors) and any filters in the link carry over. An
        unpaged answer, a plain list, is returned as it is.

        The pages are separate requests, not a snapshot: an entry added or removed on VAST between two
        of them shifts the pages, so one can come back twice or be missed. Give entry_key to drop repeats.
        :param endpoint: path below api/<version>/: "userquotas"
        :param query: the first request's query parameters
        :param max_pages: the most pages to fetch
        :param timeout: each request's timeout; the client's if None
        :param entry_key: what makes two entries the same, for dropping repeats (see _without_repeats);
            without it, every entry is kept
        :return: every page's results, in order. If they don't add up to the last page's count, a warning
            is logged: the listing changed during the walk. That is a hint, not a check: an entry missed
            while another is added leaves the total right, and nothing is logged.
        :raises VastError: an answer that isn't a list, or a page without a list of results; a next link to
            another endpoint or to a page already asked for; an empty page that still has a next link; a next page
            that is gone (a 404, as entries deleted mid-walk leave it past the end); more than max_pages
        :raises VastNotFoundError: the first request answered 404
        """
        PAGE_COUNT.validate_python(max_pages)
        response = self._call("GET", endpoint, query=query, timeout=timeout)
        if isinstance(response, list):
            return response
        # error messages name pages by number, not by link: a link's query holds who was looked up
        entries, asked = [], {_query_key(query)}
        page = 1
        while True:
            results = response.get("results") if isinstance(response, dict) else None
            if not isinstance(results, list):
                raise VastError(
                    f"GET {endpoint} on {self.host}: page {page} has no list of results: {_quoted(response)}"
                )
            next_link = response.get("next")
            if not results and next_link:
                raise VastError(f"GET {endpoint} on {self.host}: page {page} is empty but has a next link")
            entries.extend(results)
            if not next_link:
                break
            if page >= max_pages:
                raise VastError(f"GET {endpoint} on {self.host}: still more pages after {max_pages} pages")
            next_query = self._next_page_query(next_link, endpoint)
            next_key = _query_key(next_query)
            if next_key in asked:
                raise VastError(
                    f"GET {endpoint} on {self.host}: page {page}'s next link leads to a page already asked for"
                )
            asked.add(next_key)
            try:
                response = self._call("GET", endpoint, query=next_query or None, timeout=timeout)
            except VastNotFoundError as error:
                raise VastError(
                    f"GET {endpoint} on {self.host}: page {page + 1} is gone; the listing changed during the walk"
                ) from error
            page += 1
        if entry_key is not None:
            entries = _without_repeats(entries, entry_key)
        count = response.get("count")
        if _is_whole_number(count) and count != len(entries):
            logger.warning(
                f"GET {endpoint} on {self.host}: {len(entries)} entries, but VAST's count is {count}; "
                "the listing may have changed during the walk"
            )
        return entries

    def _next_page_query(self, link: str, endpoint: str) -> dict:
        """
        The query parameters of a next link to the same endpoint, so the page goes through _call like any
        request. The link's path is /api/<endpoint>/, with at most one version segment between (v7, latest).
        Its scheme and host are left out: the page is asked of this client's host, so the client's
        credentials never go anywhere else.
        :raises VastError: a link that isn't to this endpoint
        """
        parts = urllib.parse.urlsplit(link)
        segments = [segment for segment in parts.path.split("/") if segment]
        wanted = endpoint.split("/")
        after_api = segments[1:] if segments[:1] == ["api"] else None
        versioned = after_api is not None and after_api[1:] == wanted and API_VERSION_SEGMENT.match(after_api[0])
        if after_api != wanted and not versioned:
            # the link's path only: its query holds who was looked up
            raise VastError(f"GET {endpoint} on {self.host}: a next link to {parts.path} isn't to {endpoint}")
        return _query_from_link(parts.query)

    def get_views(self, path: Path = None, *, timeout: RequestTimeout = None):
        """
        All views, or those at one path
        :param path: path of the view
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: list of views
        """
        if path is not None:
            query = PathBody(path=path).model_dump(mode="json", exclude_none=True)
            return self._call("GET", "views", query=query, timeout=timeout)
        return self._call("GET", "views", timeout=timeout)

    @staticmethod
    def create_acl_from_str(perm: str, grantee: str, sid_str: str, uid_or_gid: int | None) -> ACL:
        """
        create an ACL object to be used with add_view if you don't easy access to model enums
        :return: ACL object
        """
        return ACL(
            perm=ACLPerm(perm),
            grantee=ACLGrantee(grantee),
            sid_str=sid_str,
            uid_or_gid=uid_or_gid,
        )

    def add_view(
        self,
        path: Path,
        protocols: set[ProtocolEnum] = None,
        share_name: str = None,
        policy_id: int = None,
        acls: set[ACL] = None,
        dry_run=False,
        *,
        timeout: RequestTimeout = None,
    ):
        """
        Add a view to the storage system
        :param path: path of the view
        :param protocols: set of protocols to be used with the view
        :param policy_id: policy to use with the view. create a new enum value if needed
        :param share_name: name of the share to be used with the view. must end with '$' if specified
        :param acls: set of ACLs for the share's new directory; only with a share_name, else ValueError
        :param dry_run: if True, will not actually create the view
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: the API's response, or None on a dry run; a failure raises
        """
        # --gid-inheritance linux|bsd ; default is linux, but we should select bsd. new files inherit the gid of the parent directory
        if share_name is None:
            if acls:
                # only ShareCreate sends create_dir_acls: without a share they'd be dropped without a word
                raise ValueError("acls are only sent with a share: give a share_name, or leave acls out")
            vc = ViewCreate(path=path, protocols=protocols, policy_id=policy_id)
        else:
            vc = ShareCreate(
                path=path,
                protocols=protocols,
                share=share_name,
                policy_id=policy_id,
                create_dir_acls=acls,
            )
        if dry_run:
            logger.info(f"dry run, not creating view: {vc.model_dump(mode='json')}")
            return None
        logger.info(f"creating view {vc}")
        return self._call("POST", "views", body=vc.model_dump(mode="json"), timeout=timeout)

    def add_quota(
        self,
        name: str,
        path: Path,
        hard_limit: int,
        soft_limit: int = None,
        dry_run=False,
        *,
        timeout: RequestTimeout = None,
    ):
        """
        Add a quota to the storage system
        :param name: name of the quota
        :param path: path of the quota
        :param hard_limit: hard limit of the quota in bytes
        :param soft_limit: soft limit of the quota in bytes
        :param dry_run: if True, will not actually create the quota
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: the API's response, or None on a dry run; a failure raises
        """
        name = name.removesuffix("$")
        qc = QuotaCreate(name=name, path=path, soft_limit=soft_limit, hard_limit=hard_limit)
        if dry_run:
            logger.info(f"dry run, not creating quota: {qc.model_dump(mode='json')}")
            return None
        logger.info(f"creating quota {qc}")
        return self._call("POST", "quotas", body=qc.model_dump(mode="json"), timeout=timeout)

    def add_folder(self, path: Path, group: str, user: str, *, timeout: RequestTimeout = None):
        """
        Add a folder to the storage system
        :param path: path of the folder
        :param group: group that owns the folder
        :param user: user that owns the folder. Required: VAST's create_folder takes user, group and
            owner_is_group together or not at all, and fails inside VAST on a user of None
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :raises ValueError: no user; nothing is sent
        """
        if not user:
            raise ValueError(
                "add_folder needs a user: VAST creates a folder with user, group and owner_is_group together"
            )
        owner_is_group = group == user
        folder = FolderCreateOrUpdate(path=path, owner_is_group=owner_is_group, user=user, group=group)
        return self._call("POST", "folders/create_folder", body=folder.model_dump(mode="json"), timeout=timeout)

    def modify_folder(self, path: Path, group: str, user: str = None, *, timeout: RequestTimeout = None):
        """
        Change an existing folder's owner, with PATCH folders/modify_folder: only the fields given are sent,
        so a group alone leaves the owning user as it is. (POST create_folder, used before, refuses a partial
        body on an existing folder.)
        :param path: path of the folder
        :param group: group that owns the folder
        :param user: user that owns the folder; left as it is if None
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :raises VastNotFoundError: the path doesn't exist
        """
        folder = FolderCreateOrUpdate(path=path, group=group, user=user, owner_is_group=group == user)
        # only what's changing: a user of None and owner_is_group False are left out
        return self._call(
            "PATCH",
            "folders/modify_folder",
            body=folder.model_dump(exclude_defaults=True, mode="json"),
            timeout=timeout,
        )

    def delete_folder(self, path: Path, tenant_id: int = None, *, timeout: RequestTimeout = None):
        """
        DELETE /folders/delete_folder/
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: {"status": "deleted"}; a failure raises
        """
        body = PathBody(path=path, tenant_id=tenant_id).model_dump(mode="json", exclude_none=True)
        self._call("DELETE", "folders/delete_folder", body=body, timeout=timeout)
        return {"status": "deleted"}

    def get_folder(self, path: Path, tenant_id: int = None, *, timeout: RequestTimeout = None):
        """
        response:
        {
            "owning_user": "string",
            "owning_uid": "string",
            "owning_group": "string",
            "owning_gid": "string",
            "has_default_acl": true,
            "is_directory": true,
            "children": 0
        }
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :raises VastNotFoundError: the path doesn't exist
        """
        body = PathBody(path=path, tenant_id=tenant_id).model_dump(mode="json", exclude_none=True)
        try:
            return self._call("POST", "folders/stat_path", body=body, timeout=timeout)
        except VastAPIError as error:
            if (
                error.status == MISSING_FOLDER_STATUS
                and error.code == MISSING_FOLDER_CODE
                and MISSING_FOLDER_DETAIL in (error.detail or "")
            ):
                raise VastNotFoundError(
                    status=error.status, method=error.method, endpoint=error.endpoint, body=error.body
                ) from error
            raise

    def update_quota_size(self, quota_id: int, new_size: int, *, timeout: RequestTimeout = None):
        """
        :param quota_id: int
        :param new_size: int in bytes
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: the API's response; a failure raises
        """
        quota_id = _require_object_id(quota_id, "quota_id")
        if not _is_whole_number(new_size):
            raise TypeError("new_size must be of type int")
        # QuotaUpdate rejects a size below 1
        body = QuotaUpdate(soft_limit=new_size, hard_limit=new_size)
        return self._call("PATCH", f"quotas/{quota_id}", body=body.model_dump(mode="json"), timeout=timeout)

    def delete_quota(self, quota_id: int, *, timeout: RequestTimeout = None):
        """
        :param quota_id: the quota's id
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: {"status": "deleted"}; a failure raises
        """
        self._call("DELETE", f"quotas/{_require_object_id(quota_id, 'quota_id')}", timeout=timeout)
        return {"status": "deleted"}

    def get_total_capacity(self, *, timeout: RequestTimeout = None):
        """
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: the cluster's capacity, as VAST reports it
        """
        return self._call("GET", "capacity", timeout=timeout)

    def get_protected_paths(self, source_dir: Path = None, *, timeout: RequestTimeout = None):
        """
        All protected paths, or those for one source directory
        :param source_dir: the directory a protected path protects
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: list of protected paths
        """
        if source_dir is None:
            return self._call("GET", "protectedpaths", timeout=timeout)
        query = SourceDirQuery(source_dir=source_dir).model_dump(mode="json")
        return self._call("GET", "protectedpaths", query=query, timeout=timeout)

    def add_protected_path(
        self,
        name: str,
        source_dir: Path,
        protection_policy_id: int,
        tenant_id: int,
        *,
        timeout: RequestTimeout = None,
    ):
        """
        Add a protected path to the storage system
        :param name: name of the protected path
        :param source_dir: source directory of the protected path
        :param protection_policy_id: id of the protection policy to use
        :param tenant_id: id of the tenant
        :param timeout: each request's timeout (it checks for an existing one first); the client's if None
        :return: the API's response; a failure raises
        """
        ppc = ProtectedPathCreate(
            name=name,
            source_dir=source_dir,
            protection_policy_id=protection_policy_id,
            tenant_id=tenant_id,
        )
        body = ppc.model_dump(mode="json")
        # every page, and VastError for a listing that isn't one, rather than a duplicate POST
        query = SourceDirQuery(source_dir=ppc.source_dir).model_dump(mode="json")
        protected_paths = self._get_all_pages("protectedpaths", query, timeout=timeout)
        # VAST may keep a directory with a trailing slash; ours never has one
        existing = {
            str(entry.get("source_dir", "")).rstrip("/") for entry in protected_paths if isinstance(entry, dict)
        }
        if body["source_dir"] in existing:
            raise ResourceExistsError(f"This path already exists as a protected path on {self.host}!")
        return self._call("POST", "protectedpaths", body=body, timeout=timeout)

    def get_protection_policies(
        self,
        name: str = None,
        policy_id: int = None,
        source_dir: Path = None,
        *,
        timeout: RequestTimeout = None,
    ):
        """
        Protection policies: one by id, or those matching a name or a source directory, or all of them,
        in that order of preference
        :param name: the policy's name
        :param policy_id: the policy's id
        :param source_dir: a directory the policy protects
        :param timeout: this request's timeout, for a slow VMS; the client's if None
        :return: one policy for an id, otherwise a list
        """
        if policy_id is not None:
            policy_id = _require_object_id(policy_id, "policy_id")
            return self._call("GET", f"protectionpolicies/{policy_id}", timeout=timeout)
        if name is not None:
            return self._call("GET", "protectionpolicies", query={"name": name}, timeout=timeout)
        if source_dir is not None:
            query = SourceDirQuery(source_dir=source_dir).model_dump(mode="json")
            return self._call("GET", "protectionpolicies", query=query, timeout=timeout)
        return self._call("GET", "protectionpolicies", timeout=timeout)

    def query_catalog(
        self,
        filters: dict[str, list[dict[str, Any]]],
        fields: Sequence[str] = ("name",),
        path: str = "/",
        *,
        limit: int = None,
        ordering: Sequence[str] = None,
        snapshot: str = None,
        tenant_id: int = None,
        timeout: RequestTimeout = CATALOG_TIMEOUT,
    ):
        """
        Query the VAST Catalog, with GET bigcatalogconfig/query_data. The directories in /smb/gisusers/, say:
        vast.query_catalog({"parent_path": [{"eq": "/smb/gisusers/"}], "element_type": [{"eq": "DIR"}]})
        A query can take a minute or more, so keep it out of a web request. View permission on the logical
        realm (view_logical, in VAST's read_only role) is enough: checked against the HPC VMS.

        VAST 5.3 returns every matching row in one response: 749,336 of them in about 80s on the HPC VMS.
        There's no paging (page is refused), and limit doesn't cut a result short: a limit below the number
        of rows that match makes the query hang (still waiting after 15 minutes). So leave limit out. The
        whole response is held in memory; for many millions of rows, the VAST DB SDK (vastdb) streams them.
        :param filters: catalog column to a list of conditions, OR'ed; the operators in one condition
            are AND'ed: {"size": [{"ge": 1024, "lt": 1048576}]}. VAST needs at least one.
        :param fields: catalog columns to return
        :param path: where in the catalog to look
        :param limit: sent only if given, and then it must be at least the number of rows that match (see above)
        :param ordering: columns to sort the rows by
        :param snapshot: the catalog snapshot to query; the latest by default
        :param tenant_id: the tenant to query
        :param timeout: seconds, or a urllib3.Timeout (default 10s to connect, 300s to read): longer than
            the client's, because catalog queries are slow
        :return: VAST's response: {"count", "next", "prop_list", "results"}, where results is a list of
            rows, each a list of values in prop_list's column order
        """
        query = CatalogQuery(
            path=path,
            filters=filters,
            fields=fields,
            limit=limit,
            ordering=ordering,
            snapshot=snapshot,
            tenant_id=tenant_id,
        )
        return self._call("GET", "bigcatalogconfig/query_data", query=query.query_params(), timeout=timeout)
