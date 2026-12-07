import json


class VastError(Exception):
    """Base class for every error this library raises."""


class VastAPIError(VastError):
    """
    The API answered with a non-2xx status. Chained from the vastpy RESTFailure.
    :ivar status: HTTP status code
    :ivar method: HTTP method of the request
    :ivar endpoint: path below api/<version>/ that was requested: "quotas/5"
    :ivar body: response body, decoded as text
    """

    def __init__(self, status: int, method: str, endpoint: str, body: str):
        self.status = status
        self.method = method
        self.endpoint = endpoint
        self.body = body
        super().__init__(f"{method} {endpoint} failed with HTTP {status}: {body}")

    # pickle rebuilds an exception from its args, which hold only the message
    def __reduce__(self):
        return (self.__class__, (self.status, self.method, self.endpoint, self.body))

    @property
    def code(self) -> str | None:
        """the "code" in VAST's JSON error body, such as "service_unavailable"; None if there isn't one"""
        return self._error_body_field("code")

    @property
    def detail(self) -> str | None:
        """the "detail" in VAST's JSON error body, its message; None if there isn't one"""
        return self._error_body_field("detail")

    def _error_body_field(self, name: str) -> str | None:
        try:
            error_body = json.loads(self.body)
        except ValueError:
            return None
        value = error_body.get(name) if isinstance(error_body, dict) else None
        # text only: callers test it with `in` and compare it with strings
        return value if isinstance(value, str) else None


class VastNotFoundError(VastAPIError):
    """What was asked for doesn't exist: the API answered 404, or, for get_folder, VAST's 503 for a missing path."""


class VastConnectionError(VastError):
    """The request never got an HTTP answer: connection, TLS or protocol failure. Chained from urllib3's error."""


class VastOutcomeUnknownError(VastConnectionError):
    """
    A change was sent but no answer came (a read timeout, or the connection dropped or reset), so VAST may
    have made it: check before trying again. Not raised for a read, which changes nothing, for a request that
    was never sent, or for an SSL error, which can't be told apart from a failed handshake.
    """


class ResourceExistsError(VastError, ValueError):
    """The resource to be created already exists."""
