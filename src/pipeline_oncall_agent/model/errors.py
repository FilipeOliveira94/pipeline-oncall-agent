"""Why a paid run cannot start or go on. The texts name no key and quote nothing from the API."""


class PaidRunError(Exception):
    """The run stops here."""


class SpendingLimit(PaidRunError):
    """The next request could cost more than what is left. It was not sent."""


class ApiFailure(PaidRunError):
    """The API gave no answer. The text is the error's type, status and request id, never more."""
