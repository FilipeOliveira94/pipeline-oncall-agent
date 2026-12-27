"""What goes wrong between a live collector and the platform."""


class SourceError(Exception):
    """A source that could not be read. Not the same as evidence that is not there.

    Says which source and what happened, never the text of its answer or of a library's
    error: those can quote a login or a row value.
    """
