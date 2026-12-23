"""What the worker needs to know about processing one item. The rest is a black box."""

from collections.abc import Callable

# Takes the item's input and an idempotency key, and returns the output. It must enforce
# its own timeout, because the worker cannot stop a thread from outside.
Processor = Callable[[str, str], str]


class TemporaryError(Exception):
    """Trying again can work: a timeout, a rate limit or a server error."""


class BadInputError(Exception):
    """The input is wrong, so trying again cannot work."""
