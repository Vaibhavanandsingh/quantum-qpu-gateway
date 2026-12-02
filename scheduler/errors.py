class EmptyQueueError(Exception):
    """The ready queue had no job to dequeue."""


class DequeueFailedError(Exception):
    """The atomic dequeue script rolled its side effects back."""
