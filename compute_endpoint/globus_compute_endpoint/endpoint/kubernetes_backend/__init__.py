"""Kubernetes-specific backend pieces for the prototype endpoint manager.

This package deliberately avoids importing the ``kubernetes`` client at module
import time.  Only the controller imports the client, and only when it is first
asked to talk to the API server.  That keeps the default POSIX endpoint path
independent of optional Kubernetes dependencies.
"""

from __future__ import annotations

__all__: tuple[str, ...] = ()
