"""Kubernetes-specific backend pieces for the prototype endpoint manager.

This package deliberately avoids importing the ``kubernetes`` client at module
import time. The Kubernetes CLI backend imports the controller only after the
administrator selects it, leaving the POSIX path independent of Kubernetes.
"""

from __future__ import annotations

__all__: tuple[str, ...] = ()
