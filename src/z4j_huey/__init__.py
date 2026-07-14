"""z4j-huey - Huey queue engine adapter for z4j.

Public API:

- :class:`HueyEngineAdapter` - adapter implementing the
  :class:`z4j_core.protocols.QueueEngineAdapter` Protocol against
  any ``huey.api.Huey`` instance (RedisHuey, SqliteHuey, MemoryHuey).

Apache 2.0.
"""

from __future__ import annotations

from z4j_huey.engine import HueyEngineAdapter

try:
    from importlib.metadata import PackageNotFoundError
    from importlib.metadata import version as _pkg_version

    __version__ = _pkg_version("z4j-huey")
except PackageNotFoundError:  # source checkout, no installed metadata
    from z4j_core.version import __version__  # type: ignore[no-redef]

__all__ = ["HueyEngineAdapter", "__version__"]
