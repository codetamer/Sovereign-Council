"""
Shim to expose council_bridge at the root level for local testing and sandbox mounts.
"""
from bridge_sdk.council_bridge import *
import bridge_sdk.council_bridge as _cb

# Export all symbols from council_bridge
__all__ = _cb.__all__
