"""swimlab: SWIM membership and failure detection with Lifeguard, plus a fault-injection simulator."""
from .config import Config
from .messages import Kind, Packet, State, Update
from .node import SwimNode

__all__ = ["Config", "Kind", "Packet", "State", "Update", "SwimNode"]
__version__ = "0.1.0"
