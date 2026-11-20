"""Send a group message to every node by hand (no bid needed).
Usage: python group_send.py [text]"""

import sys

from messages import setup_logging, multicast

setup_logging("GROUP-SENDER")
text = sys.argv[1] if len(sys.argv) > 1 else "hello group"
multicast("admin", {"action": "announcement", "text": text})
