# Replay mode: the same reading code as a live run, without the networking.
# Usage: python3 offline_test.py logs/session_<...>.jsonl
import sys

import log_reader

log_reader.follow_log(sys.argv[1], follow=False, q=None)  # no queue because no main.py to read it
