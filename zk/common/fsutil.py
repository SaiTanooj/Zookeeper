"""Small file-system helpers.

atomic_replace: os.replace with retries. On Windows, os.replace fails with
"Access is denied" (PermissionError) when another process - typically an
antivirus scanner or the search indexer - has the target file open for a
moment. That is not a real error, so we retry for a short while instead of
crashing the server. On other systems the first attempt always succeeds.
"""

import os
import time

RETRIES = 50
DELAY = 0.02  # 50 x 20 ms = up to 1 s


def atomic_replace(src, dst):
    for attempt in range(RETRIES):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            if attempt == RETRIES - 1:
                raise
            time.sleep(DELAY)
