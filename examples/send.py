# SPDX-License-Identifier: Apache-2.0
"""Sends one reading every five seconds. Run it unchanged:

    BOODSKAP_SPACE=<your Space address> BOODSKAP_TOKEN=<your Thing's token> python send.py
"""
import os
import random
import sys
import time

import boodskap

thing = boodskap.connect(os.environ["BOODSKAP_SPACE"], os.environ["BOODSKAP_TOKEN"], on_problem=lambda error: print("Not sent:", error))

while True:
    temperature = round(20 + random.random() * 5, 1)
    thing.send({"temperature": temperature})
    print("queued", temperature, flush=True)
    if "--once" in sys.argv:
        break
    time.sleep(5)
thing.flush()
