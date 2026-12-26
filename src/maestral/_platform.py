"""Platform settings shared by the daemon and lightweight IPC clients."""

import platform

BUNDLE_ID = "com.samschott.maestral"
ENV = {"PYTHONOPTIMIZE": "2", "LC_CTYPE": "UTF-8"}
IS_MACOS = platform.system() == "Darwin"
IS_LINUX = platform.system() == "Linux"
