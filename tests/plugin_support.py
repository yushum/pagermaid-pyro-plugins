import asyncio
import atexit
import importlib.util
import os
import sys
import unittest
from contextlib import ExitStack
from pathlib import Path


if os.environ.get("PGM_PLUGIN_TESTING") != "1":
    raise RuntimeError("请在独立容器中设置 PGM_PLUGIN_TESTING=1 后运行测试。")

# PagerMaid 在导入时需要当前事件循环。asyncio.run 会替换它，但不会负责关闭它。
_bootstrap_loop = asyncio.new_event_loop()
asyncio.set_event_loop(_bootstrap_loop)
atexit.register(_bootstrap_loop.close)

from pagermaid.services import bot, sqlite


class AsyncPluginTestCase(unittest.IsolatedAsyncioTestCase):
    # 官方镜像使用 Python 3.10，unittest 到 3.11 才提供 enterContext。
    if not hasattr(unittest.TestCase, 'enterContext'):
        def enterContext(self, context):
            stack = ExitStack()
            self.addCleanup(stack.close)
            return stack.enter_context(context)


def load_plugin(name):
    module_name = f"review_{name}"
    if module_name in sys.modules:
        return sys.modules[module_name]
    path = Path(__file__).parents[1] / name / "main.py"
    spec = importlib.util.spec_from_file_location(module_name, path)
    module = importlib.util.module_from_spec(spec)
    sys.modules[module_name] = module
    spec.loader.exec_module(module)
    return module
