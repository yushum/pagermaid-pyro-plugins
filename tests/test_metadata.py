import json
import unittest
from pathlib import Path


class PluginMetadataTests(unittest.TestCase):
    def test_list_matches_plugin_files(self):
        root = Path(__file__).parents[1]
        plugins = json.loads((root / 'list.json').read_text(encoding='utf-8'))['list']
        self.assertCountEqual([item['name'] for item in plugins],
                              [path.parent.name for path in root.glob('*/main.py')])
        for plugin in plugins:
            with self.subTest(plugin=plugin['name']):
                directory = root / plugin['name']
                self.assertTrue((directory / 'DES.md').is_file())
                self.assertRegex(plugin['version'], r'^[0-9]+\.[0-9]+$')
                size = (directory / 'main.py').stat().st_size
                self.assertEqual(plugin['size'], f'{size / 1024:.2f} kb')
