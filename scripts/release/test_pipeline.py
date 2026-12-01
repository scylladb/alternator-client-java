"""Version selection and preview safety, independent of Maven and credentials."""

import io
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import pipeline

POM = '<project xmlns="http://maven.apache.org/POM/4.0.0"><version>2.1.0-SNAPSHOT</version></project>\n'


class PipelineTests(unittest.TestCase):
    def test_next_patch_uses_semantic_order_and_both_tag_styles(self):
        self.assertEqual(pipeline.select_version('', ['2.0.9', 'v2.0.10', 'other'], POM), '2.0.11')
        with self.assertRaisesRegex(ValueError, 'no stable release tag'):
            pipeline.select_version('', [], POM)

    def test_explicit_prefixed_version_normalizes_to_native_coordinates(self):
        self.assertEqual(pipeline.select_version('v3.0.1', ['2.0.10'], POM), '3.0.1')
        self.assertEqual(pipeline.select_version('3.0.1', [], POM), '3.0.1')

    def test_invalid_duplicate_and_backward_versions_fail(self):
        for version in ['v02.0.1', 'v2.0.0', 'v1.0.0', 'v2.0.0\n', '$(echo unsafe)', '2.1.0-SNAPSHOT']:
            with self.subTest(version=version), self.assertRaises(ValueError):
                pipeline.select_version(version, ['2.0.0'], POM)

    def test_preview_only_returns_pom_diff(self):
        diff = pipeline.preview('3.0.0', POM)
        self.assertIn('+<project', diff)
        self.assertIn('<version>3.0.0</version>', diff)
        self.assertIn('<version>2.1.0-SNAPSHOT</version>', POM)
        with self.assertRaises(ValueError):
            pipeline.preview('v3.0.0', POM)

    def test_preview_writes_only_summary_without_invoking_external_tools(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            pom = root / 'pom.xml'
            pom.write_text(POM)
            summary = root / 'summary.md'
            with patch.object(pipeline, 'ROOT', root), patch.object(
                pipeline.sys, 'argv', ['pipeline.py', 'preview']
            ), patch.dict(os.environ, {'RELEASE_VERSION': '3.0.0',
                                      'GITHUB_STEP_SUMMARY': str(summary)}, clear=True), patch.object(
                pipeline.subprocess, 'run'
            ) as command, patch('sys.stdout', new_callable=io.StringIO):
                pipeline.main()
            command.assert_not_called()
            self.assertEqual(pom.read_text(), POM)
            self.assertEqual({path.name for path in root.iterdir()}, {'pom.xml', 'summary.md'})
            self.assertIn('load-balancing:3.0.0', summary.read_text())


if __name__ == '__main__':
    unittest.main()
