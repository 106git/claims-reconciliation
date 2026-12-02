import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

from scripts.assessment import package
from scripts.assessment_snapshot import publish


class AssessmentPackTests(unittest.TestCase):
    def test_pack_inventory_and_exclusion_of_working_databases(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder) / 'dated-run'
            (root / 'evidence').mkdir(parents=True)
            (root / 'evidence/results.json').write_text('{"passed":true}')
            (root / 'operational.sqlite').write_bytes(b'working database excluded')
            (root / 'assessment.json').write_text(json.dumps({'run_id': 'test', 'status': 'passed'}))
            result = package(root)
            self.assertIn('evidence/results.json', result['inventory'])
            with ZipFile(root.with_suffix('.zip')) as archive:
                self.assertIsNone(archive.testzip())
                self.assertFalse(any(name.endswith('.sqlite') for name in archive.namelist()))
                data = archive.read('dated-run/evidence/results.json')
            self.assertEqual(hashlib.sha256(data).hexdigest(), result['inventory']['evidence/results.json']['sha256'])

    def test_tampered_snapshot_is_not_published(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            run = root / 'run'
            source = run / 'before-report'
            source.mkdir(parents=True)
            facts = source / 'fact_claim.csv'
            facts.write_text('claim_id,incurred_cents\nCLM-1,100\n')
            control = source / 'export-manifest.json'
            control.write_text(json.dumps({'claims': 1, 'incurred_cents': 100}))
            inventory = {p.relative_to(run).as_posix(): {'sha256': hashlib.sha256(p.read_bytes()).hexdigest()}
                         for p in (facts, control)}
            (run / 'assessment.json').write_text(json.dumps({'status': 'passed', 'inventory': inventory}))
            facts.write_text('claim_id,incurred_cents\nCLM-1,101\n')
            with patch('scripts.assessment_snapshot.ROOT', root), self.assertRaisesRegex(ValueError, 'changed'):
                publish(run, 'before')
            self.assertFalse((root / 'powerbi/data').exists())

    def test_wrong_run_cannot_be_marked_as_native_verified(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            manifest = {'run_id': 'actual-run', 'status': 'passed', 'power_bi': {'native_dax_verified': False}}
            (root / 'assessment.json').write_text(json.dumps(manifest))
            proof = root / 'proof.json'
            proof.write_text(json.dumps({'assessment_run_id': 'different-run', 'native_dax_verified': True}))
            with self.assertRaisesRegex(ValueError, 'identify this run'):
                package(root, proof)
            self.assertEqual(json.loads((root / 'assessment.json').read_text()), manifest)
