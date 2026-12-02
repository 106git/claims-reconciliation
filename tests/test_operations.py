import json
import tempfile
import threading
import unittest
from contextlib import closing
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from modernisation import interface, operations, source_api
from modernisation.fixtures import generate_operations
from modernisation.pipeline import connect, land, run, transform


class OperationsTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.db_path = self.root / "warehouse.sqlite"
        generate_operations(self.root / "sources", 60)
        server = source_api.make_server(self.root / "sources", 0, page_size=100)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            run(self.db_path, self.root / "sources", f"http://127.0.0.1:{server.server_port}")
        finally:
            server.shutdown()
            server.server_close()
            thread.join()

    def tearDown(self):
        self.temp.cleanup()

    def bad_claim(self, db):
        return next(r for r in operations.exceptions(db) if 'CLM-REVIEW-001' in r['payload'])

    def test_approved_correction_preserves_original_and_replay_is_idempotent(self):
        with closing(connect(self.db_path)) as db:
            exception = self.bad_claim(db)
            original = db.execute("SELECT payload,digest FROM bronze WHERE raw_id=?", (exception['raw_id'],)).fetchone()
            payload = json.loads(exception['payload'])
            payload['incurred_cents'] = 125000
            correction = operations.propose(db, exception['raw_id'], payload, 'Verified synthetic source correction', 'operator-1')
            with self.assertRaisesRegex(ValueError, 'approval'):
                operations.replay(db, correction, 'operator-1')
            operations.review(db, correction, 'approve', 'reviewer-1')
            result = operations.replay(db, correction, 'operator-1')
            self.assertEqual(result['summary']['claims'], 61)
            self.assertEqual(result['summary']['quarantined_records'], 5)
            self.assertTrue(operations.replay(db, correction, 'operator-1')['already_applied'])
            after = db.execute("SELECT payload,digest FROM bronze WHERE raw_id=?", (exception['raw_id'],)).fetchone()
            self.assertEqual(tuple(original), tuple(after))
            trace = operations.claim_trace(db, 'CLM-REVIEW-001')
            self.assertEqual(trace['claim']['incurred_cents'], 125000)
            self.assertTrue(any(row['corrections'] for row in trace['lineage']))
            transform(db)
            self.assertEqual(operations.overview(db)['claims'], 61)
            self.assertEqual(db.execute("SELECT count(*) FROM audit_log WHERE action='correction_applied'").fetchone()[0], 1)

    def test_role_checks_and_rejected_proposal(self):
        with closing(connect(self.db_path)) as db:
            row = self.bad_claim(db)
            payload = json.loads(row['payload'])
            payload['incurred_cents'] = 125000
            with self.assertRaises(PermissionError):
                operations.propose(db, row['raw_id'], payload, 'Valid explanation', 'viewer-1')
            correction = operations.propose(db, row['raw_id'], payload, 'Valid explanation', 'operator-1')
            with self.assertRaises(PermissionError):
                operations.review(db, correction, 'approve', 'operator-1')
            with self.assertRaises(PermissionError):
                operations.replay(db, correction, 'reviewer-1')
            operations.review(db, correction, 'reject', 'reviewer-1')
            with self.assertRaises(ValueError):
                operations.replay(db, correction, 'operator-1')
            self.assertEqual(operations.overview(db)['claims'], 60)

    def test_replay_failure_rolls_back_correction_and_models(self):
        with closing(connect(self.db_path)) as db:
            row = next(r for r in operations.exceptions(db) if 'CLM-REVIEW-002' in r['payload'])
            payload = json.loads(row['payload'])
            payload['policy_id'] = 'POL-STILL-MISSING'
            correction = operations.propose(db, row['raw_id'], payload, 'Invalid relationship remains unresolved', 'operator-1')
            operations.review(db, correction, 'approve', 'reviewer-1')
            before = operations.overview(db)['finance']
            with self.assertRaisesRegex(ValueError, 'still fails'):
                operations.replay(db, correction, 'operator-1')
            self.assertEqual(operations.overview(db)['finance'], before)
            self.assertEqual(db.execute("SELECT status FROM corrections WHERE correction_id=?", (correction,)).fetchone()[0], 'approved')
            self.assertEqual(db.execute("SELECT count(*) FROM audit_log WHERE action='replay_failed'").fetchone()[0], 1)

    def test_payment_reversal_and_duplicate_financial_controls(self):
        with closing(connect(self.db_path)) as db:
            original = dict(db.execute("SELECT * FROM fact_payment WHERE payment_id='PAY-00005'").fetchone())
            with db:
                land(db, 'payments', [{
                    'payment_id': 'REV-TEST', 'claim_id': original['claim_id'], 'revision': 1,
                    'effective_at': '2026-02-22', 'kind': 'reversal', 'amount_cents': original['amount_cents'],
                    'reference': 'REV-TEST-REF', 'reverses_payment_id': original['payment_id']
                }])
            transform(db)
            balance = db.execute("SELECT net_paid_cents,financial_status FROM claim_balances WHERE claim_id=?",
                                 (original['claim_id'],)).fetchone()
            self.assertEqual(tuple(balance), (0, 'closed_unsettled'))
            reasons = [r['reason'] for r in operations.exceptions(db)]
            self.assertIn('duplicate bank transaction reference', reasons)
            f = operations.overview(db)['finance']
            self.assertEqual(f['incurred_cents'], f['net_paid_cents'] + f['outstanding_cents'])

    def test_duplicate_reversal_and_wrong_amount_quarantined(self):
        with closing(connect(self.db_path)) as db:
            original = json.loads(db.execute("SELECT payload FROM silver WHERE source='payments' LIMIT 1").fetchone()[0])
            with db:
                land(db, 'payments', [{**original, 'payment_id':'REV-ONE', 'kind':'reversal',
                      'effective_at':'2026-02-22', 'reference':'REF-REV-ONE', 'reverses_payment_id':original['payment_id']},
                     {**original, 'payment_id':'REV-TWO', 'kind':'reversal',
                      'effective_at':'2026-02-23', 'reference':'REF-REV-TWO', 'reverses_payment_id':original['payment_id']},
                     {**original, 'payment_id':'REV-WRONG', 'kind':'reversal', 'amount_cents':1,
                      'effective_at':'2026-02-24', 'reference':'REF-REV-WRONG', 'reverses_payment_id':original['payment_id']}])
            transform(db)
            reasons = [r['reason'] for r in operations.exceptions(db)]
            self.assertIn('payment already reversed', reasons)
            self.assertIn('reversal must exactly offset its original payment on the same claim', reasons)

    def test_trace_search_pagination_and_temporal_keys(self):
        with closing(connect(self.db_path)) as db:
            self.assertEqual(operations.list_claims(db)['total'],60)
            self.assertEqual(len(operations.list_claims(db)['records']),30)
            self.assertEqual(len(operations.list_claims(db,page=2)['records']),30)
            self.assertEqual(operations.list_claims(db,query='CLM-00001')['total'],1)
            self.assertEqual(operations.list_claims(db,query="' OR 1=1 --")['total'],0)
            trace = operations.claim_trace(db,'CLM-00001')
            self.assertEqual(trace['claim']['policy_key'],'POL-00001:2')
            self.assertEqual(trace['claim']['customer_key'],'CUS-00001:2')
            self.assertEqual(len(trace['revisions']),2)
            self.assertGreaterEqual(len(trace['lineage']),5)

    def test_http_correction_workflow_and_csrf_denial(self):
        server = interface.make_server(self.db_path, 0)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f'http://127.0.0.1:{server.server_port}'
        def get(path):
            with urlopen(base+path) as response:
                return json.load(response)
        def post(path,body,actor='operator-1',token=None):
            request = Request(base+path,data=json.dumps(body).encode(),headers={
                'Content-Type':'application/json','X-Control-Token':token or session['token'],
                'X-Demo-Actor':actor})
            with urlopen(request) as response:
                return json.load(response)
        try:
            session=get('/api/session')
            row=next(r for r in get('/api/exceptions')['records'] if 'CLM-REVIEW-001' in r['payload'])
            payload=json.loads(row['payload'])
            payload['incurred_cents']=125000
            body={'raw_id':row['raw_id'],'payload':payload,'reason':'Verified test correction'}
            with self.assertRaises(HTTPError) as caught:
                post('/api/corrections',body,token='wrong')
            self.assertEqual(caught.exception.code,403)
            correction=post('/api/corrections',body)['correction_id']
            with self.assertRaises(HTTPError) as caught:
                post('/api/review',{'correction_id':correction,'decision':'approve'})
            self.assertEqual(caught.exception.code,403)
            post('/api/review',{'correction_id':correction,'decision':'approve'},'reviewer-1')
            self.assertEqual(post('/api/replay',{'correction_id':correction})['summary']['claims'],61)
            self.assertEqual(get('/api/claims/CLM-REVIEW-001')['claim']['incurred_cents'],125000)
            self.assertTrue(get('/api/state')['audit'])
        finally:
            server.shutdown()
            server.server_close()
            thread.join()
