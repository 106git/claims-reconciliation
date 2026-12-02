"""Exercise actual HTTP workflow authorisation in an isolated synthetic warehouse.

Selectable demo roles are NOT authentication. No claim of Entra/cloud verification.
"""
import argparse
import csv
import json
import tempfile
import threading
from contextlib import closing
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from modernisation import interface
from modernisation.fixtures import generate_operations
from modernisation.pipeline import connect, land, transform

ROOT = Path(__file__).resolve().parents[1]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence-dir', type=Path, default=ROOT / 'evidence')
    args = parser.parse_args()
    args.evidence_dir.mkdir(parents=True, exist_ok=True)
    results = []
    with tempfile.TemporaryDirectory(dir=ROOT / 'artifacts') as folder:
        root = Path(folder)
        sources, db_path = root / 'sources', root / 'warehouse.sqlite'
        generate_operations(sources, 60)
        with closing(connect(db_path)) as db:
            with db:
                for source in ('customers', 'claims', 'payments'):
                    land(db, source, json.loads((sources / f'{source}.json').read_text(encoding='utf-8')))
                with (sources / 'policies.csv').open(newline='', encoding='utf-8') as stream:
                    land(db, 'policies', list(csv.DictReader(stream)))
            transform(db)
        server = interface.make_server(db_path, 0)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        base = f'http://127.0.0.1:{server.server_port}'

        def get(path):
            with urlopen(base + path, timeout=10) as response:
                return json.load(response)

        session = get('/api/session')

        def check(path, payload, actor, expected=403, extra=None):
            headers = {'Content-Type': 'application/json', 'X-Control-Token': session['token'],
                       'X-Demo-Actor': actor, **(extra or {})}
            request = Request(base + path, data=json.dumps(payload).encode(), headers=headers)
            try:
                with urlopen(request, timeout=10) as response:
                    status, body = response.status, json.load(response)
            except HTTPError as exc:
                status, body = exc.code, json.load(exc)
            assert status == expected, (path, actor, status, body)
            results.append({'path': path, 'actor': actor, 'expected': expected,
                            'actual': status, 'passed': True, 'variant': sorted((extra or {}).keys())})
            return body

        try:
            before = get('/api/state')['finance']
            invalid = next(r for r in get('/api/exceptions')['records'] if 'CLM-REVIEW-001' in r['payload'])
            corrected = json.loads(invalid['payload'])
            corrected['incurred_cents'] = 125000
            proposal = {'raw_id': invalid['raw_id'], 'payload': corrected, 'reason': 'Verified synthetic assessment'}
            for actor in ('viewer-1', 'reviewer-1', 'unknown'):
                check('/api/corrections', proposal, actor)
            check('/api/corrections', proposal, 'operator-1', extra={'X-Control-Token': 'invalid'})
            check('/api/corrections', proposal, 'operator-1', extra={'Origin': 'https://untrusted.invalid'})
            assert get('/api/state')['finance'] == before
            correction = check('/api/corrections', proposal, 'operator-1', 200)['correction_id']
            review = {'correction_id': correction, 'decision': 'approve'}
            for actor in ('operator-1', 'viewer-1', 'unknown'):
                check('/api/review', review, actor)
            check('/api/review', review, 'reviewer-1', 200)
            for actor in ('reviewer-1', 'viewer-1', 'unknown'):
                check('/api/replay', {'correction_id': correction}, actor)
            assert get('/api/state')['finance'] == before
            check('/api/replay', {'correction_id': correction}, 'operator-1', 200)
            after = get('/api/state')['finance']
            assert after['claims'] == before['claims'] + 1
            assert after['incurred_cents'] == before['incurred_cents'] + 125000
            results.append({'case': 'denied writes preserve publication; authorised replay changes exactly one claim',
                            'passed': True, 'before': before, 'after': after})
        finally:
            server.shutdown()
            server.server_close()
            worker.join()
    proof = {'scope': 'Local demo-role workflow authorisation and CSRF; NOT authentication or cloud RBAC',
             'checks': results, 'passed': len(results), 'failed': 0}
    (args.evidence_dir / 'access-assessment.json').write_text(json.dumps(proof, indent=2))
    print(f'{len(results)} authorisation checks passed')


if __name__ == '__main__':
    main()
