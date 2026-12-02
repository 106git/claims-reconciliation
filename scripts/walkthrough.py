"""Render a captioned assessment film from verified local evidence (not a screen recording).

Optional authoring dependencies: requirements-walkthrough.txt. No cloud calls.
"""
import hashlib
import json
import subprocess
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont, ImageOps
import imageio_ffmpeg

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / 'artifacts' / 'walkthrough'
EVIDENCE = ROOT / 'evidence'
NAVY = '#102c3c'
TEAL = '#51ded0'
MUTED = '#aec5cf'
WHITE = '#eff8fa'


def load(name):
    return json.loads((EVIDENCE / name).read_text(encoding='utf-8'))


def font(size, bold=False):
    return ImageFont.truetype('C:/Windows/Fonts/' + ('segoeuib.ttf' if bold else 'segoeui.ttf'), size)


def wrap(draw, text, width, face):
    lines = ['']
    for word in text.split():
        candidate = (lines[-1] + ' ' + word).strip()
        if draw.textlength(candidate, font=face) > width and lines[-1]:
            lines.append(word)
        else:
            lines[-1] = candidate
    return '\n'.join(lines)


def money(value):
    return f'${value / 100:,.2f}'


def build():
    OUT.mkdir(parents=True, exist_ok=True)
    manifest, ingestion, correction, spark, delta, pbi = [load(n) for n in (
        'assessment-latest.json', 'ingestion-recovery.json', 'source-correction.json',
        'spark-job.json', 'lakehouse-assessment.json', 'powerbi-assessment-verification.json')]
    assert manifest['run_id'] == pbi['assessment_run_id']
    assert pbi['native_dax_verified'] and spark['verification']['passed']
    assert delta['backup_restore_verified'] and correction['original_preserved']
    assert manifest['reporting_after'] == {**manifest['reporting_after'], **pbi['after']}
    for name, digest in pbi['screenshots'].items():
        assert hashlib.sha256((EVIDENCE / name).read_bytes()).hexdigest() == digest, name
    assert hashlib.sha256((ROOT / 'powerbi/Meridian-Assessment.pbix').read_bytes()).hexdigest() == pbi['native_report_sha256']
    events = ingestion['events']
    failure = next(e for e in events if e['status'] == 'failed')
    resume = next(e for e in events if e['stage'] == 'ingestion' and json.loads(e['details']).get('checkpoint') == 100)
    chapters = [
        (0, 12, 'The engineering contract', 'Deliver trustworthy insurance reporting from fragmented sources. Preserve history, reconcile money and prove recovery.', 'intro'),
        (12, 28, '01 / Pipeline in motion', 'Actual persisted events: synthetic JSON, CSV and HTTP sources land in Bronze before validation and dimensional publication.', 'pipeline'),
        (28, 41, '02 / Fail after a durable commit', 'A controlled interruption occurs after the first 100 claims commit. The failed run stays visible; recovery must respect its checkpoint.', 'failure'),
        (41, 55, '03 / Recover without starting over', 'The next ingestion starts at checkpoint 100. Publication succeeds. A separate retry scenario records two real HTTP 503 retries.', 'recovery'),
        (55, 70, '04 / Review before replay', 'A negative claim is quarantined. Operator proposes +$1,250; a different reviewer approves. Replay adds one fact and preserves the original payload.', 'correction'),
        (70, 83, '05 / Verify the migration', 'Local PySpark and Delta replay match the independent warehouse. A separate seven-table Delta migration detects corruption and verifies restoration.', 'migration'),
        (83, 98, '06 / Follow the correction into Power BI', 'Actual Power BI Desktop capture: DAX reports one added claim and $1,250 additional incurred. Paid value is unchanged.', 'pbi-correction'),
        (98, 114, '07 / Reconcile source to report', 'Actual Desktop capture: independent SQL and imported-model DAX agree. Claim count and all three financial variances are zero.', 'pbi-final'),
        (114, 124, 'Evidence a reviewer can reproduce', 'Inspect the native PBIX, SQL, Spark job and dated evidence pack. Run the assessment locally. Cloud deployment and hosted CI remain pending.', 'close'),
    ]
    images = {k: Image.open(EVIDENCE / n).convert('RGB') for k, n in (
        ('pbi-correction', 'powerbi-assessment-correction.png'), ('pbi-final', 'powerbi-assessment-after.png'))}
    captions = []
    fps = 12
    writer = imageio_ffmpeg.write_frames(str(OUT / 'meridian-assessment.mp4'), (1280, 720), fps=fps,
        codec='libx264', pix_fmt_in='rgb24', pix_fmt_out='yuv420p', quality=8,
        output_params=['-movflags', '+faststart'], ffmpeg_log_level='error')
    writer.send(None)
    for start, end, title, caption, kind in chapters:
        captions.append({'start': start, 'end': end, 'title': title, 'caption': caption})
        for frame in range((end - start) * fps):
            t = frame / fps
            progress = t / (end - start)
            im = Image.new('RGB', (1280, 720), NAVY)
            d = ImageDraw.Draw(im)
            d.text((44, 24), 'MERIDIAN  /  DATA MODERNISATION', font=font(17, True), fill=TEAL)
            d.text((790, 27), 'LOCAL SYNTHETIC ASSESSMENT / EVIDENCE REPLAY', font=font(14), fill=MUTED)
            d.text((44, 67), title, font=font(35, True), fill=WHITE)
            if kind.startswith('pbi-'):
                original = images[kind]
                if t < 4:
                    native = ImageOps.contain(original, (1190, 415))
                    im.paste(native, ((1280 - native.width) // 2, 130))
                else:
                    # A genuine screenshot crop, enlarged for readable controls.
                    crop = original.crop((225, 360, 1395, 795))
                    crop = ImageOps.contain(crop, (1190, 415))
                    im.paste(crop, ((1280 - crop.width) // 2, 130))
                d.text((44, 552), 'Original Desktop capture / detail enlarged after 4 s / observed 2026-11-02', font=font(14), fill=MUTED)
            elif kind in {'pipeline', 'failure', 'recovery'}:
                stages = ['SOURCES', 'BRONZE', 'SILVER', 'QUALITY', 'GOLD']
                active = min(1, int(progress * 2)) if kind == 'pipeline' else (1 if kind == 'failure' else min(4, 1 + int(progress * 4)))
                for i, stage in enumerate(stages):
                    x = 44 + i * 240
                    colour = '#773c46' if kind == 'failure' and i == 1 else '#1c756f' if i <= active else '#244151'
                    d.rounded_rectangle((x, 160, x + 215, 240), radius=12, fill=colour)
                    d.text((x + 19, 186), stage, font=font(21, True), fill=WHITE)
                    if i < 4:
                        d.text((x + 220, 183), '›', font=font(28), fill=TEAL)
                if kind == 'pipeline':
                    selected = events[:5][:max(1, min(4, int(progress * 5)))]
                elif kind == 'failure':
                    selected = [events[3], failure]
                else:
                    selected = [failure, resume, next(e for e in events if e['stage'] == 'gold')]
                for j, event in enumerate(selected):
                    y = 280 + j * 66
                    d.text((48, y), event['occurred_at'][11:23] + ' UTC', font=font(17), fill=MUTED)
                    d.text((270, y), event['stage'].upper() + ' / ' + event['status'].upper(), font=font(19, True), fill=TEAL if event['status'] != 'failed' else '#ffa1aa')
                    detail = json.loads(event['details'])
                    d.text((48, y + 27), str(detail), font=font(16), fill=WHITE)
                d.text((48, 563), 'Journal: ingestion-recovery.json / original event order, presentation timing compressed', font=font(14), fill=MUTED)
            else:
                if kind == 'intro':
                    rows = [('4 SOURCE FEEDS', 'Customer JSON / policy CSV / claims HTTP / payment ledger'), ('3 PROCESSING LAYERS', 'Bronze journal / validated Silver / financial Gold'), ('1 DELIVERY CHAIN', 'Python → SQL / dbt → Spark / Delta → Power BI')]
                elif kind == 'correction':
                    rows = [('QUARANTINE', correction['claim_id'] + ' / original ' + money(correction['original_cents'])), ('PROPOSE → REVIEW', correction['proposed_by'] + ' → ' + correction['reviewed_by']), ('APPROVED → REPLAYED', '+1 accepted claim / +' + money(correction['corrected_cents']) + ' incurred'), ('IMMUTABILITY', 'Original payload SHA-256 retained: ' + correction['original_digest'][:20] + '…')]
                elif kind == 'migration':
                    rows = [('SPARK / DELTA', f"{spark['first_run']['claims']:,} claims / exact row comparison and idempotent replay"), ('INDEPENDENT CONTROL', 'Warehouse reference matches first run and replay'), ('SEPARATE 7-TABLE MIGRATION', 'Missing / duplicate / schema negatives detected'), ('RESTORATION VERIFIED', 'One-cent corruption detected / version and backup restore passed')]
                else:
                    rows = [('NATIVE REPORT', 'Meridian-Assessment.pbix / 10 tables / 28 measures / 8 relationships'), ('REPRODUCE', 'python -m scripts.assessment --publish-local'), ('INSPECT', 'Architecture map / migration control room / dated evidence pack'), ('SCOPE', 'Local execution. No commercial deployment or measured labour-saving claim.')]
                for j, (label, value) in enumerate(rows):
                    y = 155 + j * 95
                    d.rounded_rectangle((44, y, 1235, y + 80), radius=12, fill='#1d3b4d')
                    d.text((64, y + 12), label, font=font(15, True), fill=TEAL)
                    d.text((64, y + 39), value, font=font(22), fill=WHITE)
            d.rounded_rectangle((32, 596, 1248, 683), radius=12, fill='#f0f7f6')
            d.multiline_text((52, 610), wrap(d, caption, 1160, font(22)), font=font(22), fill=NAVY, spacing=5)
            d.rectangle((0, 710, int(1280 * (start + t) / 124), 719), fill=TEAL)
            if frame == 0 or (kind.startswith('pbi-') and frame == 5 * fps):
                im.save(OUT / f'chapter-{start:03}.png')
            writer.send(im.tobytes())
        print(f'Rendered {start:03}-{end:03}: {title}', flush=True)
    writer.close()
    (OUT / 'chapters.json').write_text(json.dumps(captions, indent=2), encoding='utf-8')
    def stamp(sec):
        return f'00:{sec // 60:02}:{sec % 60:02}.000'
    (OUT / 'captions.vtt').write_text('WEBVTT\n\n' + '\n\n'.join(f'{stamp(c["start"])} --> {stamp(c["end"])}\n{c["caption"]}' for c in captions), encoding='utf-8')
    (OUT / 'transcript.txt').write_text('\n\n'.join(f'{c["start"]:03}s / {c["title"]}\n{c["caption"]}' for c in captions), encoding='utf-8')
    movie = OUT / 'meridian-assessment.mp4'
    probe = subprocess.run([imageio_ffmpeg.get_ffmpeg_exe(), '-i', str(movie), '-f', 'null', '-'], capture_output=True, text=True)
    assert probe.returncode == 0, probe.stderr
    (OUT / 'decode-verification.txt').write_text(probe.stderr, encoding='utf-8')
    inputs = ['assessment-latest.json', 'ingestion-recovery.json', 'source-correction.json', 'spark-job.json', 'lakehouse-assessment.json', 'powerbi-assessment-verification.json', *pbi['screenshots']]
    proof = {'assessment_run_id': manifest['run_id'], 'format': 'Evidence-based animated walkthrough; not a live screen recording', 'duration_seconds': 124, 'fps': fps, 'resolution': [1280, 720], 'audio': 'none; burned-in captions and WebVTT', 'full_video_decode_passed': True, 'inputs': {n: hashlib.sha256((EVIDENCE / n).read_bytes()).hexdigest() for n in inputs}, 'video_sha256': hashlib.sha256(movie.read_bytes()).hexdigest()}
    (OUT / 'provenance.json').write_text(json.dumps(proof, indent=2), encoding='utf-8')
    from zipfile import ZipFile, ZIP_DEFLATED
    web = ROOT / 'modernisation' / 'web'
    html = (web / 'walkthrough.html').read_text(encoding='utf-8')
    for old, new in [('/walkthrough/player.css', 'player.css'), ('/walkthrough/player.js', 'player.js'),
                     ('/walkthrough/film.mp4', 'meridian-assessment.mp4'), ('/walkthrough/captions.vtt', 'captions.vtt'),
                     ('/walkthrough/transcript.txt', 'transcript.txt'), ('/walkthrough/provenance.json', 'provenance.json')]:
        html = html.replace(old, new)
    html = html.replace('href="/#', 'href="http://127.0.0.1:8088/#')
    (OUT / 'index.html').write_text(html, encoding='utf-8')
    for name in ['player.css', 'player.js']:
        (OUT / name).write_bytes((web / name).read_bytes())
    with ZipFile(OUT.parent / 'meridian-walkthrough.zip', 'w', ZIP_DEFLATED) as archive:
        for path in sorted(OUT.iterdir()):
            archive.write(path, path.name)



if __name__ == '__main__':
    build()
