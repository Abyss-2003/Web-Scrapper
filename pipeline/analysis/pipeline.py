"""Analyze a saved run without modifying the scraper's CSVs, state or merge manifest."""

from datetime import datetime, timezone
from pathlib import Path
import re
from types import SimpleNamespace

from vaderSentiment.vaderSentiment import SentimentIntensityAnalyzer

from collectors.common.window import TimeWindow, resolve_window
from pipeline.util import iso_to_ts, read_json, utc_now_iso
from .classify import classify
from .corpus import read_comments
from .groq import GroqClient, GroqError
from .pulse import summarize
from .storage import open_cache, youtube_records
from .vader_pulse import generate_pulse_insights
from .youtube import YouTubeClient


def _snapshot(folder, state, live=False):
    """Use the actual file the merger published, including its Excel-locked fallback."""
    manifest = {} if live else read_json(folder / 'merge_manifest.json') or {}
    merge = state.get('merge') or {}
    if manifest.get('run_id') and manifest['run_id'] != state['run_id']:
        raise ValueError('Merge manifest belongs to a different run.')
    if manifest.get('merged_at', '') > (merge.get('last_at') or '') or not merge:
        merge = manifest
    if merge.get('status') == 'error':
        raise ValueError('The last merge failed. Run pipeline merge before analysis.')
    if merge.get('status') in ('idle', 'running'):
        raise ValueError('No completed merge yet. Finish the merge before analysis.')
    path = (merge.get('outputs') or {}).get('comments')
    if path:
        name = Path(path.replace('\\', '/')).name
        if not re.fullmatch(r'comments_all(?:\.\d{6})?\.csv', name):
            raise ValueError('Unexpected comments filename in the merge output.')
        return folder / name, merge.get('merged_at') or merge.get('last_at')
    if not merge:
        if (folder / 'comments_all.csv').exists():
            return folder / 'comments_all.csv', None
        raise ValueError('No merged input found. Run pipeline merge before analysis.')
    return None, merge.get('merged_at') or merge.get('last_at')


def _window(task, state, merged_at):
    """Anchor rolling windows to the original collection, even when analyzing an older run."""
    params = task.get('params') or {}
    started = iso_to_ts(task.get('started_at') or state.get('created_at'))
    now = datetime.fromtimestamp(started, timezone.utc) if started else None
    window = resolve_window(params.get('date_from'), params.get('date_to'), params.get('days'), now)
    # A later manual merge should not bring newer YouTube reactions into a historical report.
    bounds = (window.end, iso_to_ts(merged_at), iso_to_ts(state.get('finished_at')))
    return TimeWindow(window.start, int(min(filter(None, bounds), default=0)))


def analyze_topic(topic, corpus, scorer, groq, cache, warnings, *, cycle=None):
    minimum = cycle.minimum if cycle else 1
    kept, scores, stats = classify(corpus, topic, scorer, groq, cache, warnings, minimum,
                                   getattr(cycle, 'on_batch', None), live=cycle is not None)
    metrics = kept.metrics(scorer, scores)
    local = generate_pulse_insights(metrics, topic, (t for group in kept.by_platform.values() for t in group))
    sample = kept.sample(len(kept)) if groq is not None else []
    try:
        pulse = summarize(groq, topic, sample, counts=metrics['sentimentCounts'], cache=cache,
                          allow_request=cycle is None or cycle.summary, live=cycle is not None)
    except GroqError as error:
        warnings.append(str(error))
        pulse = summarize(None, topic, [])
    summary_source = 'groq' if pulse['aiSummary'] else 'local'
    emotion_source = 'groq' if pulse['emotionBreakdown'] else 'local'
    for field, fallback in local.items():
        if not pulse.get(field):
            pulse[field] = fallback
    return {
        'topic': topic, 'generatedAt': utc_now_iso(),
        'source': 'vader+groq' if pulse['model'] or stats['groqClassified'] else 'vader',
        'summarySource': summary_source if kept else None, 'emotionSource': emotion_source if pulse['topEmotion'] else None,
        'sampleSize': len(sample) if pulse['model'] else 0, 'warnings': list(dict.fromkeys(warnings)),
        **metrics, **stats, **pulse,
    }


def preview_run(run_dir, state, groq, snapshots):
    """Score the latest complete merge using only committed labels and saved YouTube rows."""
    path, merged_at = _snapshot(Path(run_dir) / 'unified', state, live=True)
    parents = state.get('topic_parents') or {}
    topics = [t for t in state['topics'] if t not in parents]
    corpora = read_comments(path, state['run_id'], topics, parents)
    scorer = SentimentIntensityAnalyzer()
    # Reuse the same cache keys as full analysis without issuing provider requests.
    local = SimpleNamespace(minimum=float('inf'), summary=False)
    results = []
    with open_cache(Path(run_dir), False) as cache:
        for topic, corpus in corpora.items():
            if topic in snapshots:
                for record in snapshots[topic][1]:
                    corpus.add('youtube', record['text'])
            if corpus:
                results.append(analyze_topic(topic, corpus, scorer, groq, cache, [], cycle=local))
    return {'runId': state['run_id'], 'mergedAt': merged_at, 'topics': results}


def analyze_run(run_dir, state, env, *, offline=False, refresh=False, cycle=None):
    folder = Path(run_dir) / 'unified'
    path, merged_at = _snapshot(folder, state, live=cycle is not None)
    tasks = {}
    for task in state.get('tasks', {}).values():
        if task.get('closed') == 'removed':
            continue
        parent = task.get('parent_topic') or task['topic']
        if task['topic'] == parent and task.get('started_at'):
            if parent not in tasks or task['started_at'] < tasks[parent]['started_at']:
                tasks[parent] = task
    parents = state.get('topic_parents', {})
    topics = [t for t in state['topics'] if t not in parents]
    corpora = read_comments(path, state['run_id'], topics, parents)
    youtube = None if offline or cycle else YouTubeClient(env)
    groq = cycle.groq if cycle else (None if offline else GroqClient(env))
    scorer = SentimentIntensityAnalyzer()
    results = []
    with open_cache(Path(run_dir), refresh) as cache:
        # A large first merge can take many minutes to classify. Publish local
        # scores before any network calls, without replacing a resumed report.
        if (cycle and cycle.news.uri and not cycle.on_batch and cycle._previous is None
                and any(len(c) >= cycle.minimum for c in corpora.values())
                and not getattr(cycle.cp, 'resumed', False)):
            preview = []
            for topic, corpus in corpora.items():
                if corpus:
                    item = analyze_topic(topic, corpus, scorer, None, cache, [])
                    preview.append(dict(item, youtubeSource='pending', youtubeWindow=None))
            cycle.publish({'runId': state['run_id'], 'mergedAt': merged_at, 'topics': preview})
        for topic, corpus in corpora.items():
            task = tasks.get(topic, {})
            if not corpus and not task.get('started_at'):
                continue  # never spend quota on an untouched topic after Stop & save
            window = _window(task, state, cycle.until if cycle else merged_at)
            warnings = []
            if cycle:
                records, source, window = cycle.youtube_records(topic, window, warnings)
            else:
                records, source = youtube_records(Path(run_dir), topic, window, youtube, refresh, warnings)
            for record in records:
                corpus.add('youtube', record['text'])
            result = analyze_topic(topic, corpus, scorer, groq, cache, warnings, cycle=cycle)
            result['youtubeSource'] = source
            result['youtubeWindow'] = (None if source == 'offline' else
                                       {'from': window.start_iso, 'to': window.end_iso})
            results.append(result)
    if not results and cycle is None:
        raise ValueError('No collected topics to analyze. Run collection and merge first.')
    report = {'runId': state['run_id'], 'mergedAt': merged_at, 'topics': results}
    return report
