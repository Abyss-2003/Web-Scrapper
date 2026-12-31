"""Shared local Ollama client and query-filtering helpers for search query expansion."""

import json
import re
import unicodedata

from pipeline.analysis.http import ApiError, request_json

DEFAULT_OLLAMA_URL = 'http://127.0.0.1:11434'
DEFAULT_OLLAMA_MODEL = 'qwen2.5:3b'

STOP_WORDS = frozenset(
    "a an and are as at be been being but by can cant could did didnt do does doesnt done dont "
    "for from get gets got had has have having he her here hers him his how i if im in into is "
    "isnt it its itself just know let lets like live make makes made may me might more most much "
    "must my need needs new no nor not now of off on or our out over own people said say says see "
    "she should so some still such take takes taken taking than that thats the their them then "
    "there theres these they this those through to too under until up us very want wants was wasnt "
    "we were werent what whats when where which while who whom why will with wont would you your "
    "yours about above after again all also am among any anything anyone around away back because "
    "before below between both each else ever every everyone everything few give gives gave given "
    "giving go going gone good great inside keep keeps kept last many maybe might never next "
    "nothing once one only other others same several since something someone sometimes soon than "
    "today two use used using video watch well without year years yes yet".split()
)


def query_words(text):
    """Extract alphanumeric/Unicode words (preserving combining marks) from text."""
    return ''.join(ch if ch.isalnum() or unicodedata.category(ch).startswith('M') or ch in "'-"
                   else ' ' for ch in str(text or '')).split()


def normalize_query(text):
    return re.sub(r'[\W_]+', '', str(text or '').casefold())


def _is_stopword(word):
    folded = word.casefold()
    return folded in STOP_WORDS or folded.replace("'", '') in STOP_WORDS


def _token_in_text(token, text):
    if token.isascii() and len(token) <= 3:
        return bool(re.search(rf'\b{re.escape(token)}\b', text))
    return token in text


def ollama_config(env, *, url_keys=('OLLAMA_BASE_URL', 'OLLAMA_HOST'), model_keys=('OLLAMA_MODEL',)):
    """Resolve (base_url, model) from environment variables; both are '' when Ollama is not configured."""
    url = next((str(env.get(k) or '').strip().rstrip('/') for k in url_keys if str(env.get(k) or '').strip()), '')
    model = next((str(env.get(k) or '').strip() for k in model_keys if str(env.get(k) or '').strip()), '')
    if model and not url:
        url = DEFAULT_OLLAMA_URL
    elif url and not model:
        model = DEFAULT_OLLAMA_MODEL
    if url and not url.startswith(('http://', 'https://')):
        url = 'http://' + url
    return url, model


def _extract_content(response):
    if not isinstance(response, dict):
        return ''
    msg = response.get('message')
    if isinstance(msg, dict) and isinstance(msg.get('content'), str) and msg['content'].strip():
        return msg['content']
    choices = response.get('choices')
    if isinstance(choices, list) and choices:
        first = choices[0] if isinstance(choices[0], dict) else {}
        content = (first.get('message') or {}).get('content') if isinstance(first.get('message'), dict) else ''
        if isinstance(content, str) and content.strip():
            return content
    return ''


def filter_queries(raw_queries, topic, existing=(), *, max_total=4, min_words=1, max_words=8, allow_hashtag=False):
    """Sanitize Ollama-generated queries, keeping them anchored, non-generic, and deduplicated."""
    anchors = {w.casefold() for w in query_words(topic) if len(w) >= 3 and not _is_stopword(w)}
    seen = {q.casefold() for q in existing}
    seen_norm = {normalize_query(q) for q in existing}
    accepted = []
    for item in raw_queries or ():
        if not isinstance(item, str):
            continue
        cleaned = ' '.join(item.strip(' "\'`-•*0123456789.)(').split())[:100]
        if not cleaned:
            continue
        is_tag = allow_hashtag and cleaned.startswith('#') and ' ' not in cleaned and len(cleaned) >= 5
        tokens = query_words(cleaned.lstrip('#') if is_tag else cleaned)
        if not tokens:
            continue
        if not is_tag and not min_words <= len(tokens) <= max_words:
            continue
        if all(_is_stopword(w) or len(w) < 2 for w in tokens):
            continue
        key = cleaned.casefold()
        norm = normalize_query(cleaned)
        if key in seen or norm in seen_norm:
            continue
        # Keep non-ASCII translations freely; require ASCII variants to stay anchored to the topic.
        if cleaned.isascii() and anchors:
            lowered = key
            if not any(_token_in_text(anchor, lowered) for anchor in anchors):
                continue
        seen.add(key)
        seen_norm.add(norm)
        accepted.append(cleaned)
        if len(existing) + len(accepted) >= max_total:
            break
    return accepted


def generate_queries(topic, *, existing=(), count=4, context=None, url='', model='', prompt='',
                     request=request_json, min_words=1, max_words=8, allow_hashtag=False):
    """Ask a configured local Ollama model for JSON search queries, returning filtered strings (or [])."""
    if not url or not model or count <= 0:
        return []
    user_payload = {'topic': str(topic)[:300], 'already_included': list(existing), 'count': count}
    if context:
        user_payload['context'] = context
    payload = {
        'model': model,
        'stream': False,
        'options': {'temperature': 0.2},
        'format': {
            'type': 'object',
            'properties': {'queries': {'type': 'array', 'items': {'type': 'string'}}},
            'required': ['queries'],
        },
        'messages': [
            {'role': 'system', 'content': prompt},
            {'role': 'user', 'content': json.dumps(user_payload, ensure_ascii=False)},
        ],
    }
    response = request('POST', f'{url}/api/chat', json=payload, timeout=(2, 15))
    raw = json.loads(_extract_content(response))
    if not isinstance(raw, dict):
        raise ValueError('Ollama response was not a JSON object')
    return filter_queries(
        raw.get('queries') or [], topic, existing,
        max_total=len(existing) + count, min_words=min_words, max_words=max_words, allow_hashtag=allow_hashtag,
    )
