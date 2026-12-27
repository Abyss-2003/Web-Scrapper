"""Deterministic public reaction insights, following the BNN vaderPulse rules."""

import re


EMOTION_LEXICON = {
    'joy': 'happy great love excellent amazing wonderful glad delighted brilliant awesome good'.split(),
    'anger': 'furious angry hate outrageous unacceptable disgusting annoyed rage corrupt'.split(),
    'sadness': 'sad unfortunate disappointed regret sorrow depressing tragic heartbroken'.split(),
    'fear': 'afraid scared worried terrifying anxious threat danger panic'.split(),
    'surprise': 'shocked surprised unexpected unbelievable astonishing wow'.split(),
    'trust': 'reliable honest credible trust confident assured genuine agree'.split(),
}

TAKEAWAYS = {
    'very_positive': 'Support dominates these comments. Check which reasons supporters give most often.',
    'positive': 'Reactions lean supportive. Review the criticisms alongside the arguments in favour.',
    'divided': 'The audience is split. Present both perspectives without suggesting a consensus.',
    'mixed': 'Reactions are mixed. Focus follow-up reporting on concerns that recur across comments.',
    'muted': 'Most comments register as neutral. Check the language and context before inferring indifference.',
    'negative': 'Criticism outweighs support. Investigate the most frequently raised concerns.',
    'very_negative': 'Criticism dominates these comments. Prioritize a follow-up on the main objections.',
}


def score_text(text, scorer):
    text = (text or '').strip()
    return scorer.polarity_scores(text)['compound'] if text else 0


def analyze(text, scorer):
    compound = score_text(text, scorer)
    return {'compound': compound, 'score': compound if compound > 0.05 or compound <= -0.05 else 0}


def score_emotions(comments):
    counts = dict.fromkeys(EMOTION_LEXICON, 0)
    for text in comments:
        tokens = set(re.findall("[a-z']+", text.lower()))
        for emotion, words in EMOTION_LEXICON.items():
            counts[emotion] += len(tokens.intersection(words))
    total = sum(counts.values())
    if not total:
        return None, None
    # Match JS tie order and Math.round for nonnegative percentages.
    return max(counts, key=counts.get).title(), {k: (200 * v + total) // (2 * total) for k, v in counts.items()}


def emotion_examples(comments):
    examples, strengths = {}, {}
    for text in comments:
        tokens = set(re.findall("[a-z']+", text.lower()))
        for emotion, words in EMOTION_LEXICON.items():
            strength = len(tokens.intersection(words))
            if strength > strengths.get(emotion, 0):
                examples[emotion] = text
                strengths[emotion] = strength
    return examples


def tone_of(pos, neg):
    net = pos - neg
    if min(pos, neg) >= 25 and abs(net) < 20:
        return 'divided', 'sharply divided'
    if net >= 40:
        return 'very_positive', 'strongly positive'
    if net >= 15:
        return 'positive', 'mostly positive'
    if net <= -40:
        return 'very_negative', 'strongly critical'
    if net <= -15:
        return 'negative', 'mostly critical'
    if pos + neg < 40:
        return 'muted', 'largely neutral and muted'
    return 'mixed', 'mixed'


def generate_pulse_insights(metrics, topic, comments):
    total = metrics['totalComments']
    if not total:
        return dict(tone=None, aiSummary=None, keyTakeaway=None, topEmotion=None, emotionBreakdown=None)
    pos, neg, neutral = (metrics[key] for key in ('positivePct', 'negativePct', 'neutralPct'))
    tone, description = tone_of(pos, neg)
    top, breakdown = score_emotions(comments)
    subject = topic.strip() or 'this story'
    noun = 'comment' if total == 1 else 'comments'
    summary = (f'Across {total:,} public {noun} on "{subject}", the reaction is {description}. '
               f'{pos}% are positive, {neg}% critical and {neutral}% neutral.')
    themes = metrics['keywords'][:3]
    if themes:
        joined = ', '.join(themes[:-1]) + ' and ' + themes[-1] if len(themes) > 1 else themes[0]
        summary += f' Frequently mentioned terms include {joined}.'
    if top:
        summary += f' {top} is the most frequent emotion in the lexicon matches.'
    return dict(tone=tone, aiSummary=summary, keyTakeaway=TAKEAWAYS[tone], topEmotion=top,
                emotionBreakdown=breakdown)
