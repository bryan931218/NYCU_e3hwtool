"""Recognize documented exam dates in a single course's notices and outline."""

import re
import unicodedata

from .course_insights import (
    CANCEL, CHANGE, CLASS_CANCELLATION, EXAM_CLOCK_PREFIX, EXAMS, HISTORICAL, TIME_CHANGE, UNCERTAIN,
    _clock_change, _exam_key, _literal_date, compact_text, reconcile_analysis,
)
from .deadline_parser import CLOCK, ENGLISH, NAMED_CLOCK, NUMERIC, ORIGINAL, RELATIVE, ZONE


EXAM_TITLE = re.compile(
    r'(?:第\s*[一二三四五六七八九十\d]+\s*次\s*)?'
    r'(?:(?:團體|分組|小組|個人|個別)\s*)?'
    r'(?:(?:期中|期末)\s*(?:考試?|測驗|筆試|(?:實作|實機|上機)考)|'
    r'小考|補考|考試|測驗|筆試|(?:實作|實機|上機)考)'
    r'(?:\s*#?\s*\d{1,2}(?!\d|\s*[/.:年月-]))?'
    r'|\b(?:(?:first|second|third|fourth|fifth)\s+)?'
    r'(?:mid[\s-]*term(?:\s+exam(?:ination)?)?|final\s+exam(?:ination)?|quiz|exam(?:ination)?)\b'
    r'(?:\s*(?:\(\s*\d{1,2}\s*\)|#?\s*\d{1,2}(?!\d|\s*[/.:年月-])))?', re.I,
)
DATE_MARKER = re.compile(r'日期|考試時間|時間\s*[:：]|\b(?:date|time)\s*:', re.I)
DATE_CONNECTOR = re.compile(r'於|\bon\b|\bat\b', re.I)
TIME_RANGE = re.compile(r'^\s*(?:[~–—-]|to\b)\s*', re.I)
NON_SCHEDULE = re.compile(
    r'成績|配分|補交|複習|解答|訂正|檢討|考古題|報名|截止|發布日期|閱卷|查閱考卷|考卷查閱|'
    r'\b(?:grades?|grading|scores?|results?|solutions?|review|registration|deadline|answer key|published)\b', re.I,
)
DATE_PATTERNS = (NUMERIC, ENGLISH, RELATIVE)
PAST_EXAM = re.compile(r'成績|查閱|閱卷|考卷發還|\b(?:results?|scores?)\b', re.I)
NOT_CANCELLED = re.compile(
    r'取消(?:延期|延後|改期)|(?:不會|沒有|不|未)(?:被)?取消|'
    r'\b(?:not|never)\s+(?:be\s+)?cancel\w*|cancel\w* (?:the )?(?:extension|rescheduling)', re.I,
)


def _date_phrase(clause, date):
    tail = clause[date.end():]
    start = EXAM_CLOCK_PREFIX.match(tail)
    clock_start = start.end() if start else 0
    clock = CLOCK.match(tail, clock_start)
    explicit = clock and any(clock[key] for key in ('period', 'colon', 'unit', 'ampm'))
    if not explicit:
        clock = NAMED_CLOCK.match(tail, clock_start)
        explicit = bool(clock)
    time_phrase = ''
    if explicit:
        zone = ZONE.match(tail[clock.end():])
        end = clock.end() + (zone.end() if zone else 0)
        time_phrase = tail[:end]
    else:
        weekday = re.match(r'\s*[（(](?:週|星期)?[一二三四五六日天A-Za-z]{1,10}[）)]', tail)
        if weekday:
            time_phrase = weekday[0]
    return date[0] + time_phrase


def _end_time(tail, start):
    separator = TIME_RANGE.match(tail)
    if not separator:
        return ''
    value = tail[separator.end():]
    if re.match(r'12:00\s*NN\b', value, re.I):
        value = '12:00 PM'
    clock = CLOCK.match(value) or NAMED_CLOCK.match(value)
    end = _clock_change(clock[0].strip(), start) if clock else None
    return end if end and end > start else ''


def _kind(title):
    return next((kind for kind, pattern in EXAMS.items() if re.search(pattern, title, re.I)), 'exam')


def _topic(clause, fallback):
    labels = list(EXAM_TITLE.finditer(clause))
    if not labels:
        date_first = any(pattern.match(clause) for pattern in DATE_PATTERNS)
        date_connected = DATE_CONNECTOR.search(clause) and any(pattern.search(clause) for pattern in DATE_PATTERNS)
        return (fallback, 0) if fallback and (DATE_MARKER.search(clause) or date_first or date_connected) else ('', 0)
    specific = [label for label in labels if _kind(label[0]) != 'exam']
    label = (specific or labels)[0]
    if len(specific) > 1 and len({match[0].casefold() for match in specific}) > 1:
        return '', 0
    title = label[0].strip()
    if _kind(title) == 'exam' and _kind(fallback) in {'midterm', 'final'} and title != fallback:
        title = f'{fallback} {title}'
    return title, label.end()


def _notice_candidates(source, semester):
    if NON_SCHEDULE.search(source['title']):
        return
    fallback = EXAM_TITLE.search(source['title'])
    title_subject = fallback[0].strip() if fallback else ''
    for line in source.get('lines') or [source['text']]:
        clauses = re.split(r'[。；;！？]|(?<=[!?])\s+', line)
        for clause in clauses:
            clause = clause.strip()
            title, offset = _topic(clause, title_subject)
            if (not title or NON_SCHEDULE.search(clause) or HISTORICAL.search(clause)
                    or CLASS_CANCELLATION.search(clause) or clause not in source['text']):
                continue
            candidate = {'kind': _kind(title), 'title': title, 'quote': clause, 'source': source['id']}
            if UNCERTAIN.search(clause):
                yield candidate, False
                continue
            if CANCEL.search(clause) and not NOT_CANCELLED.search(clause):
                yield {**candidate, 'cancelled': True}, source['kind'] == 'announcements'
                continue

            dates = sorted((date for pattern in DATE_PATTERNS for date in pattern.finditer(clause)),
                           key=lambda date: date.start())
            dates = [date for date in dates if not ORIGINAL.search(clause[:date.start()])]
            changes = list(CHANGE.finditer(clause, offset))
            if changes:
                dates = [date for date in dates if date.start() >= changes[-1].end()] or dates
                if not dates and TIME_CHANGE.search(clause) and source['kind'] == 'announcements':
                    tail = clause[changes[-1].end():].lstrip(' :')
                    clock = CLOCK.match(tail) or NAMED_CLOCK.match(tail)
                    if clock and _clock_change(clock[0].strip(), '2000-01-01'):
                        yield {**candidate, 'date_phrase': clock[0].strip()}, True
                        continue
            if len(dates) != 1:
                if dates or DATE_MARKER.search(clause):
                    yield candidate, False
                continue
            date = dates[0]
            phrase = _date_phrase(clause, date)
            item = {**candidate, 'date_phrase': phrase}
            parsed = _literal_date(phrase, source, semester)
            if parsed and len(parsed) > 10:
                item['ends_at'] = _end_time(clause[date.start() + len(phrase):], parsed)
            yield item, bool(parsed)


def _ai_candidates(suggestions, sources, semester):
    for item in suggestions:
        if not isinstance(item, dict) or not all(isinstance(item.get(key), str)
                                                for key in ('source', 'title', 'kind', 'quote', 'date_phrase')):
            continue
        source = sources.get(item['source'])
        if not source or source['kind'] == 'activity' or NON_SCHEDULE.search(source['title']):
            continue
        quote = ' '.join(item['quote'].split())
        title, kind, phrase = item['title'].strip(), item['kind'], item['date_phrase'].strip()
        if (not 5 <= len(quote) <= 650 or not title or len(title) > 150 or len(phrase) > 100
                or kind not in EXAMS or _kind(title) != kind or not EXAM_TITLE.search(title)
                or quote not in source['text'] or NON_SCHEDULE.search(quote)):
            continue
        if not re.search(rf'(?<![A-Za-z0-9]){re.escape(quote)}(?![A-Za-z0-9])', source['text']):
            continue
        cancelled = item.get('cancelled') is True
        if cancelled:
            if not CANCEL.search(quote) or NOT_CANCELLED.search(quote):
                continue
        elif not phrase or not re.search(rf'(?<!\d){re.escape(phrase)}(?![\d:])', quote):
            continue
        elif not CHANGE.search(quote) and sum(len(list(pattern.finditer(quote))) for pattern in DATE_PATTERNS) > 1:
            continue
        event = {'source': source['id'], 'title': title, 'kind': kind, 'quote': quote,
                 'date_phrase': phrase, 'cancelled': cancelled}
        if not cancelled and (start := _literal_date(phrase, source, semester)) and len(start) > 10:
            event['ends_at'] = _end_time(quote[quote.index(phrase) + len(phrase):], start)
        yield event


def course_exam_schedule(sources, semester, *, suggestions=()):
    """Return supported dates and excerpts that still need a human reading."""
    sources = [{**source, 'id': str(index),
                'text': unicodedata.normalize('NFKC', source['text']),
                'lines': [unicodedata.normalize('NFKC', line) for line in source.get('lines', [])]}
               for index, source in enumerate(sources)]
    by_id = {source['id']: source for source in sources}
    candidates = []
    review = {}
    for source in sources:
        for candidate, certain in _notice_candidates(source, semester):
            if certain:
                candidates.append(candidate)
            else:
                quote = compact_text(candidate['quote'], 280)
                if quote:
                    review.setdefault((source['key'], quote), {
                        'title': candidate['title'], 'quote': quote,
                        'label': source['title'], 'url': source['url'],
                    })
    events = reconcile_analysis({'events': candidates}, sources, {}, {}, semester)['events']
    inferred = list(_ai_candidates(suggestions, by_id, semester))
    if inferred:
        events = reconcile_analysis({'events': inferred}, sources, events, {}, semester)['events']
        candidates.extend(inferred)
    # Unnumbered quiz notices can describe separate quizzes. Keep each distinct
    # dated instance when it has no change or cancellation wording.
    quizzes = {}
    if not any(candidate['kind'] == 'quiz' and (candidate.get('cancelled') or CHANGE.search(candidate['quote']))
               for candidate in candidates):
        for candidate in candidates:
            if candidate['title'].casefold() not in {'小考', 'quiz'}:
                continue
            source = by_id[candidate['source']]
            single = reconcile_analysis({'events': [candidate]}, [source], {}, {}, semester)['events'].get('quiz')
            if single:
                day = single['date'][:10]
                prior = quizzes.get(day)
                if not prior or (single['rank'], len(single['date'])) > (prior['rank'], len(prior['date'])):
                    quizzes[day] = single
    if quizzes:
        events.pop('quiz', None)
    entries = sorted([*events.values(), *quizzes.values()], key=lambda event: (event['cancelled'], event['date'], event['title']))
    activity_ends = {source['key']: source['ends_at'] for source in sources if source.get('ends_at')}
    notice_ends = {(by_id[item['source']]['key'], item['quote']): item['ends_at']
                   for item in candidates if item.get('ends_at')}
    for event in entries:
        end = activity_ends.get(event['source_key']) or notice_ends.get((event['source_key'], event['origin']['quote']))
        if end and not event['cancelled']:
            event['ends_at'] = end
    for source in sources:
        label = EXAM_TITLE.search(source['title'])
        if source['kind'] == 'announcements' and label and PAST_EXAM.search(source['title']):
            title = label[0].strip()
            key = _exam_key(title, _kind(title), source['title'])
            if key and key not in events and (key != 'quiz' or not quizzes):
                review.setdefault(('past', key), {
                    'title': title, 'quote': f'{title}的日期待確認。來源為考後公告。',
                    'label': source['title'], 'url': source['url'],
                })
    return entries, list(review.values())[:8]
