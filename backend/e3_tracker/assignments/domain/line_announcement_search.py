"""Small local extractive search over the reader's already cached announcements."""
import math
import re
from collections import Counter

from .line_assistant import HW, SENSITIVE, compact, hw_match

# These expand recall, never turn a title, similar assignment or a negation into a decision.
TOPICS = (
    re.compile(r'延長|延期|延後|補交|遲交|晚交|展延|改期|順延|延到|延至|late submission|extension|extended', re.I),
    re.compile(r'上傳格式|繳交格式|檔案格式|檔名|命名|格式|pdf|zip|壓縮檔', re.I),
    re.compile(r'幾人一組|幾個人一組|分組|每組|組員|人一組|組隊|人數上限'),
    re.compile(r'點名|出席|缺席|出缺勤|attendance', re.I),
    re.compile(r'停課|不用上課|暫停上課|取消上課|不上課|補課|停上|調課'),
    re.compile(r'更正|勘誤|修訂|修正|訂正'),
)


def topic_for(query):
    return next((topic for topic in TOPICS if topic.search(query)), None)


def terms(text):
    value = compact(text)
    return set(zip(value, value[1:]))


def search(posts, query, scope, item=None):
    """Match a real assignment before ranking; rank literal excerpts with character-bigram TF-IDF."""
    assignment = item['title'] if item else query
    topic = topic_for(query)
    tagged = HW.search(assignment)
    words = terms(query)
    candidates = []
    counts = Counter()
    for post in posts:
        if str(post.get('course_id')) not in scope:
            continue
        title = str(post.get('title') or '')[:300]
        if SENSITIVE.search(title):
            continue
        body = str(post.get('content') or '')[:4000]
        if tagged:
            if not hw_match(assignment, title) and (HW.search(title) or not hw_match(assignment, body)):
                continue
        elif item and compact(assignment) not in compact(title):
            continue
        quote = ''
        if topic:
            for line in re.split(r'[\r\n]+|(?<=[。！？])', body):
                if not topic.search(line) or SENSITIVE.search(line) or len(line) > 200:
                    continue
                if tagged and not hw_match(assignment, line) and (
                        HW.search(line) or not hw_match(assignment, title)):
                    continue
                quote = line.strip()
                break
            if not quote and not topic.search(title):
                continue
        fields = terms(title + quote)
        counts.update(fields)
        candidates.append((post, quote, fields))
    size = len(candidates)

    def score(candidate):
        post, quote, fields = candidate
        relevance = sum(1 + math.log((size + 1)/(counts[t] + 1)) for t in fields & words)
        return bool(quote), relevance / math.sqrt(max(1, len(fields))), post.get('updated_ts') or 0

    if topic or tagged:
        candidates.sort(key=score, reverse=True)
    return [(post, quote) for post, quote, _ in candidates]
