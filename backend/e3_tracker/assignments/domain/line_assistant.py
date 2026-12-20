"""Local Traditional Chinese query parsing. Unknown times always use the native picker."""
import re
import unicodedata
from datetime import datetime, timedelta

from e3_tracker.platform.constants import TAIPEI_TZ

HELP = {'助理', '個人助理', 'E3助理', 'AI助理', '使用助理', '助理說明'}
CONTROL = {'開啟助理', '關閉助理', '清除對話', '取消這次設定'}
ORDINAL = re.compile(r'第([一二三四五六七八九兩\d])(?:個|份|筆|項|門|題|件|個的|項目|張|科|堂|(?=呢|$))')
HW = re.compile(r'(?:homework|hw|作業|lab|實驗|習題|報告)[ #_-]*0*(\d{1,4})(?!\d)', re.I)
NUMBER = '零一二三四五六七八九'
POINTING = re.compile(r'[這那](?:一?份|門|一?個(?!禮拜|星期|週|周|月|學期))|它')
FILES = re.compile(r'^(?:可以|請|能不能|麻煩|幫我|想|我要|我想)*(?:找|查|搜尋|看看|下載)(?:一下|找)?(.{0,60}?)(?:的)?(?:附件|檔案|投影片|講義|教材|簡報)$')
NEWS = re.compile('公告|延期|延長|遲交|晚交|延後|改期|補交|停課|更正|點名|出席|分組|幾人一組|幾個人一組|格式|檔名|補課|勘誤|不用上課')
SUBMISSIONS = re.compile('多少人|幾人|幾個人|繳交率|繳交人數|交了嗎|繳了嗎|有交嗎|有繳嗎|交了沒|繳了沒|交過嗎|繳過嗎|繳交狀態')
QUERY = re.compile('作業|到期|截止|幾點交|何時交|什麼時候交|要交|未交|沒交|待繳|待辦|逾期|未完成|已完成|已繳|已交|提醒我|幫我提醒|未標期限|未設定期限|還有什麼|還剩什麼')
SENSITIVE = re.compile('密碼|moodlesession|帳密|api.?key|password|https?://|登入失敗|無法登入|回報問題|客服|[\\w.+-]+@', re.I)


def normalize(value):
    return re.sub(r'[\s?？!！。，,～~]+', '', unicodedata.normalize('NFKC', value)).strip()


def command(raw):
    """Only reserve non-assistant traffic. Unknown questions go to the opted-in conversation."""
    if not isinstance(raw, str) or SENSITIVE.search(raw):
        return ''
    text = normalize(raw)
    if text in HELP | CONTROL:
        return text
    if re.match(r'(?i)^e3[a-z0-9_-]{12,}', text) or text.startswith(('綁定', '通知說明', '回報')) or re.search(
            '取消提醒|不要提醒|不用提醒|別提醒|提醒.*(?:失敗|沒有收到|收不到)|錯誤|異常|壞掉|登不進|無法使用|麻煩幫忙$', text):
        return ''
    if len(text) > 240:
        return '訊息過長，請分段'
    return text


def explicit(text):
    return text in HELP or any(p.search(text) for p in (ORDINAL, FILES, HW, NEWS, SUBMISSIONS, QUERY))


def compact(value):
    return re.sub(r'[\W_]+', '', unicodedata.normalize('NFKC', str(value or '')).casefold())


def course_matches(query, title):
    title = compact(re.sub(r'^(?:【[^】]*】)?[\d.\s-]*', '', title or ''))
    short = re.match(r'[\u4e00-\u9fff]{3,}', title)
    if short and short[0].endswith(('一', '二', '三')) and short[0][:-1] in query:
        return True
    words = re.findall(r'[\u4e00-\u9fff]{2,}|[a-z]{3,}', title)
    return any(word in compact(query) for word in words) or any(
        full in title and (alias in query or re.search(r'(?<![a-z])'+abbr+r'(?![a-z])', query, re.I))
        for full, alias, abbr in [('資料結構', '資結', 'ds'), ('計算機組織', '計組', 'co')])


def hw_match(query, title):
    def tags(text):
        for match in HW.finditer(text):
            label = re.split(r'[ #_\d-]', match[0])[0].lower()
            yield {'homework': 'hw', '作業': 'hw', '實驗': 'lab'}.get(label, label), int(match[1])
    return bool(set(tags(query)) & set(tags(title)))


def period(query, now):
    today = datetime.fromtimestamp(now, TAIPEI_TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    weekday = re.search(r'(下|本|這)?(?:個)?(?:星期|禮拜|週|周)([一二三四五六日天1-7])', query)
    if weekday:
        digit = weekday[2]
        index = int(digit)-1 if digit.isdigit() else '一二三四五六日'.index(digit.replace('天', '日'))
        offset = index - today.weekday()
        if weekday[1] == '下' or (not weekday[1] and offset < 0):
            offset += 7
        start = today + timedelta(days=offset)
        return start.strftime('%m/%d'), start.timestamp(), (start+timedelta(days=1)).timestamp()
    for label, pattern, offset, count in [
        ('週末', '週末|周末', (7 if re.search('下(?:個)?[週周]末', query) else 0)+5-today.weekday(), 2),
        ('大後天', '大後天', 3, 1), ('後天', '後天', 2, 1), ('明天', '明天|明晚|明早|明日', 1, 1),
        ('今天', '今天|今日|今晚|今早', 0, 1),
        ('下週', '下(?:一?個|一)?(?:星期|禮拜|週|周)', 7-today.weekday(), 7),
        ('本週', '(?:這|本)(?:個)?(?:星期|禮拜|週|周)', -today.weekday(), 7),
    ]:
        if re.search(pattern, query):
            start = today + timedelta(days=offset)
            return label, start.timestamp(), (start+timedelta(days=count)).timestamp()
    return '本學期', None, None


def ordinal(text):
    found = ORDINAL.search(text)
    value = found[1] if found else text if len(text) == 1 and text.isdecimal() else ''
    if value:
        return int(value) if value.isdecimal() else NUMBER.index(value.replace('兩','二'))
    return None


def reminder_time(text, now):
    """Accept unambiguous day + time only. Never silently roll a past time forward."""
    if re.search(r'週|星期|禮拜|下個|小時|分鐘|提前|[年月/]|(?<!今)日|[後前]提醒|點多|點半以|每天|大後天|每晚|凌晨|半夜|昨天|每隔', text):
        return None
    matches = list(re.finditer(
        r'(今天|明天|後天|今晚|明晚|明早|今日)?(早上|上午|下午|晚上|中午)?'
        r'([0-9]{1,2}|十[一二]?|[一二三四五六七八九兩])(?::([0-5]\d)|點(半|[0-5]?\d分?)?)', text))
    if len(matches) != 1:
        return None
    match = matches[0]
    day, ampm, hour, colon, minutes = match.groups()
    if re.search('今天|明天|後天|今晚|明晚|明早|今日', text[:match.start()]+text[match.end():]):
        return None
    if re.search(r'[\d一二三四五六七八九十]$', text[:match.start()]) or re.match(
            r'[\d一二三四五六七八九十半刻分]|以前|之後|之前', text[match.end():]):
        return None
    if not ampm:
        ampm = {'今晚': '晚上', '明晚': '晚上', '明早': '早上'}.get(day)
    if hour.isdecimal():
        h = int(hour)
    elif hour.startswith('十'):
        h = 10 + (NUMBER.index(hour[1]) if len(hour) == 2 else 0)
    else:
        h = NUMBER.index(hour.replace('兩', '二'))
    if ampm:
        if not 1 <= h <= 12 or (ampm == '中午' and h != 12):
            return None
        h = h % 12 + (12 if ampm in ('下午', '晚上', '中午') else 0)
    elif h > 23 or (1 <= h <= 12 and not colon):
        return None
    m = 30 if minutes == '半' else int(colon or (minutes or '0').rstrip('分'))
    if m >= 60:
        return None
    days = 2 if day == '後天' else 1 if day in ('明天', '明早', '明晚') else 0
    date = datetime.fromtimestamp(now, TAIPEI_TZ) + timedelta(days=days)
    return int(date.replace(hour=h, minute=m, second=0, microsecond=0).timestamp())
