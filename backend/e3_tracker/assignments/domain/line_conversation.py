"""Resolve short follow-ups and the meaning of free-form requests before looking up facts."""
import re

from . import line_assistant as language
from .line_semantics import predict


def social(text):
    if re.fullmatch(r'(哈囉|哈嘍|嗨+|你好啊?|您好|早[安啊]?|午安|晚安|在嗎|hi+|hello|安安|嘿+)[呀啊嗎唷喔]*', text, re.I):
        return 'hello'
    if re.fullmatch(r'(感謝|謝謝|謝啦|謝了|多謝|thanks|感恩|好的|好喔|ok|收到)[你囉啦了喔呀]*', text, re.I):
        return 'thanks'
    if re.fullmatch(r'(?:請問|想問)?(?:你是誰|你會什麼|你(?:能|可以)(?:幫我)?(?:做什麼|幫什麼忙|怎麼幫我)|你有什麼功能|怎麼用|使用說明)[啊嗎呢]?', text):
        return 'help'
    return ''


def intent(text, ctx):
    """Semantic predictions only drive reads. Scheduling always requires an explicit request."""
    if text == '訊息過長，請分段':
        return 'long'
    if re.search('幫我代交|幫我寫作業', text):
        return 'unsupported'
    if re.search('提醒我|幫我提醒|幫我設.*提醒|叫我記得|通知我|記得叫我|設個提醒|設定提醒', text):
        return 'remind'
    if re.search('改成|換成|改到|改為', text) and ctx.get('start'):
        return 'remind'
    if language.FILES.fullmatch(text) or re.search(r'講義|投影片|教材|附件|簡報|pptx?', text, re.I):
        return 'files'
    if language.NEWS.search(text) or re.search('新消息|老師.*(?:說|交代)|助教.*(?:說|交代)', text):
        return 'news'
    if re.search('天氣|下雨|股票|成績|分數|考試|課表|吃什麼|現在幾點', text):
        return 'unsupported'
    if re.search('我(?:是不是|有沒有)?(?:都交完|全部交了|都繳完|都做完)', text):
        return 'progress'
    if re.search('大家|同學|有誰|幾成|剩幾人|多少人|班上|繳交率|多少個人', text) or language.SUBMISSIONS.search(text):
        return 'submissions'
    if re.search('進度|完成率|完成比例|做完了嗎|都交完|全部交了|都繳完|還差幾份|(?:做|寫|完成|繳|交)了(?:多少|幾份)', text):
        return 'progress'
    if re.search('逾期|過期|漏交|漏掉|錯過|忘.*交|來不及交', text):
        return 'overdue'
    if re.search('已完成|已繳|已交|交過哪些|做完了哪些|寫完的|繳過哪些', text):
        return 'completed'
    if re.search('先[寫弄忙做交繳把]|先處理|最[快趕急早]|下一份要交|優先|來不及|快.*(?:截止|到期|死線)|最迫切', text):
        return 'urgent'
    if re.search('多久|幾小時|剩幾天|還有時間嗎|何時|到幾點|什麼時候|幾點|幾號|哪天|最晚|剩多少時間', text):
        return 'due'
    if re.search('欠|還沒|待處理|未繳|沒弄|還要做|沒完成|還有啥|要幹嘛|未標期限|未設定期限', text):
        return 'pending'
    if re.fullmatch(r'(那|換|改看|看看|再看)?(下|上)(一)?(個|筆|份|項|件|題)[呢嗎]?', text) or text in ('再來呢','接下來呢'):
        return 'previous' if '上' in text else 'next_item'
    if re.fullmatch('還有嗎|還有呢|其他的呢|那其他呢|下頁|下一頁|看更多|更多', text):
        return 'more'
    if language.ordinal(text) is not None or language.POINTING.search(text):
        return 'selected'
    if language.HW.search(text) or re.fullmatch('(?:今天|本週|我的|這週)?(?:作業|待辦|未完成|未交|沒交|待繳)',text):
        return 'pending'
    question = re.sub(r'^(?:請問|請|麻煩|你可以|可以|能不能|幫我|看看|看一下|查一下)+', '', text)
    inferred = predict(question or text)
    if inferred == 'help' and language.QUERY.search(text):
        return 'pending'
    if inferred and inferred != 'other':
        return inferred
    if language.QUERY.search(text) or re.search('忙什麼|要做什麼', text):
        return 'pending'
    return inferred


def filename(text, courses):
    match = language.FILES.fullmatch(text)
    if match:
        return match[1]
    query = re.sub(r'^(?:老師|助教|我想|我需要|我|請|幫我|可以|給我|看看|打開|我要|找|一下|下載|能不能|把)+', '', text)
    query = re.sub(r'(的)?(?:上課用的|老師上傳的|上課的)?(?:講義|投影片|課件|檔案|簡報|教材|附件|pptx?)(?:在哪裡?|給我|呢|嗎|有嗎|在那裡?)*', '', query, flags=re.I)
    if len(courses) == 1 and not query:
        return next(iter(courses.values()))[:40]
    return query[:60]


def relative_time(due, now):
    seconds = int(due - now)
    hours, minutes = divmod(abs(seconds)//60, 60)
    days, hours = divmod(hours, 24)
    amount = ' '.join(f'{value} {unit}' for value,unit in ((days,'天'),(hours,'小時'),(minutes,'分鐘')) if value)
    return ('還剩 ' if seconds > 0 else '已超過期限 ') + (amount or '不到 1 分鐘')
