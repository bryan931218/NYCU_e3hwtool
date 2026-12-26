"""A single Taipei-day brief, built solely from one account's synchronized data."""
from datetime import datetime, timedelta
from urllib.parse import urljoin

from e3_tracker.platform.constants import TAIPEI_TZ
from .course_files import course_display_name
from .notifications import active_assignments, notification_text

WEEK = '一二三四五六日'
DAILY_KEYS = ('line_daily', 'daily_time', 'daily_quiet')
# Changes to the brief or the sidebar never change assignment delivery schedules.
NO_RESCHEDULE_KEYS = (*DAILY_KEYS, 'show_unread_counts')


def window(prefs, now):
    """Allow a short catch-up after a worker restart, never yesterday's report."""
    if not prefs.get('line_enabled') or not prefs.get('line_daily'):
        return None
    local = datetime.fromtimestamp(now,TAIPEI_TZ)
    hour, minute = map(int,prefs['daily_time'].split(':'))
    start = local.replace(hour=hour,minute=minute,second=0,microsecond=0).timestamp()
    midnight = (local+timedelta(days=1)).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()
    end = min(midnight,start+3600)
    if start <= now < end and prefs.get('_daily_since',0) < start+60:
        return local.date().isoformat(),end


def brief(result, semester, uid_for, ignored, todos, news, stamp, now, sync_error=None):
    local = datetime.fromtimestamp(now,TAIPEI_TZ)
    midnight = local.replace(hour=0,minute=0,second=0,microsecond=0)
    def at(ts):
        return datetime.fromtimestamp(ts,TAIPEI_TZ)
    def day(ts):
        return (at(ts).date()-local.date()).days

    scope = {str(c['id']) for c in result.get('courses',[]) if c.get('semester_key')==semester}
    items = active_assignments(result,semester,uid_for,ignored)
    entries = [(k,v) for k,v in items.items()]
    entries.extend((None,{**item,'course_title':item['course']}) for item in todos)
    dated = sorted([(k,x) for k,x in entries if x.get('due_ts')],key=lambda pair:pair[1]['due_ts'])
    upcoming = [(k,x) for k,x in dated if x['due_ts']>now]
    late = [x for _,x in dated if now-86400 < x['due_ts'] <= now]
    counts = [0]*7
    for _,x in upcoming:
        offset = day(x['due_ts'])
        if offset<7:
            counts[offset]+=1
    unread = sorted([p for p in news.get('items',[]) if str(p.get('course_id')) in scope
                     and not p.get('read_at') and now-86400 < (p.get('updated_ts') or 0) <= now],
                    key=lambda p:p['updated_ts'],reverse=True)
    def label(i):
        dt = midnight+timedelta(days=i)
        return ('今天','明天','後天')[i] if i<3 else f'{dt.month}/{dt.day} 週{WEEK[dt.weekday()]}'
    highlights = []
    for key,item in upcoming[:3]:
        due = at(item['due_ts'])
        offset = day(item['due_ts'])
        if offset>=7 and highlights:
            break
        minutes = max(1,int((item['due_ts']-now+59)//60))
        remaining = f' · 剩 {minutes} 分' if minutes<=120 else ''
        highlights.append(dict(key=key,when=f"{label(offset)} {due:%H:%M}{remaining}",
            title=notification_text(item.get('title'),58),
            course=notification_text(course_display_name(item['course_title']),32) if item.get('course_title') else '',
            personal=bool(item.get('personal_due')),today=offset==0))
    busy = max(counts[1:])
    if busy>=2 and busy>counts[0]:
        i = counts[1:].index(busy)+1
        insight = f'{label(i)}有 {busy} 件到期，今天可以先做一件。'
    elif counts[0]:
        insight = f'今天還有 {counts[0]} 件到期，先看最早的一件。'
    elif sum(counts):
        insight = f'接下來 7 天還有 {sum(counts)} 件待處理。'
    else:
        insight = '目前清單中，未來 7 天沒有已排定的期限。'
    missing = not stamp or not scope
    stale = missing or sync_error or result.get('errors') or now-stamp>3600
    if stale and not sum(counts):
        insight = '作業資料待更新，請先確認最新期限。'
    details = []
    if late:
        details.append(f"近 24 小時已過期限 {len(late)} 件 · {notification_text(late[-1].get('title'),36)}"
                       + ('（個人期限）' if late[-1].get('personal_due') else ''))
    if len(entries)>len(dated):
        details.append(f'另有 {len(entries)-len(dated)} 份作業未標期限')
    if unread:
        course = course_display_name(unread[0]['course_title'])+'｜' if unread[0].get('course_title') else ''
        details.append(f"近 24 小時未讀公告 {len(unread)} 則 · {notification_text(course+str(unread[0].get('title') or ''),52)}")
    freshness = f"作業同步 {at(stamp):%m/%d %H:%M}" if stamp else '尚無作業同步紀錄'
    if stale:
        freshness += ' · 請重新登入更新' if sync_error else ' · 資料可能不完整，請更新'
    if unread and news.get('fetched_at'):
        freshness += f"\n公告同步 {at(news['fetched_at']):%m/%d %H:%M}"
    return dict(date=f'{local.month}/{local.day} 週{WEEK[local.weekday()]}',counts=counts,
                labels=['今',*[WEEK[(local.weekday()+offset)%7] for offset in range(1,7)]],
                insight=insight,highlights=highlights,details=details,stale=bool(stale),
                freshness=freshness,important=bool(sum(counts[:3]) or late or unread),
                news=bool(unread),available=bool(scope or entries or unread))


def message(report, home, preview=False):
    """Keep the lock-screen preview free of course names and titles."""
    def text(value,size='sm',color='#243853',**extra):
        return {'type':'text','text':value,'size':size,'color':color,'wrap':True,**extra}
    def box(layout,contents,**extra):
        return {'type':'box','layout':layout,'contents':contents,**extra}
    def uri(label,path):
        return {'type':'uri','label':label,'uri':urljoin(home,path)}
    def command(label,value=None):
        return {'type':'message','label':label,'text':value or label}
    def button(action,primary=False):
        return {'type':'button','height':'sm','style':'primary' if primary else 'link',
                'color':'#087966','action':action}
    counts = report['counts']
    title = 'E3 日報' + (' · 預覽' if preview else '')
    header = box('vertical',[
        box('horizontal',[text(title,'sm','#9AE7D6',weight='bold',flex=2),
            text(report['date'],'sm','#E3EEF8',align='end')]),
        text(f"今天 {counts[0]} 件   明天 {counts[1]} 件",'xl','#FFFFFF',weight='bold',margin='md'),
        text(report['insight'],'sm','#D7E4EE',margin='sm')
    ],backgroundColor='#182E48',paddingAll='18px')
    strip = []
    for i,(day,n) in enumerate(zip(report['labels'],counts)):
        fg,bg = (('#FFFFFF','#087966') if i==0 else ('#994423','#FFEDDD') if n>=2
                 else ('#243853','#EDF3F7') if n else ('#708193','#F4F7F9'))
        strip.append(box('vertical',[text(day,'xs',fg,align='center'),
            text(str(n),'md',fg,align='center',weight='bold')],flex=1,backgroundColor=bg,
            paddingTop='6px',paddingBottom='6px',cornerRadius='8px'))
    body = [text('未來七天 · 每日到期件數','xs','#536A80',weight='bold'),
            box('horizontal',strip,spacing='xs')]
    for item in report['highlights']:
        label = ('個人期限' if item['personal'] else '自訂待辦' if not item['key'] else '')
        subtitle = ' · '.join(filter(None,[item['course'],label]))
        rows = [text(item['when'],'xs','#A34222' if item['today'] else '#087966',weight='bold'),
                text(item['title'] or '未命名項目','md',weight='bold',maxLines=2)]
        if subtitle:
            rows.append(text(subtitle,'xs','#617486',maxLines=1))
        path = '/assignments/plan?uid='+item['key'] if item['key'] else '/'
        body.extend([{'type':'separator','color':'#E2E9EF'},box('vertical',rows,spacing='xs',action=uri('查看項目',path))])
    if report['details']:
        body.append({'type':'separator','color':'#E2E9EF'})
        body.extend(text(line,'sm','#415871') for line in report['details'])
    body.append(text(report['freshness'],'xs','#994423' if report['stale'] else '#617486'))
    actions = [button(uri('作業總覽','/'),True),button(command('設提醒','設定作業提醒'))]
    footer = [box('horizontal',actions,spacing='sm')]
    more = [button(command('日報設定'))]
    if report['news']:
        more.insert(0,button(uri('看公告','/courses/announcements')))
    footer.append(box('horizontal',more))
    return {'type':'flex','altText':f"{title}｜{report['date']}，點開查看期限與本週安排",
            'contents':{'type':'bubble','size':'mega','header':header,
            'body':box('vertical',body,spacing='md',paddingAll='16px'),
            'footer':box('vertical',footer,spacing='xs',paddingTop='0px')}}
