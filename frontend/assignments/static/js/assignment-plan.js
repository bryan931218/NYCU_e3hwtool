import { announcementDate } from './course-announcements.js';

const source = document.getElementById('assignment-plan-config');
if (source) mountPlan(document, JSON.parse(source.textContent));

export function mountPlan(root, config) {
  const field = id => root === document ? document.getElementById(id) : root.querySelector('#' + id);
  const list = field('assignmentPlans');
  if (list) {
    const status = field('planMessage');
    const api = async (method, body) => {
      const response = await fetch('/api/assignments/plans', {method, credentials: 'same-origin', headers: {'Content-Type': 'application/json'},
        signal: AbortSignal.timeout(60000), ...(body ? {body: JSON.stringify(body)} : {})});
      if (response.redirected) throw Error('請重新登入。');
      const data = await response.json();
      if (!response.ok || !data.ok) throw Error(data.error || '操作失敗，請稍後重試。');
      return data;
    };
    const show = (text, error = false) => {status.textContent = text; status.dataset.error = String(error);};
    const load = async () => {
      const data = await api('GET');
      list.replaceChildren();
      const items = data.items.filter(item => item.uid_hash === config.uid).sort((a, b) => a.start_ts-b.start_ts);
      list.dataset.empty = String(!items.length);
      if (!items.length) {list.textContent = '尚未安排'; return;}
      for (const item of items) {
        const row = document.createElement('div'); row.className = 'plan-list-row';
        const text = document.createElement('time');
        text.dateTime = new Date(item.start_ts * 1000).toISOString();
        text.textContent = announcementDate(item.start_ts);
        const cancel = document.createElement('button'); cancel.type = 'button'; cancel.className = 'btn'; cancel.textContent = '取消提醒';
        cancel.addEventListener('click', async () => {
          cancel.disabled = true;
          try {await api('DELETE', {id: item.id}); await load(); show('已取消提醒。' + (item.google_synced ? 'Google 日曆的提醒事件請自行刪除。' : ''));}
          catch (error) {show(error.message, true); cancel.disabled = false;}
        });
        row.append(text, cancel); list.append(row);
      }
    };
    const form = field('assignmentPlanForm');
    if (form) {
      const start = field('planStart');
      const google = field('planGoogle');
      const button = form.querySelector('[type="submit"]');
      const submitLabel = button.textContent;
      const local = timestamp => new Intl.DateTimeFormat('sv-SE', {timeZone: 'Asia/Taipei', year: 'numeric', month: '2-digit',
        day: '2-digit', hour: '2-digit', minute: '2-digit', hourCycle: 'h23'}).format(new Date(timestamp)).replace(' ', 'T');
      const now = Date.now();
      const dayMs = 86400000;
      const deadline = config.due_ts ? config.due_ts * 1000 : null;
      const minimum = Math.ceil((now + 30000) / 60000) * 60000;
      const maximum = Math.min(now + 370 * dayMs, deadline === null ? Infinity : deadline - 1);
      start.min = local(minimum);
      start.max = local(maximum);
      start.value = local(Math.min(now + 3600000, maximum));
      if (maximum < minimum) {
        start.disabled = button.disabled = true;
        show('作業即將截止，已無可選的提醒時間。', true);
      }
      const presets = [...form.querySelectorAll('[data-plan-offset]')].map(option => ({
        option, offset: Number(option.dataset.planOffset) * dayMs,
      }));
      const reminderTime = (offset, current) => Math.floor((deadline === null ? current + offset : deadline - offset) / 60000) * 60000;
      const isAvailableTime = (target, current) => !start.disabled && target >= current + 30000 && target <= maximum;
      const syncPresets = (current = Date.now()) => {
        for (const preset of presets) {
          const target = reminderTime(preset.offset, current);
          preset.option.disabled = !isAvailableTime(target, current);
          preset.option.setAttribute('aria-pressed', String(!preset.option.disabled && start.value === preset.selectedValue));
        }
      };
      for (const preset of presets) {
        preset.option.addEventListener('click', () => {
          const current = Date.now();
          syncPresets(current);
          if (preset.option.disabled) return;
          preset.selectedValue = local(reminderTime(preset.offset, current));
          start.value = preset.selectedValue;
          syncPresets(current);
        });
      }
      start.addEventListener('input', () => syncPresets());
      form.addEventListener('focusin', () => syncPresets());
      syncPresets();
      const customDays = field('planCustomDays');
      if (customDays) {
        const applyDays = field('planApplyDays');
        customDays.disabled = applyDays.disabled = start.disabled;
        const apply = () => {
          if (applyDays.disabled) return;
          const value = customDays.value.trim().normalize('NFKC');
          const days = Number(value);
          const current = Date.now();
          const target = reminderTime(days * dayMs, current);
          let error = '';
          if (!/^\d+$/.test(value) || !Number.isSafeInteger(days) || days < 1) {
            error = '請輸入大於 0 的整數天數。';
          } else if (!isAvailableTime(target, current)) {
            error = '這個天數換算出的時間已超出可設定範圍，請調整天數。';
          }
          customDays.setAttribute('aria-invalid', String(!!error));
          if (!error) {
            start.value = local(target);
            syncPresets(current);
          }
          show(error || '已套用自訂天數。', !!error);
        };
        applyDays.addEventListener('click', apply);
        customDays.addEventListener('keydown', event => {
          if (event.key !== 'Enter' || event.isComposing) return;
          event.preventDefault();
          apply();
        });
      }
      form.addEventListener('submit', async event => {
        event.preventDefault();
        if (button.disabled) return;
        button.disabled = true;
        try {
          const data = await api('POST', {...config, start_ts: Math.floor(new Date(`${start.value}:00+08:00`).getTime()/1000),
            google: !!google?.checked});
          show(data.message, !!data.calendar_error);
          button.textContent = data.calendar_error ? '重試日曆同步' : submitLabel;
          start.disabled = !!data.calendar_error;
          if (google) google.disabled = !!data.calendar_error || !config.google_linked;
          if (!data.calendar_error) config.request_id = crypto.randomUUID().replaceAll('-', '');
          await load();
        } catch (error) {show(error.message, true);}
        finally {button.disabled = false;}
      });
    }
    void load().catch(error => {
      list.textContent = '暫時無法載入提醒';
      show(error.message, true);
    });
  }
}
