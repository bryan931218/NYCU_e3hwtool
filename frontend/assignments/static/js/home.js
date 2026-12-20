(() => {
  const root = document.documentElement;
  const byId = id => document.getElementById(id);
  const read = key => {
    try { return localStorage.getItem(key); } catch { return null; }
  };
  const save = (key, value) => {
    try { localStorage.setItem(key, value); } catch { /* Controls still work without storage. */ }
  };

  const theme = byId('homeThemeToggle');
  const applyTheme = value => {
    const dark = value !== 'light';
    root.dataset.theme = dark ? 'dark' : 'light';
    theme.title = dark ? '切換淺色模式' : '切換深色模式';
    theme.setAttribute('aria-label', theme.title);
    theme.setAttribute('aria-pressed', String(dark));
  };
  applyTheme(read('e3_theme'));
  theme.hidden = false;
  theme.addEventListener('click', () => {
    applyTheme(root.dataset.theme === 'dark' ? 'light' : 'dark');
    save('e3_theme', root.dataset.theme);
  });

  const date = byId('coverDate');
  function updateDate() {
    const now = new Date();
    const day = now.toLocaleDateString('sv-SE', { timeZone: 'Asia/Taipei' });
    const weekday = now.toLocaleDateString('zh-TW', { timeZone: 'Asia/Taipei', weekday: 'long' });
    date.dateTime = day;
    date.textContent = day.replaceAll('-', ' . ') + '　' + weekday;
    date.parentElement.hidden = false;
  }

  function updateVisibility() {
    root.classList.toggle('motion-paused', document.hidden);
    if (!document.hidden) updateDate();
  }
  document.addEventListener('visibilitychange', updateVisibility);
  updateVisibility();

  const scenes = [...document.querySelectorAll('[data-story]')].map(el => el.dataset.story);
  const key = 'e3_home_scenes';
  let recent = '';
  function changeScene() {
    // Deal all scenes once per round, including history restores and round boundaries.
    const used = (read(key) || recent).split(',').filter(name => scenes.includes(name));
    const choices = scenes.filter(name => name !== root.dataset.scene && name !== used.at(-1));
    let remaining = choices.filter(name => !used.includes(name));
    if (!remaining.length) {
      remaining = choices;
      used.length = 0;
    }
    const next = remaining[Math.floor(Math.random() * remaining.length)];
    root.dataset.scene = next;
    recent = [...used, next].join(',');
    save(key, recent);
  }
  changeScene();
  window.addEventListener('pageshow', event => {
    if (event.persisted) {
      updateDate();
      changeScene();
    }
  });
})();
