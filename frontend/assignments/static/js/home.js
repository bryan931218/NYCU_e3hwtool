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

  const pause = byId('pauseScene');
  let stopped = read('e3_home_paused') === '1';
  const updateMotion = () => {
    root.classList.toggle('motion-paused', stopped || document.hidden);
    root.classList.toggle('scene-stopped', stopped);
    pause.title = stopped ? '繼續播放動畫' : '暫停動畫';
    pause.setAttribute('aria-label', pause.title);
  };
  pause.addEventListener('click', () => {
    stopped = !stopped;
    save('e3_home_paused', stopped ? '1' : '0');
    updateMotion();
  });
  document.addEventListener('visibilitychange', updateMotion);
  updateMotion();

  const controls = document.querySelector('.scene-controls');
  const buttons = [...controls.querySelectorAll('[data-animation]')];
  const scenes = buttons.map(button => button.dataset.animation);
  const key = 'e3_home_scenes';
  let recent = '';
  function changeScene(requested) {
    // Use every scene once per round, avoiding a repeat across rounds or history restores.
    const used = (read(key) || recent).split(',').filter(name => scenes.includes(name));
    const available = scenes.filter(name => name !== root.dataset.scene && name !== used.at(-1));
    let options = available.filter(name => !used.includes(name));
    if (!options.length || used.includes(requested)) {
      options = available;
      used.length = 0;
    }
    const next = requested || options[Math.floor(Math.random() * options.length)];
    root.dataset.scene = next;
    for (const button of buttons) {
      button.setAttribute('aria-pressed', String(button.dataset.animation === next));
    }
    recent = [...used, next].join(',');
    save(key, recent);
  }

  changeScene();
  controls.hidden = false;
  for (const button of buttons) {
    button.addEventListener('click', () => {
      if (button.dataset.animation !== root.dataset.scene) changeScene(button.dataset.animation);
    });
  }
  window.addEventListener('pageshow', event => {
    if (event.persisted) changeScene();
  });
})();
