// Rebuild the four matching LINE action areas with Node, Sharp and Microsoft JhengHei.
const path = require('node:path')
const sharp = require('sharp')
const art = [
  ['我的作業','#53e3ba',`
    <g transform="rotate(-10)">
      <rect x="-107" y="-134" width="218" height="276" rx="25" fill="#209781"/>
      <rect x="-107" y="-148" width="218" height="276" rx="25" fill="url(#mint)"/>
      <rect x="-80" y="-119" width="164" height="221" rx="10" fill="#fffdf3"/>
      <rect x="-47" y="-157" width="97" height="53" rx="15" fill="#314960"/>
      <path d="M-16-131h35" stroke="#97b9cb"/>
      <path d="M-49-58l10 11 20-23M-49-3l10 11 20-23" stroke="#17977e" fill="none"/>
      <path d="M5-56h49M5 0h49M-44 54h84" stroke="#708598" fill="none"/>
    </g>
    <g transform="translate(95 47) rotate(34)">
      <rect x="-22" y="-122" width="44" height="177" rx="9" fill="#ffd071"/>
      <path d="M-22-76h44M-20 53L0 96l21-43Z" fill="#fff1d4"/>
      <path d="M-22-91v-20q0-13 14-13H9q13 0 13 13v20Z" fill="#ff8564"/>
    </g>`],
  ['找附件','#99b5ff',`
    <g transform="rotate(-7)">
      <path d="M-142 92V-90q0-26 25-26h69l31 34h129q25 0 25 26V93Z" fill="#8096f6"/>
      <g transform="rotate(16)">
        <rect x="-79" y="-132" width="177" height="186" rx="9" fill="#fffdf6"/>
        <path d="M-48-90h91M-48-56h62" stroke="#8295ac"/>
      </g>
      <path d="M-142 98l16-116q2-21 25-21h243q19 0 16 19L140 98q-3 21-24 21h-234q-27 0-24-21Z" fill="url(#blue)"/>
      <path d="M-106-19h206" stroke="#d9e6ff" stroke-width="6"/>
      <path d="M-83 80h55" stroke="#495eb0"/>
    </g>
    <g transform="translate(77 74) rotate(-10)">
      <path d="M29 29l61 61" stroke-width="42"/><path d="M29 29l61 61" stroke="#ffcc6d" stroke-width="21"/>
      <circle r="64" fill="#fffdf8"/><circle r="42" fill="#a6e8ed" stroke-width="8"/>
      <path d="M-23 0q2-19 20-22" stroke="white" fill="none"/>
    </g>`],
  ['看公告','#ff9a7b',`
    <g transform="rotate(-17)">
      <path d="M-99 33l12 96q2 20 19 20h29q22 0 18-19L-39 33Z" fill="#86a1bc"/>
      <path d="M-18 63Q46 73 99 123V-120Q44-75-18-59Z" fill="#fff7e9"/>
      <path d="M-17 30Q54 35 97 54V117Q44 70-17 62Z" fill="#edcfbd" stroke="none"/>
      <path d="M-85-34h-40a35 35 0 0 0 0 70h40Z" fill="#99b1c7"/>
      <rect x="-109" y="-60" width="99" height="125" rx="19" fill="url(#coral)"/>
      <path d="M-82-30v39" stroke="#ffd4ad"/>
      <ellipse cx="99" rx="43" ry="126" fill="url(#coral)"/>
      <ellipse cx="104" rx="17" ry="81" fill="#7b3642" stroke-width="7"/>
      <path d="M174-42l22-18M177 0h32M174 42l22 18" stroke="#ffaf83"/>
    </g>`],
  ['設提醒','#ffcd72',`
    <g transform="rotate(10)">
      <path d="M-60 92l-37 55M61 92l37 55M0-94v-42M-22-138h44" stroke-width="24"/>
      <path d="M-60 92l-37 55M61 92l37 55M0-94v-42M-22-138h44" stroke="#adc2d6" stroke-width="10"/>
      <path d="M-147-65q-42-40 0-85 47-41 93 1Z M147-65q42-40 0-85-47-41-93 1Z" fill="url(#gold)"/>
      <circle r="132" fill="url(#gold)"/>
      <circle r="101" fill="#fff9e9" stroke-width="9"/>
      <path d="M0-77v6M-77 0h6M77 0h-6M0 77v-6" stroke="#7c8c9b"/>
      <path d="M-38-42L0 0l45-36" fill="none" stroke-width="15"/>
      <path d="M0 0l-18 55" stroke="#e76a46" stroke-width="7"/>
      <circle r="12" fill="#fc8266" stroke-width="6"/>
    </g>`]
]
const gradients = [['mint','#8df9ce','#46cbb3'],['blue','#bdceff','#768eef'],['gold','#ffe88e','#ffaa36'],['coral','#ffa177','#f06457']]
  .map(([id,a,b]) => `<linearGradient id="${id}" x2="0.4" y2="1"><stop stop-color="${a}"/><stop offset="1" stop-color="${b}"/></linearGradient>`).join('')
const items = art.map(([label,color,icon],i) => `
  <g transform="translate(${312.5+i*625},327)">
    <circle r="223" fill="${color}" opacity=".043"/>
    <circle r="200" fill="${color}" opacity=".06"/>
    <ellipse cy="166" rx="134" ry="15" fill="#091226" opacity=".58"/>
    <g fill="${color}" transform="scale(${i%2 ? -1:1} 1)">
      <path d="M-189-135q4 29 28 32-24 3-28 32-4-29-28-32 24-3 28-32Z"/>
      <circle cx="184" cy="-92" r="9"/><circle cx="-178" cy="88" r="6"/>
      <path d="M169 106q3 15 17 17-14 3-17 17-3-14-17-17 14-2 17-17Z"/>
    </g>
    <g stroke="#091529" stroke-width="11" stroke-linecap="round" stroke-linejoin="round">${icon}</g>
    <text x="0" y="368" text-anchor="middle" font-family="Microsoft JhengHei, sans-serif" font-size="104" font-weight="700" letter-spacing="6" fill="#f2f8ff">${label}</text>
  </g>`).join('')
const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="2500" height="843" viewBox="0 0 2500 843">
  <defs>
    ${gradients}
    <linearGradient id="ink" x2=".2" y2="1"><stop stop-color="#1b3049"/><stop offset="1" stop-color="#101d31"/></linearGradient>
    <pattern id="dots" width="40" height="40" patternUnits="userSpaceOnUse"><circle cx="20" cy="20" r="2.3" fill="#c9e7ff" opacity=".12"/></pattern>
  </defs>
  <rect width="2500" height="843" fill="url(#ink)"/><rect width="2500" height="843" fill="url(#dots)"/>
  <path d="M625 139v560M1250 139v560M1875 139v560" stroke="#a2c4ee" stroke-width="3" opacity=".19"/>
  ${items}
</svg>`
sharp(Buffer.from(svg)).png({compressionLevel:9}).toFile(path.join(__dirname,'rich-menu.png'))
  .then(({width,height,size}) => console.log({width,height,size}))
  .catch(error => { console.error(error); process.exitCode=1 })
