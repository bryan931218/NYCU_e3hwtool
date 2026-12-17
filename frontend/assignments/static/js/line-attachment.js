const el = id => document.getElementById(id)
let grant = location.hash.slice(1)
history.replaceState(null, '', location.pathname)
const status = el('status')
const form = el('verify')
const view = el('view')
const save = el('save')

async function showPdf(bytes) {
  const base = '/line/pdf/'
  const pdf = await import(base + 'pdf.min.mjs')
  pdf.GlobalWorkerOptions.workerSrc = base + 'pdf.worker.min.mjs'
  const file = await pdf.getDocument({
    data: bytes, isEvalSupported: false, useWasm: false,
    cMapUrl: base + 'cmaps/', cMapPacked: true, standardFontDataUrl: base + 'standard_fonts/',
    maxImageSize: 16000000
  }).promise
  let current = 1
  async function render(n) {
    el('prev').disabled = el('next').disabled = true
    const page = await file.getPage(n)
    const { width, height } = page.getViewport({scale:1})
    const scale = Math.min(Math.max(1250,view.clientWidth * 2)/width,Math.sqrt(5000000/(width*height)))
    const viewport = page.getViewport({scale})
    const canvas = document.createElement('canvas')
    canvas.width = Math.ceil(viewport.width)
    canvas.height = Math.ceil(viewport.height)
    await page.render({canvas,canvasContext:canvas.getContext('2d'), viewport}).promise
    view.replaceChildren(canvas)
    page.cleanup()
    current = n
    el('page').textContent = n + ' / ' + file.numPages
    el('prev').disabled = n === 1
    el('next').disabled = n === file.numPages
    document.querySelector('nav').hidden = file.numPages < 2
    window.scrollTo(0,0)
    status.hidden = true
  }
  el('prev').onclick = () => render(current - 1).catch(unavailable)
  el('next').onclick = () => render(current + 1).catch(unavailable)
  await render(1)
}

function unavailable() {
  status.hidden = false
  status.textContent = save.hidden ? '無法開啟，請回 LINE 重新查詢附件。' : '此檔案無法預覽，請點「下載原檔」用裝置開啟。'
}
async function openFile(pin) {
  if (!grant) return unavailable()
  form.hidden = true
  status.textContent = '正在讀取課程附件…'
  const response = await fetch(location.pathname, {
    method: 'POST', headers: {'Content-Type':'application/json',
      'X-CSRFToken':document.querySelector('meta[name="csrf-token"]').content},
    body: JSON.stringify({grant,pin}), cache:'no-store'
  })
  if (!response.ok) {
    const result = await response.json()
    status.textContent = result.error || '請從 LINE 重新開啟。'
    if (response.status === 401) {
      form.hidden = false
      el('pin').value = ''
      if (pin) status.textContent = '驗證碼不符，請確認使用這張附件卡片的驗證碼。'
    }
    return
  }
  grant = ''
  const name = decodeURIComponent(response.headers.get('X-Document-Name') || 'attachment')
  el('title').textContent = name
  const ext = name.split('.').pop().toLowerCase()
  const office = response.headers.get('Content-Type').includes('application/json') ? await response.json() : null
  const bytes = office ? Uint8Array.from(atob(office.data), c => c.charCodeAt(0)) : new Uint8Array(await response.arrayBuffer())
  const image = /^(png|jpe?g|gif|webp)$/.test(ext)
  const blob = new Blob([bytes],{type:image ? 'image/'+ext.replace(/^jpg$/,'jpeg') : ext === 'pdf' ? 'application/pdf' : 'application/octet-stream'})
  save.href = URL.createObjectURL(blob)
  save.download = name
  save.hidden = false
  if (ext === 'pdf') {
    await showPdf(bytes)
  } else if (image) {
    const img = new Image()
    img.alt = name
    img.src = save.href
    img.onerror = unavailable
    status.hidden = true
    view.append(img)
  } else if (office || /^(txt|md|csv|log)$/.test(ext)) {
    const text = document.createElement('pre')
    text.textContent = office ? office.preview : new TextDecoder().decode(bytes.slice(0,500000))
    view.append(text)
    status.textContent = office ? (office.limited ? '部分文字預覽' : '文字預覽，圖表及排版請看原檔') : '文字預覽'
    if (!office && bytes.length > 500000) status.textContent = '僅顯示前 500 KB'
  } else {
    unavailable()
  }
}
form.onsubmit = event => {
  event.preventDefault()
  openFile(el('pin').value).catch(unavailable)
}
openFile('').catch(unavailable)
