const el = id => document.getElementById(id)
const params = new URLSearchParams(location.search)
const grant = el('grant').value || location.hash.slice(1)
const download = params.has('download') || !!el('grant').value
history.replaceState(null, '', location.pathname)
const status = el('status')
const form = el('verify')
const view = el('view')
const save = el('save')
const inLine = /\bLine\//i.test(navigator.userAgent)
const base = '/line/pdf/'
let engine

function preparePdf() {
  if (!engine) {
    const module = import(base + 'pdf.min.mjs')
    let worker
    try { worker = new Worker(base + 'pdf.worker.min.mjs', {type:'module'}) } catch {}
    engine = module.then(pdf => {
      pdf.GlobalWorkerOptions.workerSrc = base + 'pdf.worker.min.mjs'
      if (worker) pdf.GlobalWorkerOptions.workerPort = worker
      return pdf
    }).catch(() => { worker?.terminate(); return null })
  }
  return engine
}

async function showPdf(bytes) {
  const pdf = await preparePdf()
  if (!pdf) return unavailable()
  const file = await pdf.getDocument({
    data:bytes, isEvalSupported:false, useWasm:false,
    cMapUrl:base+'cmaps/', cMapPacked:true, standardFontDataUrl:base+'standard_fonts/',
    maxImageSize:16000000
  }).promise
  let current = 1
  async function render(n) {
    el('prev').disabled = el('next').disabled = true
    const page = await file.getPage(n)
    const {width,height} = page.getViewport({scale:1})
    const scale = Math.min(Math.max(920,view.clientWidth*2)/width,Math.sqrt(4000000/(width*height)))
    const viewport = page.getViewport({scale})
    const canvas = document.createElement('canvas')
    canvas.width = Math.ceil(viewport.width)
    canvas.height = Math.ceil(viewport.height)
    await page.render({canvas,canvasContext:canvas.getContext('2d'),viewport}).promise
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
  status.textContent = save.hidden ? '無法開啟，請回 LINE 重新查詢附件。' : '這個格式無法預覽，可儲存原檔後開啟。'
  if (!save.hidden) el('options').hidden = false
}

function saving(name,bytes,mime) {
  const file = new File([bytes],name,{type:mime})
  save.hidden = false
  save.onclick = () => { el('options').hidden = !el('options').hidden }
  if (!inLine) {
    el('direct').href = URL.createObjectURL(file)
    el('direct').download = name
    el('direct').hidden = false
  }
  try {
    if (navigator.share && navigator.canShare?.({files:[file]})) {
      el('share').hidden = false
      el('share').onclick = async () => {
        try { await navigator.share({files:[file],title:name}) }
        catch (error) {
          if (error.name !== 'AbortError') el('share').textContent = '無法分享，請改用瀏覽器下載'
        }
      }
    }
  } catch {}
  el('copy').onclick = async () => {
    const url = location.origin + location.pathname + '?download=1&openExternalBrowser=1#' + grant
    try {
      await navigator.clipboard.writeText(url)
      el('copy').textContent = '已複製，請貼到瀏覽器'
    } catch {
      const field = el('copyText')
      field.hidden = false
      field.value = url
      field.select()
      el('copy').textContent = '請長按下方連結複製'
    }
  }
  return file
}

function promptDownload(needsPin) {
  el('title').textContent = '下載課程附件'
  el('confirm').textContent = '下載原檔'
  el('grant').value = grant
  el('pinLabel').hidden = el('pin').hidden = !needsPin
  el('pin').required = needsPin
  form.hidden = false
  if (!needsPin) status.textContent = '已驗證，點下方按鈕儲存原檔。'
  form.onsubmit = () => {
    el('confirm').disabled = true
    status.textContent = '正在準備下載，請查看瀏覽器的下載項目。'
  }
}

async function openFile(pin) {
  if (!grant) return unavailable()
  form.hidden = true
  status.textContent = download ? '正在確認下載權限…' : '正在讀取課程附件…'
  const response = await fetch(location.pathname,{
    method:'POST',headers:{'Content-Type':'application/json',
      'X-CSRFToken':document.querySelector('meta[name="csrf-token"]').content},
    body:JSON.stringify({grant,pin,check:download}),cache:'no-store'
  })
  if (!response.ok) {
    const result = await response.json()
    status.textContent = result.error || '請從 LINE 重新開啟。'
    if (response.status === 401) {
      form.hidden = false
      el('pin').value = ''
      if (download) promptDownload(true)
    }
    return
  }
  if (download) return promptDownload(false)
  const name = decodeURIComponent(response.headers.get('X-Document-Name') || 'attachment')
  el('title').textContent = name
  const ext = name.split('.').pop().toLowerCase()
  if (ext === 'pdf') preparePdf()
  const previewSize = Number(response.headers.get('X-Preview-Bytes'))
  const bytes = new Uint8Array(await response.arrayBuffer())
  const image = /^(png|jpe?g|gif|webp)$/.test(ext)
  const mime = image ? 'image/'+ext.replace(/^jpg$/,'jpeg') : ({
    pdf:'application/pdf',txt:'text/plain',csv:'text/csv',zip:'application/zip',
    pptx:'application/vnd.openxmlformats-officedocument.presentationml.presentation',
    docx:'application/vnd.openxmlformats-officedocument.wordprocessingml.document'
  })[ext] || 'application/octet-stream'
  const file = saving(name,bytes.subarray(previewSize),mime)
  if (ext === 'pdf') {
    await showPdf(bytes)
  } else if (image) {
    const img = new Image()
    img.alt = name
    img.src = URL.createObjectURL(file)
    img.onerror = unavailable
    status.hidden = true
    view.append(img)
  } else if (previewSize || /^(txt|md|csv|log)$/.test(ext)) {
    const text = document.createElement('pre')
    text.textContent = new TextDecoder().decode(bytes.subarray(0,previewSize||500000))
    view.append(text)
    status.textContent = previewSize ? (response.headers.get('X-Preview-Limited') === '1'
      ? '部分文字預覽' : '文字預覽，圖表及排版請看原檔') : '文字預覽'
    if (!previewSize && bytes.length > 500000) status.textContent = '僅顯示前 500 KB'
  } else {
    unavailable()
  }
}
form.onsubmit = event => {
  event.preventDefault()
  openFile(el('pin').value).catch(unavailable)
}
if (status.dataset.failed === '1') {
  if (grant) promptDownload(true)
} else {
  if (!download && grant && params.has('pdf')) preparePdf()
  openFile('').catch(unavailable)
}
