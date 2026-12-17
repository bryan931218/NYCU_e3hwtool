"""Short-lived LINE attachment viewer, independent of the browser's E3 cookies."""
import base64
import os
from pathlib import Path
import time
from urllib.parse import quote

from flask import Response, jsonify, render_template, request, send_from_directory

from e3_tracker.assignments.services.course_announcements import AnnouncementSessionExpired
from e3_tracker.assignments.services.course_insight_sources import document_sections
from e3_tracker.assignments.services.line_documents import FileUnavailable
from e3_tracker.assignments.services.line_reading import DEVICE_TTL


def attachment(name, body):
    ext = Path(name).suffix.lower()
    if ext in ('.pptx','.docx') and len(body) <= 8*1024*1024:
        try:
            coverage = {}
            pages = document_sections(body,ext,deadline=time.monotonic()+3,coverage=coverage)
            text = '\n\n'.join((label+'\n'+section).strip() for label,section in pages).strip()
            if text:
                return jsonify(preview=text[:130000],limited=bool(coverage or len(text)>130000),
                               data=base64.b64encode(body).decode())
        except Exception:
            pass  # The original is still available if there is no readable text.
    return Response(body,content_type='application/octet-stream',headers={'Content-Disposition':'attachment'})


def register_line_reading(app, reader, current_user):
    assets = Path(os.getenv('E3_LINE_PDF_DIR','/opt/e3-line-pdf')).resolve()
    cookie = '__Host-e3-line-reader'

    @app.get('/line/pdf/<path:filename>')
    def line_pdf_asset(filename):
        return send_from_directory(assets,filename,max_age=86400,
            mimetype='text/javascript' if filename.endswith('.mjs') else None)

    @app.get('/line/attachment')
    def line_attachment_page():
        return render_template('assignments/pages/line_attachment.html'),200,{
            'Cache-Control':'private, no-store','X-Robots-Tag':'noindex, nofollow'}

    @app.post('/line/attachment')
    def line_attachment_data():
        def error(message,status):
            return {'error':message},status,{'Cache-Control':'private, no-store'}
        payload = request.get_json(silent=True)
        if not isinstance(payload,dict) or any(not isinstance(payload.get(k),str)
                or len(payload[k])>limit for k,limit in (('grant',900),('pin',6))):
            return error('請從 LINE 重新開啟附件。',400)
        try:
            result = reader.redeem(payload['grant'],payload['pin'],request.cookies.get(cookie,''),current_user())
            if not result:
                return error('請輸入 LINE 附件卡片上的六位數驗證碼。',401)
            name, body, proof = result
            response = attachment(name,body)
            response.headers['Cache-Control'] = 'private, no-store'
            response.headers['X-Document-Name'] = quote(name,safe='')
            if proof:
                response.set_cookie(cookie,proof,max_age=DEVICE_TTL,secure=True,httponly=True,samesite='Strict')
            return response
        except FileUnavailable as exc:
            return error(str(exc) or 'E3 暫時無法提供這個檔案，請更新附件後重試。',410)
        except AnnouncementSessionExpired:
            return error('網站的 E3 登入已失效。請先回網站重新登入，再從 LINE 查詢附件。',409)
        except Exception:
            app.logger.warning('LINE attachment retrieval failed')
            return error('無法讀取這份附件，請稍後重新查詢。',502)
