"""Bundle the PDF viewer locally. No third party scripts run on the attachment page."""
import base64
import gzip
import hashlib
import io
import os
from pathlib import Path
import tarfile
import time
from urllib.request import urlopen

URL = 'https://registry.npmjs.org/pdfjs-dist/-/pdfjs-dist-6.5.438.tgz'
SHA512 = 'vg8Pw1x+AFKy4AMDvhuWl5cOYV8d698UoEANoFFhc79hqXDnZQqnOXoxw3HG907WHOg1JYOvLhP756boddFxpA=='
DEST = Path(os.getenv('E3_LINE_PDF_DIR','/opt/e3-line-pdf'))


def install():
    for attempt in range(3):
        try:
            with urlopen(URL,timeout=35) as response:
                data = response.read(16000000)
            break
        except OSError:
            if attempt == 2:
                raise
            time.sleep(2**attempt)
    if hashlib.sha512(data).digest() != base64.b64decode(SHA512):
        raise ValueError('Invalid PDF viewer package')
    DEST.mkdir(parents=True,exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(data),mode='r:gz') as archive:
        for member in archive:
            path = member.name.removeprefix('package/')
            if path in ('legacy/build/pdf.min.mjs','legacy/build/pdf.worker.min.mjs','LICENSE'):
                path = Path(path).name
            elif not path.startswith(('cmaps/','standard_fonts/','wasm/','iccs/')):
                continue
            if member.isfile() and '..' not in Path(path).parts:
                target = DEST/path
                target.parent.mkdir(parents=True,exist_ok=True)
                target.write_bytes(archive.extractfile(member).read())
    for filename in ('pdf.min.mjs','pdf.worker.min.mjs','LICENSE'):
        assert (DEST/filename).stat().st_size
        if filename.endswith('.mjs'):
            (DEST/(filename+'.gz')).write_bytes(gzip.compress((DEST/filename).read_bytes(),mtime=0))


if __name__ == '__main__':
    install()
