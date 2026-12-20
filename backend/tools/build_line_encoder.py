"""Fetch fixed public model files when building the container. Never run on requests."""
import hashlib
import os
from pathlib import Path
import sys
import time
from urllib.request import urlopen

MODEL = 'https://huggingface.co/Xenova/bge-small-zh-v1.5/resolve/75c43b069aac4d136ba6bc1122f995fedcfd2781/'
LICENSE = 'https://raw.githubusercontent.com/FlagOpen/FlagEmbedding/c086741f5e117b7b8ce1745ea00b6c262f281a01/LICENSE'
ASSETS = {
    MODEL+'onnx/model_quantized.onnx': '15b717c382bcb518ba457b93ea6850ede7f4f1cd8937454aa06972366cd19bcc',
    MODEL+'vocab.txt': '45bbac6b341c319adc98a532532882e91a9cefc0329aa57bac9ae761c27b291c',
    LICENSE: '587a673933425dbc36ec61268d3b954051b2d3ef3c9b322ede357976055ffdd5',
}


def install(directory):
    directory.mkdir(exist_ok=True, parents=True)
    for url, expected in ASSETS.items():
        dest = directory/url.rsplit('/', 1)[1]
        if dest.is_file() and hashlib.sha256(dest.read_bytes()).hexdigest() == expected:
            continue
        for attempt in range(3):
            try:
                with urlopen(url, timeout=35) as response:
                    data = response.read(25_000_000)
                if hashlib.sha256(data).hexdigest() != expected:
                    raise ValueError('Unexpected LINE assistant model digest')
                dest.write_bytes(data)
                break
            except OSError:
                if attempt == 2:
                    raise
                time.sleep(2 ** attempt)


if __name__ == '__main__':
    install(Path(os.environ.get('E3_LINE_MODEL_DIR', '/opt/e3-line')))
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]/'e3_tracker'/'assignments'/'domain'))
    from line_semantics import Encoder, ROOT
    encoder = Encoder(ROOT, rebuild=True)
    if encoder.rank('課程最新通知')[0][1] != 'news':
        raise RuntimeError('Local LINE model failed its smoke test')
    encoder.np.save(ROOT/'intent_vectors.npy', encoder.examples, allow_pickle=False)
