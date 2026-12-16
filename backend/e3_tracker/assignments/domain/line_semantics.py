"""Offline intent matching using a quantized BGE Chinese encoder. No user input is cached."""
import logging
import os
import re
import threading
from pathlib import Path

# Contrast nearby intents. The model selects a read-only query, never an action or a deadline.
EXAMPLES = {
    'pending': ('我有哪些事還沒處理', '還欠哪些功課沒繳', '列出還沒完成的項目', '還有多少東西要弄',
                '有什麼要忙的嗎', '今天有東西要繳嗎', '有哪些功課沒寫完', '幫我盤點剩下的事情',
                '我欠老師哪些東西', '還有什麼沒弄好', '看看還有哪些事沒完成', '還欠老師多少功課'),
    'urgent': ('時間很少先處理哪一份比較好', '哪個最趕', '下一個要繳的是什麼', '什麼快要來不及了',
               '先寫哪個才好', '快到期的有哪些', '哪一門最急', '只剩一小時該先做什麼',
               '東西太多了不知道先做哪個', '請幫我安排優先順序', '最近應該優先處理什麼', '該從哪裡開始寫',
               '一堆事情不曉得從何開始', '我應該從哪個開始', '你推薦先搞定哪一科', '該先把什麼弄完'),
    'overdue': ('有錯過繳交時間的嗎', '哪些已經過期', '我有漏掉沒繳的嗎', '有沒有來不及交的',
                '我是不是忘了交什麼', '哪些已經遲交了'),
    'completed': ('做完了哪些', '我完成了什麼', '哪些我已經上傳了', '我繳過哪些東西', '交出去的有哪些'),
    'progress': ('目前進度如何', '這學期完成比例', '我總共做了多少還有多少沒做', '我的完成率多少',
                 '幫我看這學期的進度', '這樣算都交完了嗎', '我都做完了嗎',
                 '這禮拜已經做了幾份了', '我到目前做了多少了', '我這週完成了多少'),
    'submissions': ('班上多少同學繳了', '大家都交了嗎', '還有多少人跟我一樣沒繳', '交的人多不多',
                    '全班交了幾成', '我的有成功上傳嗎', '這份我有做完嗎', '有誰還沒交', '還有哪些人沒繳'),
    'due': ('什麼時候要繳', '最後期限是哪天', '還能拖多久', '我還有幾個小時', '還剩多少時間',
            '最晚幾點之前要完成', '幾號收', '還有時間嗎'),
    'news': ('老師最近說了什麼', '助教有交代什麼事情', '有沒有新消息', '課程最新通知',
             '老師有沒有發布新的訊息', '老師有說什麼嗎'),
    'files': ('把上課用的投影片給我', '課堂講義在哪裡', '我要下載教材', '幫我找老師上傳的檔案'),
    'help': ('你能做什麼', '你有什麼功能', '怎麼使用你', '你可以怎麼幫我'),
    'other': ('今天天氣好嗎', '今天吃什麼', '幫我算數學', '寫一個程式', '明天會下雨嗎', '你喜歡什麼',
              '你是誰', '幫我寫作業', '講一個笑話', '我好無聊', '現在幾點了', '想聊天', '股票會漲嗎'),
}
PAIRS = tuple((label, phrase) for label, phrases in EXAMPLES.items() for phrase in phrases)
ROOT = Path(os.getenv('E3_LINE_MODEL_DIR', '/opt/e3-line'))
_lock = threading.Lock()
_encoder = None
_failed = False


class Encoder:
    def __init__(self, root, *, rebuild=False):
        import numpy as np
        import onnxruntime as ort
        self.np = np
        self.vocab = {word: i for i, word in enumerate((root/'vocab.txt').read_text('utf8').splitlines())}
        config = ort.SessionOptions()
        config.intra_op_num_threads = 1
        config.inter_op_num_threads = 1
        config.enable_cpu_mem_arena = False
        self.session = ort.InferenceSession(str(root/'model_quantized.onnx'), sess_options=config,
                                            providers=['CPUExecutionProvider'])
        vectors = root/'intent_vectors.npy'
        self.examples = (np.load(vectors, allow_pickle=False) if not rebuild and vectors.exists()
                         else self.encode([phrase for _, phrase in PAIRS]))

    def tokens(self, text):
        ids = []
        for token in re.findall(r'[a-z0-9]+|[^\s]', text.lower()):
            if token in self.vocab:
                ids.append(self.vocab[token])
            else:
                ids.extend(self.vocab.get(('##' if i else '')+c, 100) for i,c in enumerate(token))
        return [101, *ids[:94], 102]

    def encode(self, phrases):
        np = self.np
        rows = [self.tokens(phrase) for phrase in phrases]
        ids = np.zeros((len(rows),max(map(len,rows))), dtype=np.int64)
        for index, row in enumerate(rows):
            ids[index,:len(row)] = row
        result = self.session.run(['last_hidden_state'], {
            'input_ids':ids, 'attention_mask':(ids != 0).astype(np.int64), 'token_type_ids':np.zeros_like(ids)
        })[0][:,0,:]
        return result / np.maximum(np.linalg.norm(result,axis=1,keepdims=True), 1e-9)

    def rank(self, text):
        similarities = self.examples @ self.encode([text])[0]
        scores = {}
        for (label, _), score in zip(PAIRS, similarities):
            scores.setdefault(label, []).append(float(score))
        return sorted(((sum(sorted(v,reverse=True)[:2])/2,k) for k,v in scores.items()), reverse=True)


def predict(text):
    global _encoder, _failed
    if _failed or not ROOT.is_dir() or len(text) < 3:
        return ''
    with _lock:
        try:
            if _encoder is None:
                _encoder = Encoder(ROOT)
            (score, label), (second, _), *_ = _encoder.rank(text)
        except Exception:
            logging.getLogger(__name__).warning('LINE local language model unavailable')
            _failed = True
            return ''
    return label if score >= .64 and score-second >= .018 else ''
