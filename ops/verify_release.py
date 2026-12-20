"""Read-only GitHub check independent of the two deployment gates on the VM."""
import json
import os
from pathlib import Path
import subprocess
import time
from urllib.request import Request, urlopen

if __package__:
    from .gcp_autodeploy import HOSTNAME, SHA, main_revision, validation_results
else:
    from gcp_autodeploy import HOSTNAME, SHA, main_revision, validation_results


def live_release():
    request = Request(f'https://{HOSTNAME}/healthz', headers={'Cache-Control': 'no-cache'})
    with urlopen(request, timeout=8) as response:
        data = json.load(response)
    if not isinstance(data, dict) or data.get('status') != 'ok':
        return None
    release = str(data.get('release'))
    return release if len(release) == 12 and all(c in '0123456789abcdef' for c in release) else None


def verify(revision):
    if not SHA.fullmatch(revision):
        raise ValueError('Invalid revision')
    target = revision[:12]
    deadline = time.monotonic() + 16 * 60
    approved = False
    last = None
    matched = False
    while time.monotonic() < deadline:
        try:
            if main_revision() != revision:
                return True, f'新版已取代 {target}，改由新版檢查正式站。'
            if not approved:
                results = validation_results(revision, token=os.getenv('GH_TOKEN'))
                failed = [name for name, state in results.items() if state not in ('waiting', 'success')]
                if failed:
                    return False, f'{target} 未通過 {", ".join(failed)}，Google Cloud 保留原版。'
                if all(state == 'success' for state in results.values()):
                    approved = True
                    deadline = time.monotonic() + 16 * 60
                    print(f'{target} 已通過兩項驗證，等待主機部署。', flush=True)
                else:
                    print(f'{target} 等待 GitHub 驗證。', flush=True)
            if approved:
                last = live_release()
                if last == target and matched:
                    return True, f'正式站連續兩次健康檢查通過，已上線 {target}。'
                matched = last == target
                print(f'正式站 {last or "未就緒"}，預期 {target}。', flush=True)
        except (ValueError, KeyError, OSError, subprocess.SubprocessError) as exc:
            matched = False
            print(f'暫時無法核對版本，將重試 ({type(exc).__name__})。', flush=True)
        time.sleep(12 if matched else 30)
    if not approved:
        return False, f'{target} 等待 GitHub 驗證逾時，請查看 Backend 和 Security validation。'
    return False, (f'{target} 已通過驗證，正式站尚未穩定切換，最後讀取 {last or "無回應"}。'
                   '請在 Google Cloud 檢查 e3-autodeploy.service 與 autodeploy-build.log。')


if __name__ == '__main__':
    ok, message = verify(os.environ['GITHUB_SHA'])
    print(('' if ok else '::error::') + message)
    with Path(os.environ['GITHUB_STEP_SUMMARY']).open('a', encoding='utf-8') as output:
        print(message, file=output)
    raise SystemExit(0 if ok else 1)
