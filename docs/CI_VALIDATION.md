# Push 前驗證

GitHub 的 Backend validation 與 Security validation 使用 Python 3.12；本機也應在獨立的 Python 3.12 虛擬環境安裝及驗證。Pillow 13 不再支援 Python 3.10，不能使用舊環境的套件結果代替正式依賴的驗證。

在已啟用的 Python 3.12 虛擬環境中，從專案根目錄執行：

```sh
python -m pip install -r requirements-build.txt
python -m pip install -r requirements.txt "pip-audit>=2.10.1,<3"
python -m pip check
python -m unittest discover -s backend/tests -t backend
npm --prefix frontend test
python -m pip_audit
```

介面變更後，測試應驗證目前的使用方式：到期日與課程檢視分別檢查顯示、跳脫與操作權限，保留未選取課程列表的延遲載入。已保存的統計選擇以 Cookie 與頁面設定確認，不依賴已移除的文字元件。

安全套件版本在 `requirements-security-constraints.txt` 鎖定，建置工具在 `requirements-build.txt` 鎖定；更新時一併檢查 `requirements.txt` 的版本範圍，重跑完整測試與稽核。不要以略過測試或忽略漏洞讓檢查變綠。

Security validation 在依賴安裝成功且工作流程未取消時，即使測試失敗也會執行稽核，讓兩種問題同時可見；任一失敗仍會讓整個工作流程失敗。修正後的新提交會產生新檢查，歷史失敗紀錄不會被改寫。

## Pillow 暫時使用上游修補版本

Linux 建置使用 [Pillow 官方修補提交](https://github.com/python-pillow/Pillow/commit/f1d7ae17507a9131ee5f7599dd045a6ef4d40e08) 處理 CVE-2026-137940。安裝前請依 Dockerfile 備妥編譯所需的系統套件。requirements.txt 固定來源與 SHA-256。PyPI 查不到這個開發版本，Security validation 另以 OSV 查核實際安裝的版本。其他平台目前保留 13.0.0，尚未包含這項修補，不適合用來部署。

等 PyPI 提供修補後的正式版，將 requirements.txt 和 requirements-security-constraints.txt 改回所有平台共用的版本，移除額外的編譯套件和單獨的 OSV 步驟，再重新執行完整驗證。
