# pairwise-download-manager-speed

## 领域

应用开发

## 主题

下载管理器限速与断点续传

## 说明

限速按在途生效、续传按能力探测、回调按任务标识。

## 目录

- `desktop/__init__.py`
- `desktop/dlmgr.py`：15 个待实现函数，当前全部抛出 `NotImplementedError`
- `tests/test_dlmgr.py`：15 个参数化用例
- `conftest.py`：把仓库根目录加入 `sys.path`

## 运行

```bash
python -m pytest -q
```

初始状态：15 个用例全部失败。
