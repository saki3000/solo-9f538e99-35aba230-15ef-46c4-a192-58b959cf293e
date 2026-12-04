"""gunicorn / flask 入口：``gunicorn app.wsgi:app``。"""
from __future__ import annotations

from .config import Settings
from .server import create_app

settings = Settings.from_env()
app = create_app(settings)

if __name__ == "__main__":
    # 本地直跑：python -m app.wsgi（PORT 环境变量可覆盖端口，默认 8000）
    import os

    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")), threaded=True)
