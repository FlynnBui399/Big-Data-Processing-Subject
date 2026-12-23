"""Giữ lệnh py -m ingestion. Luồng xử lý chính nằm ở hàm run() trong main.py."""

from ingestion.main import main

if __name__ == "__main__":
    raise SystemExit(main())
