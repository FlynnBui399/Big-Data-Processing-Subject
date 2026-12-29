# Quy trình xuất bản tài liệu ngày 29/12/2026

Chủ repo yêu cầu viết hướng dẫn bàn giao trong `/doc` và push. Thư mục tài liệu đang dùng là `docs/`. Nhánh đích là `main` của `origin`. Mốc trước khi soạn tài liệu là `d6eb8a20949458a488999f59b74e295b4d333e0c`. [Phạm vi](../superpowers/spec.md) · [Kế hoạch](../superpowers/plan.md)

| Skill được đọc từ Superpowers 7.1.0 | Phần áp dụng |
| --- | --- |
| `using-superpowers/SKILL.md` | Kiểm tra quy trình trước khi xem repo. |
| `writing-plans/SKILL.md` | Ghi phạm vi, đường dẫn và tiêu chí kiểm tra trước khi soạn. |
| `verification-before-completion/SKILL.md` | Kiểm tra liên kết, câu lệnh, lần đọc snapshot mới và phạm vi xuất bản trước khi commit. |

Thư mục skill gốc là cache Superpowers `7.1.0/skills` của Codex. Các bước vận hành và mốc đầu ra sử dụng lần thử 28/12/2026. Lần xuất bản kiểm tra lại cú pháp của tám khối PowerShell, cấu hình Compose và API đọc snapshot. Trong phiên này, dùng Python được cài trên máy vì lệnh `python` trên PATH trỏ tới alias Microsoft Store. Các phép kiểm tra tài liệu dùng snapshot và kết quả runtime đã ghi. [Log kiểm tra](checks.txt) · [SHA-256](sha256.txt)

Phạm vi Git gồm README gốc, `docs/README.md`, `docs/RUNBOOK.md`, liên kết tại mục vận hành của `docs/SPECIFICATION.md` và hồ sơ bàn giao này. Gói sử dụng liên kết tương đối trong repo. SHA-256 lấy theo nội dung Git đã stage để dùng được giữa Windows và Linux. Kết quả công bố là số liệu tóm tắt phục vụ chạy lại và được kiểm tra với log cục bộ. [Hướng dẫn đã bàn giao](../../../../RUNBOOK.md)
