"""Đọc ba bảng kế hoạch điều động tàu theo ngày từ Cảng vụ TP.HCM."""

import json
from datetime import date, timedelta
from time import monotonic, sleep
from urllib.parse import urljoin
from uuid import uuid4

import requests
from lxml import html
from lxml.etree import ParserError
from requests.adapters import HTTPAdapter
from urllib3.util import Retry


SCHEDULE_URL = "https://cangvuhanghaitphcm.gov.vn/index.aspx?page=shipschedule&cat=3146"
DATE_COLUMN = "Ngày lịch"
COMMON_COLUMNS = (
    "STT", "Tên tàu", "Quốc tịch", "Hô hiệu", "DWT", "Chiều dài", "Mớn nước", "Loại hàng hóa",
)
FINAL_COLUMNS = ("Tàu lai", "Đại lý", "Tuyến luồng")
# Tên bảng trong dự án, mã bảng HTML, tiêu đề và thứ tự cột trên website.
TABLES = {
    "tau_den": {
        "suffix": "TauDen",
        "caption": "Kế hoạch tàu đến cảng",
        "columns": (*COMMON_COLUMNS, "Vị trí neo đậu", "Dự kiến đến VT", "Thời gian rời VT", *FINAL_COLUMNS),
    },
    "tau_roi": {
        "suffix": "TauRoi",
        "caption": "Kế hoạch tàu rời cảng",
        "columns": (*COMMON_COLUMNS, "Vị trí neo đậu", "Dự kiến rời SG", *FINAL_COLUMNS),
    },
    "tau_di_chuyen": {
        "suffix": "TauDiChuyen",
        "caption": "Kế hoạch tàu di chuyển",
        "columns": (*COMMON_COLUMNS, "Vị trí neo đậu Từ", "Vị trí neo đậu Đến", "Giờ dời", *FINAL_COLUMNS),
    },
}


def dates(info):
    """Duyệt từng ngày của đợt, tính cả ngày bắt đầu và ngày kết thúc."""
    day = date.fromisoformat(info["start"])
    end = date.fromisoformat(info["end"])
    if end < day or day.isoformat() != info["start"] or end.isoformat() != info["end"]:
        raise ValueError("Khoảng ngày không hợp lệ.")
    while day < end:
        yield day
        day += timedelta(days=1)
    yield end


def collect(work):
    """Mỗi ngày lưu một tệp JSON trong .pending để có thể tải tiếp sau khi mất mạng."""
    info = json.loads((work / "batch.json").read_text(encoding="utf-8"))
    failures = []
    crawler = None
    with requests.Session() as session:
        for day in dates(info):
            path = work / f"{day}.json"
            if path.exists():
                continue

            # Khi phiên ASP.NET hết hạn, mở lại trang rồi thử thêm một lần cho ngày đó.
            rows = None
            for attempt in range(2):
                try:
                    if crawler is None:
                        crawler = ScheduleCrawler(session)
                    rows = crawler.fetch(day)
                    break
                except (requests.RequestException, ValueError, ParserError) as error:
                    crawler = None
                    if attempt == 0:
                        sleep(2)
                    else:
                        failures.append(f"{day} — {error}")
                        print(failures[-1], flush=True)

            if rows is None:
                # Dừng sau ba ngày lỗi để tránh tiếp tục gửi khi nguồn đang gặp sự cố.
                if len(failures) >= 3:
                    break
                continue

            # Đổi tên sau khi ghi xong để --resume không đọc nhầm tệp đang viết dở.
            temporary = work / f".{day}.{uuid4().hex}.tmp"
            temporary.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
            temporary.replace(path)
            counts = " | ".join(f"{name} {len(rows[name])}" for name in TABLES)
            print(f"{day} | {counts}", flush=True)

    if failures:
        (work / "errors.log").write_text("\n".join(failures), encoding="utf-8")
        raise ValueError(f"Thiếu dữ liệu, xem {work / 'errors.log'} và chạy lại với --resume {work.name}")


class ScheduleCrawler:
    """Giữ lại phiên truy cập và trang gần nhất để gửi biểu mẫu tìm lịch cho ngày kế tiếp."""

    def __init__(self, session):
        self.session = session
        # Tự thử lại với một số lỗi HTTP tạm thời, chẳng hạn 429 hoặc 503.
        retry = Retry(
            total=2,
            allowed_methods={"GET", "POST"},
            status_forcelist=(429, 500, 502, 503, 504),
            backoff_factor=1,
        )
        self.session.mount("https://", HTTPAdapter(max_retries=retry))
        self.next_request_at = 0.0
        # GET lấy trang đầu tiên, bao gồm cả các ô ẩn mà ASP.NET yêu cầu.
        self.response = self.request("GET", SCHEDULE_URL)

    def request(self, method, url, **kwargs):
        # Gửi tuần tự và chừa ít nhất một giây giữa các lần bắt đầu gửi.
        sleep(max(0, self.next_request_at - monotonic()))
        self.next_request_at = monotonic() + 1
        response = self.session.request(method, url, timeout=(10, 30), **kwargs)
        response.raise_for_status()
        return response

    def fetch(self, day):
        """Nếu trang đang mở đúng ngày cần lấy, có thể đọc luôn mà không cần POST."""
        page = html.fromstring(self.response.content)
        if not self.matches_day(page, day):
            self.response = self.submit_date(page, day)
            page = html.fromstring(self.response.content)
        # Đối chiếu cả ô ngày và tiêu đề vì trang có thể vẫn hiển thị lịch cũ.
        if not self.matches_day(page, day):
            raise ValueError(f"Trang trả về lịch sai ngày, cần {day:%d/%m/%Y}.")
        return self.parse_tables(page, day)

    @staticmethod
    def matches_day(page, day):
        selected = page.xpath('string(//input[@id="ctl22_txtDate"]/@value)')
        caption = page.xpath('normalize-space(//span[@id="ctl22_dtCaption"])')
        return selected == day.isoformat() and caption == f"Kế hoạch điều động tàu ngày {day:%d/%m/%Y}"

    def submit_date(self, page, day):
        # Gửi lại lịch qua biểu mẫu ASP.NET, tương tự chọn ngày và bấm Tìm kiếm.
        forms = page.xpath('//form[@id="frmGlobal"][.//input[@id="ctl22_btnSearch"]]')
        if len(forms) != 1:
            raise ValueError("Không tìm thấy biểu mẫu tìm lịch theo ngày.")
        form = forms[0]
        # Giữ các trường gốc, kể cả __VIEWSTATE nếu trang có gửi về.
        fields = {
            node.get("name"): node.get("value", "")
            for node in form.xpath('.//input[@name and not(@disabled)]')
            if node.get("type") in {"hidden", "text"}
        }
        # Cùng một ngày có nhiều định dạng do ô hiển thị và bộ chọn ngày dùng khác nhau.
        displayed_date = day.strftime("%d/%m/%Y")
        picker_date = day.strftime("%Y-%m-%d-00-00-00")
        fields.update({
            "ctl22$txtDate": day.isoformat(),
            "ctl22$txtDate$dateInput": displayed_date,
            "ctl22_txtDate_dateInput_ClientState": json.dumps({
                "enabled": True,
                "emptyMessage": "",
                "validationText": picker_date,
                "valueAsString": picker_date,
                "minDateStr": "1980-01-01-00-00-00",
                "maxDateStr": "2099-12-31-00-00-00",
                "lastSetTextBoxValue": displayed_date,
            }),
            "ctl22$btnSearch": "Tìm kiếm",
        })
        return self.request("POST", urljoin(self.response.url, form.get("action", "")), data=fields)

    @staticmethod
    def parse_tables(page, day):
        """Dùng XPath tìm đúng từng bảng, kiểm tra tiêu đề rồi ghép tên cột với giá trị."""
        result = {}
        for key, table_info in TABLES.items():
            caption = table_info["caption"]
            suffix = table_info["suffix"]
            columns = table_info["columns"]
            # Trên trang, vùng chứa bảng là thẻ div thứ hai sau tiêu đề của nhóm.
            section = page.xpath(
                '//div[@id="setupC1"]/div[@class="cssCaptionControl"][normalize-space()=$caption]',
                caption=caption,
            )
            if len(section) != 1:
                raise ValueError(f"Không tìm thấy mục {caption}.")
            container = section[0].xpath("following-sibling::div[2]")
            if len(container) != 1:
                raise ValueError(f"Thiếu vùng dữ liệu của mục {caption}.")
            tables = container[0].xpath('.//table[@id=$table_id]', table_id=f"ctl22_GridView_{suffix}")
            if len(tables) != 1:
                raise ValueError(f"Thiếu bảng hoặc chưa công bố dữ liệu cho mục {caption}.")

            table = tables[0]
            headers = table.xpath("./tr/th | ./thead/tr/th | ./tbody/tr/th")
            if tuple(element_text(cell) for cell in headers) != columns:
                raise ValueError(f"Các cột trên trang đã thay đổi trong mục {caption}.")
            result[key] = []
            for row in table.xpath("./tr[td] | ./tbody/tr[td]"):
                cells = [element_text(cell) for cell in row.xpath("./td")]
                if len(cells) != len(columns):
                    raise ValueError(f"Số cột của một dòng không khớp trong mục {caption}.")
                # Ví dụ, cột thứ nhất là STT. zip ghép từng ô với tên cột cùng vị trí.
                result[key].append({
                    DATE_COLUMN: day.isoformat(),
                    **dict(zip(columns, cells)),
                })
            if not result[key]:
                raise ValueError(f"Bảng {caption} trống.")
        return result


def element_text(node):
    """Lấy cả chữ bên trong thẻ con và thu gọn khoảng trắng thừa trong ô."""
    return " ".join(node.text_content().split())
