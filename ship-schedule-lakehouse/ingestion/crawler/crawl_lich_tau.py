"""Đọc ba bảng kế hoạch điều động tàu theo ngày từ Cảng vụ TP.HCM."""

import json
from time import monotonic, sleep
from urllib.parse import urljoin

import requests
from lxml import html
from requests.adapters import HTTPAdapter
from urllib3.util import Retry


SCHEDULE_URL = "https://cangvuhanghaitphcm.gov.vn/index.aspx?page=shipschedule&cat=3146"
DATE_COLUMN = "Ngày lịch"
COMMON_COLUMNS = (
    "STT", "Tên tàu", "Quốc tịch", "Hô hiệu", "DWT", "Chiều dài", "Mớn nước", "Loại hàng hóa",
)
FINAL_COLUMNS = ("Tàu lai", "Đại lý", "Tuyến luồng")
TABLES = {
    "tau_den": (
        "TauDen", "Kế hoạch tàu đến cảng",
        (*COMMON_COLUMNS, "Vị trí neo đậu", "Dự kiến đến VT", "Thời gian rời VT", *FINAL_COLUMNS),
    ),
    "tau_roi": (
        "TauRoi", "Kế hoạch tàu rời cảng",
        (*COMMON_COLUMNS, "Vị trí neo đậu", "Dự kiến rời SG", *FINAL_COLUMNS),
    ),
    "tau_di_chuyen": (
        "TauDiChuyen", "Kế hoạch tàu di chuyển",
        (*COMMON_COLUMNS, "Vị trí neo đậu Từ", "Vị trí neo đậu Đến", "Giờ dời", *FINAL_COLUMNS),
    ),
}


def element_text(node):
    return " ".join(node.text_content().split())


class ScheduleCrawler:
    def __init__(self, session):
        self.session = session
        retry = Retry(
            total=2,
            allowed_methods={"GET", "POST"},
            status_forcelist=(429, 500, 502, 503, 504),
            backoff_factor=1,
        )
        self.session.mount("https://", HTTPAdapter(max_retries=retry))
        self.next_request_at = 0.0
        self.response = self.request("GET", SCHEDULE_URL)

    def request(self, method, url, **kwargs):
        # Gửi tuần tự và chừa ít nhất một giây giữa các lần bắt đầu gửi.
        sleep(max(0, self.next_request_at - monotonic()))
        self.next_request_at = monotonic() + 1
        response = self.session.request(method, url, timeout=(10, 30), **kwargs)
        response.raise_for_status()
        return response

    def fetch(self, day):
        page = html.fromstring(self.response.content)
        if not self.matches_day(page, day):
            self.response = self.submit_date(page, day)
            page = html.fromstring(self.response.content)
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
        fields = {
            node.get("name"): node.get("value", "")
            for node in form.xpath('.//input[@name and not(@disabled)]')
            if node.get("type") in {"hidden", "text"}
        }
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
        result = {}
        for key, (suffix, caption, columns) in TABLES.items():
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
            if tuple(map(element_text, headers)) != columns:
                raise ValueError(f"Các cột trên trang đã thay đổi trong mục {caption}.")
            result[key] = []
            for row in table.xpath("./tr[td] | ./tbody/tr[td]"):
                cells = list(map(element_text, row.xpath("./td")))
                if len(cells) != len(columns):
                    raise ValueError(f"Số cột của một dòng không khớp trong mục {caption}.")
                result[key].append({
                    DATE_COLUMN: day.isoformat(),
                    **dict(zip(columns, cells)),
                })
            if not result[key]:
                raise ValueError(f"Bảng {caption} trống.")
        return result
