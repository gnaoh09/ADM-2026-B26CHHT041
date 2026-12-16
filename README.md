# ADM-2026-B26CHHT041 — Khai phá dữ liệu nâng cao (INT4332)

- **Học viên:** Nguyễn Lê Hoàng — Mã HV: `B26CHHT041`
- **Lớp / Ngành:** `M26QT03KH03` — Cao học Hệ thống thông tin (HTTT)
- **Giảng viên:** TS. Nguyễn Tất Thắng — Học viện Công nghệ Bưu chính Viễn thông (PTIT)
- **Kho lưu trữ:** `https://github.com/gnaoh09/ADM-2026-B26CHHT041`

## 1. Môi trường thực thi (Local Mode)
- **Hệ điều hành:** macOS 27.0.1 (Darwin 27.0.0, arm64 — Apple M5, 10 nhân CPU, 24 GB RAM)
- **Java:** OpenJDK Temurin 17.0.19 (`JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home`)
- **Python:** Python 3.11.13 (trong môi trường ảo `.venv`)
- **Thư viện chính (`requirements.txt`):** `pyspark==3.5.10`, `numpy==1.26.4`, `pandas==2.2.3`, `scikit-learn==1.5.2` (cài thêm `matplotlib==3.11.2` trong `.venv` để vẽ biểu đồ E1/E2)
- **Chế độ Spark:** `local[2]`, không sử dụng Docker, Hadoop cluster hay dịch vụ đám mây.

## 2. Lệnh cài đặt và chạy Lab 01

### macOS / Linux
```bash
export JAVA_HOME=/Library/Java/JavaVirtualMachines/temurin-17.jdk/Contents/Home
export PATH="$JAVA_HOME/bin:$PATH"

python3.11 -m venv .venv
.venv/bin/python -m pip install --upgrade pip
.venv/bin/python -m pip install -r requirements.txt
.venv/bin/python -m pip install matplotlib

.venv/bin/python scripts/lab1_smoke.py
.venv/bin/python scripts/lab1_explore.py
.venv/bin/python scripts/lab1_e1_benchmark.py
.venv/bin/python scripts/lab1_e2_query.py
```

### Windows PowerShell (tham chiếu)
```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
.\.venv\Scripts\python.exe scripts\lab1_smoke.py
.\.venv\Scripts\python.exe scripts\lab1_explore.py
```

## 3. Nguồn dữ liệu và giấy phép
- **Phương án đã chọn:** Phương án A — Dữ liệu mô phỏng (synthetic) có sẵn trong gói `ADM_Local_Spark_Starter`, sinh bởi `scripts/generate_data.py` (`seed=2026`), đường dẫn `data/raw/hour.csv` (17.544 dòng theo giờ, 17 thuộc tính).
- **Trích dẫn lược đồ gốc:** Fanaee-T, H. (2013). *Bike Sharing [Dataset]*. UCI Machine Learning Repository. DOI: `10.24432/C5W894` (License: CC BY 4.0).
- Chi tiết xem tại [`data/PROVENANCE.md`](data/PROVENANCE.md). Không suy rộng kết quả từ dữ liệu mô phỏng thành kết luận về hành vi người dùng thực tế.

## 4. Kết quả kiểm tra Lab 01
- **Baseline Smoke Test (`scripts/lab1_smoke.py`):** `master=local[2]`, `rows=10000`, `partitions=2`, 5 nhóm (`0..4`) × 2.000 dòng; lưu tại `reports/lab1/lab1_environment.json`.
- **Thử nghiệm thay đổi cá nhân:** Đổi số nhóm từ 5 thành 10 (`% 10`), kiểm tra đạt 10 nhóm × 1.000 dòng (`reports/lab1/lab1_smoke_10groups.json`), sau đó khôi phục mã mặc định.
- **Khảo sát Bike Sharing (`scripts/lab1_explore.py`):** Đọc `data/raw/hour.csv` với `inferSchema=True`, xác nhận 17.544 dòng × 17 cột, thống kê mô tả 4 biến `temp`, `hum`, `windspeed`, `cnt` (`mean(cnt)=143.09`, `min=1`, `max=388`).
- **Mở rộng E1 (`scripts/lab1_e1_benchmark.py`):** Benchmark 15M dòng (1 warmup + 5 lần đo) cho `local[1]` (`median=0.2677s`, CPU JVM `171.8%`, RSS `534.44 MB`) vs `local[2]` (`median=0.1817s`, CPU JVM `231.9%`, RSS `722.47 MB`), hệ số tăng tốc `1.473x`; lưu tại `reports/lab1/lab1_e1_benchmark.json` và `reports/lab1/figures/e1_local1_vs_local2.png`.
- **Mở rộng E2 (`scripts/lab1_e2_query.py`):** Truy vấn `filter(workingday == 1 & weathersit <= 2)` → `groupBy(hr)` → `orderBy(desc(avg_cnt))`; giờ cao điểm là `17h` (`262.26`), `18h` (`261.64`), thấp nhất là `05h` (`74.21`); toàn bộ 24 giờ khớp kiểm chứng độc lập bằng Python thuần (`PASS`).

## 5. Hạn chế và phân định đóng góp
- **Hạn chế:** Dữ liệu đầu vào là dữ liệu mô phỏng; `inferSchema=True` chỉ dùng cho khảo sát ban đầu ở Lab 01 (sẽ ép schema tường minh ở Lab 02); benchmark E1 chạy trên một máy đơn nhân/đa luồng local nên chịu chi phí điều phối tác vụ của JVM.
- **Mã có sẵn từ Starter:** `scripts/common.py`, `scripts/lab1_smoke.py`, `scripts/generate_data.py`, `requirements.txt`, cấu trúc Lab 2–4 và `data/raw/hour.csv`.
- **Phần học viên tự thực hiện & kiểm chứng:** Thiết lập môi trường JDK 17/Python 3.11 trên macOS, thử nghiệm thay đổi 5 → 10 nhóm và khôi phục, cập nhật `data/PROVENANCE.md`, `README.md`, viết và chạy `scripts/lab1_explore.py`, `scripts/lab1_e1_benchmark.py`, `scripts/lab1_e2_query.py`, kiểm chứng số liệu và biên soạn báo cáo.
- **Hỗ trợ của công cụ AI:** Hỗ trợ rà soát lỗi cấu hình môi trường JDK, cấu trúc script mở rộng E1/E2, tạo biểu đồ và định dạng báo cáo HTML/PDF; toàn bộ lệnh thực thi, số liệu JSON và ảnh chụp kết quả đều được chạy và kiểm chứng trực tiếp trên máy cá nhân.
