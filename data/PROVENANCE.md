# Nguồn dữ liệu đầu vào (Data Provenance)

## Nguồn được chọn cho cả 4 bài Lab
- **Phương án áp dụng:** Phương án A — Dữ liệu mô phỏng (synthetic) có sẵn trong gói `ADM_Local_Spark_Starter`.
- **Tệp dữ liệu:** `data/raw/hour.csv` (1.260.317 bytes; 17.544 bản ghi theo giờ từ 2011-01-01 đến 2012-12-31; 17 thuộc tính).
- **Trình sinh dữ liệu:** `scripts/generate_data.py` với `seed=2026`, chạy hoàn toàn ngoại tuyến.
- **Ngày kiểm chứng và cập nhật:** 2026-12-16.
- **Thay đổi đã thực hiện:** Giữ nguyên tệp `data/raw/hour.csv` gốc từ Starter; không chạy `generate_data.py --force` để ghi đè.

## Giấy phép, trích dẫn lược đồ gốc và giới hạn sử dụng
- Lược đồ 17 cột được thiết kế tương thích với bộ dữ liệu UCI Bike Sharing để phục vụ thực hành ngoại tuyến:
  Fanaee-T, H. (2013). *Bike Sharing [Dataset]*. UCI Machine Learning Repository. DOI: `10.24432/C5W894`. URL: https://archive.ics.uci.edu/dataset/275/bike-sharing-dataset. License: CC BY 4.0.
- **Lưu ý tính chất dữ liệu:** Dữ liệu trong `data/raw/hour.csv` hiện tại là dữ liệu mô phỏng, không phải dữ liệu quan sát thực tế từ hệ thống Capital Bikeshare. Không suy rộng các kết quả phân tích hoặc mô hình hóa trên dữ liệu này thành kết luận về hành vi người dùng thực tế.
- **Cam kết nhất quán:** Sử dụng thống nhất nguồn dữ liệu này xuyên suốt từ Lab 01 đến Lab 04.
- **Dữ liệu mở rộng kỹ thuật (`lake/scale_demo`):** Nếu sử dụng ở các Lab sau, đây chỉ là bản sao nhân bản dữ liệu nhằm kiểm thử khả năng xử lý, không đại diện cho 175.440 quan sát độc lập.
