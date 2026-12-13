# Dự báo doanh thu (GMV) và điểm review

## Mục tiêu

Thêm vào dashboard Olist hai dự báo toàn hệ thống cho tháng kế tiếp:

1. **GMV** — tổng giá trị đơn hàng hợp lệ.
2. **Điểm review trung bình** — trung bình điểm review theo đơn.

Tài liệu dành cho ba nhóm cùng triển khai:

- **Nền tảng dữ liệu & vận hành** — stage Spark, lưu trữ và nạp ClickHouse.
- **Dữ liệu & ML** — tạo chuỗi tháng, huấn luyện/đánh giá mô hình, phát hành kết quả.
- **Power BI** — nạp hợp đồng dữ liệu vào semantic model và thể hiện forecast đúng theo slicer.

Phần chính mô tả thông tin chung. Chi tiết theo từng nhóm nằm trong ba phụ lục.

## 1. Đề xuất và phạm vi

Bắt đầu với **MVP chạy thủ công sau Gold**. Mục tiêu là một dự báo có căn cứ, lặp lại được và hiển thị đúng trên dashboard; chưa xây hệ thống tự động/production.

| Giữ trong MVP | Để sau |
|---|---|
| Monthly data từ Gold; benchmark theo thời gian; một forecast mart; Spark/Iceberg → Parquet → ClickHouse → Power BI; precompute các origin lịch sử cần cho slicer. | Replay đầy đủ trạng thái dữ liệu theo từng ngày; lịch chạy/Airflow trigger; model registry; monitoring; confidence interval; SHAP; tuning rộng; forecast theo vùng/seller/category; bảng driver riêng. |

Không thêm service, API hoặc kho model riêng. Mô hình được chạy trong Spark hiện có; kết quả forecast được lưu để dashboard đọc, Power BI không huấn luyện lại.

## 2. Bối cảnh và định nghĩa dùng chung

Luồng hiện tại:

```text
MySQL → Airflow → source MinIO → Spark Bronze/Silver/Gold (Iceberg)
      → Gold Parquet trên MinIO → ClickHouse → Power BI
```

Silver loại bỏ các đơn thiếu purchase timestamp/customer mapping và các đơn vi phạm timeline. Gold tạo `fact_order_summary`. Chi tiết nằm trong [`transactions.py`](../layers/silver/transactions.py) và [`build_marts.py`](../layers/gold/market/build_marts.py).

| Chỉ số tháng | Định nghĩa |
|---|---|
| `gmv` | Tổng `order_gmv` của đơn `is_valid = 1`, theo tháng mua hàng. `order_gmv` = giá sản phẩm + phí vận chuyển. |
| `valid_order_count` | Số đơn `is_valid = 1`; dùng cùng GMV để tính AOV. |
| `aov` | `gmv / valid_order_count`; dùng làm biến thành phần để dự báo GMV, không phải KPI dashboard độc lập. |
| `avg_review_score` | Trung bình `review_score` cấp đơn theo tháng mua hàng, chỉ tính trên những đơn có điểm. Giữ đúng dashboard: không thêm filter `is_valid` cho review nếu chưa có quyết định nghiệp vụ mới. Thiếu review không phải điểm 0. |
| `reviewed_order_count`, `review_coverage` | Số đơn có điểm và tỷ lệ đơn có điểm trên tổng số dòng đơn của tháng; mẫu số khớp measure `Reviewed Rate`. |

Silver khử trùng lặp review theo `review_id`; Gold gộp các điểm hợp lệ 1–5 về trung bình cấp đơn. Power BI cũng lấy trung bình điểm cấp đơn và bỏ qua đơn chưa có điểm, nên không được lấy trung bình trực tiếp trên các dòng review. Xem [`order_summary.tmdl`](../../serving/olist-eda/powerbi/Olist%20Market%20Analysis.SemanticModel/definition/tables/order_summary.tmdl).

**Review được gán vào tháng mua đơn**, không phải tháng tạo review. `fact_order_summary` trong Gold có một dòng mỗi đơn; Data/ML tự gộp các dòng này thành chuỗi tháng.

Power BI hiển thị actual từ dữ liệu có trong lần refresh hiện tại; measure không lọc review theo cutoff quá khứ. Vì vậy điểm thực tế của nhóm đơn mua trong cùng tháng có thể thay đổi khi review mới được gửi. Để tái dựng input tại một cutoff lịch sử, Data/ML chỉ lấy review có `review_creation_date <= cutoff_date` từ Silver `order_reviews`.

Các cột cần thiết đã có nên MVP không đòi hỏi thay đổi ingestion hay các bảng Bronze/Silver/Gold.

## 3. Hai bài toán dự báo

Mỗi lần dự báo có một **origin** — tháng dữ liệu dùng làm mốc — và một cutoff là ngày cuối tháng đó. Kết quả nhắm tới tháng kế tiếp.

### A. GMV tháng tới

- **Target:** tổng GMV hợp lệ trong tháng dự báo.
- **Mô hình MVP đề xuất:** Hai mô hình Ridge Regression cho hai dự báo — số đơn hợp lệ và AOV — rồi nhân hai kết quả, với mỗi phần không nhỏ hơn 0.
- **Input cho cả hai mô hình:** giá trị theo tháng của biến cần dự báo (số đơn hợp lệ hoặc AOV) trong ba tháng liền trước tháng mục tiêu, cùng chỉ số thời gian:
  - Tháng gần nhất đã hoàn tất — chính là tháng origin.
  - Hai tháng liền trước tháng origin.
  - `time_index` để biểu diễn xu hướng theo thời gian.
- **Output:** một giá trị GMV dự báo bằng R$.
- **Giải thích:** nêu phần dự báo biến động do số đơn, AOV hay cả hai. Đây là phân rã số học, không chứng minh nguyên nhân kinh doanh.

### B. Điểm review tháng tới

- **Target:** trung bình điểm review cấp đơn trong tháng mua hàng, trên các đơn có điểm.
- **Mô hình MVP đề xuất:** SMA-3 — lấy trung bình điểm review tháng của tối đa ba tháng mua hàng liên tiếp, kết thúc ở tháng origin. Mỗi tháng có điểm được tính ngang trọng số; không gộp tất cả review của ba tháng thành một trung bình chung.
- **Input:** `avg_review_score_asof` của origin và hai tháng trước đó, mỗi tháng chỉ tính review có `review_creation_date <= cutoff_date`. Bỏ qua tháng chưa có điểm; nếu không tháng nào trong ba tháng có điểm thì không phát hành forecast review cho origin đó.
- **Output:** một điểm dự báo trong khoảng 1–5.
- **Giải thích:** nêu cửa sổ ba tháng và số tháng có điểm đã dùng.

### Kết quả thử nghiệm và giới hạn

Backtest mới chưa chứng minh Ridge phân rã tốt hơn các baseline GMV: mô hình này được chọn trên validation, nhưng linear trend 6 tháng có sai số thấp hơn trên holdout cuối. Với review, SMA-3 as-of tốt hơn Ridge trên holdout, còn seasonal naive-12 cho sai số thấp nhất nhưng validation chỉ có 3 fold nên chưa đủ cơ sở để chọn. Vì vậy các mô hình trong MVP vẫn là đề xuất cần xác nhận thêm, không phải kết luận đã thắng chắc. Phương pháp, số liệu và giới hạn được trình bày trong [báo cáo thử nghiệm](./ML_FORECASTING_EXPERIMENTS.md).

## 4. Thời điểm, slicer và kịch bản demo

| Trường | Ý nghĩa |
|---|---|
| `origin_month` | Tháng được chọn làm mốc dự báo; lưu theo ngày đầu tháng. |
| `cutoff_date` | Ngày cuối cùng được phép dùng làm input, thường là ngày cuối origin. |
| `target_month` | Tháng kế tiếp cần dự báo; lưu theo ngày đầu tháng. |

**Kịch bản:** slicer chọn Jan–Mar 2018. Actual hiển thị Jan–Mar; origin là Mar, cutoff `2018-03-31`, forecast hiển thị cho Apr. Không dùng dữ liệu Apr–Aug để tạo dự báo Apr.

Power BI dùng bộ lọc khoảng tháng hiện có để chọn tháng mốc; biểu đồ cần trục tháng độc lập để vẫn có tháng dự báo nằm ngoài khoảng đã chọn. Actual và forecast so sánh đều là toàn hệ thống; bộ lọc thời gian chọn tháng mốc, còn các bộ lọc khác không được đổi phạm vi của hai chuỗi.

Hai chế độ cần phân biệt:

- **Demo lịch sử:** có thể tính forecast cho từng origin hợp lệ trong dữ liệu, không chỉ riêng tháng 4/2018. Ví dụ origin Feb → target Mar; origin Mar → target Apr. Forecast được tạo đến tháng sau origin cuối cùng đã chọn.
- **Rolling về sau:** khi có dữ liệu Gold của một tháng mới đã hoàn tất, tháng đó trở thành origin mới và hệ thống tạo forecast cho tháng kế tiếp. Trong MVP việc này được chạy thủ công, chưa tự động hóa.
- Mỗi lần chỉ dự báo **một tháng kế tiếp** từ origin đó; muốn dự báo tháng xa hơn cần dữ liệu mới để dịch origin, không dự báo nhiều tháng lặp tiếp từ cùng một cutoff.

## 5. Hợp đồng dữ liệu (đầu ra của ML)

Forecast được lưu trong một bảng `monthly_forecast`, **mỗi dòng là một metric tại một origin**; mỗi origin hợp lệ có hai dòng. Origin hợp lệ khi GMV đủ lịch sử để dự báo và ít nhất một trong ba tháng kết thúc ở origin có điểm review as-of. Grain duy nhất là `(origin_month, metric)`.

| Trường | Ý nghĩa | Kiểu và quy ước |
|---|---|---|
| `origin_month` | Tháng làm mốc dự báo. | `Date`, lưu ngày đầu tháng. |
| `cutoff_date` | Ngày cuối cùng được phép dùng làm input. | `Date`, thường là ngày cuối của origin. |
| `target_month` | Tháng được dự báo, liền sau origin. | `Date`, lưu ngày đầu tháng. |
| `metric` | Chỉ số được dự báo. | `String`; chỉ nhận giá trị `gmv` hoặc `avg_review_score`. |
| `forecast_value` | Giá trị dự báo của metric. | `Double`. |
| `model_name`, `model_version` | Tên và phiên bản mô hình tạo forecast. | `String`. |
| `training_start`, `training_end` | Tháng đầu/cuối dùng để fit mô hình. | `Date`, ngày đầu tháng; để trống với SMA-3 vì đây là baseline không huấn luyện. |
| `validation_mae`, `validation_rmse` | Sai số kiểm định trên các fold không muộn hơn origin; đơn vị theo metric. | `Double`; để trống nếu chưa có fold phù hợp. |
| `validation_month_count` | Số tháng kiểm định được dùng để tính sai số. | `Integer`; để trống nếu chưa có fold phù hợp. |
| `generated_at` | Thời điểm tạo forecast. | `Timestamp` theo UTC. |
| `explanation_text` | Câu giải thích tạo theo mẫu cố định, không sinh tự do. Ví dụ: GMV “{số đơn dự báo} × {AOV dự báo}”; review “SMA-3 trên {số tháng có điểm} tháng trong cửa sổ kết thúc ở {origin_month}”. Không suy diễn nguyên nhân kinh doanh. | `String`. |
| `driver_1_name`, `driver_2_name` | Tên yếu tố nếu sau này có phân tích đóng góp. | `String`; để trống trong MVP. |
| `driver_1_value`, `driver_2_value` | Giá trị của yếu tố tương ứng. | `Double`; để trống trong MVP. |
| `driver_1_contribution`, `driver_2_contribution` | Phần đóng góp tính theo một công thức phân bổ; không đồng nghĩa với giá trị yếu tố. | `Double`; để trống trong MVP vì chưa định nghĩa cách phân bổ. |

Thứ tự cột trong Iceberg, Parquet và ClickHouse phải giống nhau vì ClickHouse nạp dữ liệu theo vị trí cột.

## 6. Kế hoạch thực hiện MVP

1. Chốt monthly series, cutoff và model theo từng origin; kiểm tra không dùng target hoặc folds tương lai.
2. Tính forecast cho các origin lịch sử cần cho slicer; ghi Iceberg và Parquet.
3. Nạp mart vào ClickHouse theo cơ chế staging/swap.
4. Refresh semantic model Power BI (Import), rồi kiểm tra slicer Jan–Mar → actual Jan–Mar + forecast Apr.
5. Kiểm tra các origin khác, đơn vị MAE trong tooltip và không đổi phạm vi khi dùng slicer phi thời gian.
6. Demo thủ công và nêu giới hạn point-in-time.

**Vai trò của từng nhóm:**

| Nhóm | Đầu ra chính |
|---|---|
| Nền tảng dữ liệu & vận hành | Có thể chạy stage forecast theo thứ tự; kết quả được ghi/nạp lặp lại an toàn; lỗi load không làm mất bảng đang phục vụ. |
| Dữ liệu & ML | Code tạo monthly series, feature và walk-forward forecast; DataFrame đúng hợp đồng với hai forecast cho mỗi origin hợp lệ, kèm metadata và kiểm tra chất lượng. |
| Power BI | Đọc được schema, lấy forecast theo origin và target tháng, hiển thị actual/forecast đúng phạm vi. |

---

# Phụ lục A — Nền tảng dữ liệu & vận hành

## Phạm vi

Không cần service mới, Airflow DAG, secrets hay package ngoài nếu dùng PySpark MLlib có sẵn. Source được mount vào Spark container; thay đổi chủ yếu là stage mới, schema/export và ClickHouse load.

## Các thay đổi

1. Tích hợp module forecast do nhóm Dữ liệu & ML bàn giao; đọc các bảng Gold/Silver cần thiết và ghi `iceberg.gold.monthly_forecast`.
2. Thêm DDL forecast trong `layers/gold/market/create_gold_tables.sql`.
3. Thêm stage `forecast` vào [`olist_pipeline.py`](../olist_pipeline.py), chạy sau `gold`.
4. Export Parquet vào `s3a://lakehouse/exports/gold/monthly_forecast/`.
5. Thêm nhánh ClickHouse riêng: staging/serving trong [`init_forecast.sql`](../layers/clickhouse/forecast/init_forecast.sql), load và swap trong [`load_forecast.sql`](../layers/clickhouse/forecast/load_forecast.sql), chạy bằng stage `clickhouse-forecast`. Không gộp vào nhánh `market`, vì DAG `etl_lakehouse_medallion` nạp `market` mỗi giờ mà không chạy `forecast`, nên Parquet forecast có thể chưa tồn tại.
6. Thêm stage vào thứ tự [`run_lakehouse.bat`](../run_lakehouse.bat) và cập nhật README/lệnh chạy.

## Chạy lại an toàn

- MVP tính lại toàn bộ origin lịch sử hợp lệ đến `forecast_max_origin`; ghi đè Iceberg/Parquet và thay thế bảng đang phục vụ sau khi ClickHouse load thành công. Không ghi nối thêm mỗi lần chạy, tránh trùng origin.
- Cutoff forecast độc lập với `--mode` hiện tại vốn dành cho Bronze `overwrite|append`.
- Stage phải trả lỗi nếu thiếu Gold đầu vào, cutoff được chỉ định không hợp lệ hoặc output rỗng; ghi log số origin/dòng output.
- ClickHouse staging table được nạp trước; chỉ `EXCHANGE` sau khi load hoàn tất. Chạy riêng `clickhouse` chỉ khi chủ ý nạp lại export hiện tại, vì Parquet có thể đã cũ.
- Hợp đồng cột phải khớp thứ tự giữa Iceberg DDL, Parquet và ClickHouse do load dùng `SELECT *`.

Lần triển khai đầu sau khi thêm DDL: `run_lakehouse.bat ddl gold forecast clickhouse`. Các lần tạo lại demo: `run_lakehouse.bat gold forecast clickhouse`.

## Kiểm tra vận hành

- Hai metric cho mỗi origin được phát hành; `target_month` luôn là tháng kế tiếp.
- Parquet và ClickHouse có cùng số dòng; giá trị/kiểu dữ liệu hợp lệ.
- Chạy lại cùng cutoff không làm tăng số dòng hoặc xóa các origin lịch sử cần dùng.
- Thử lỗi load: serving table cũ vẫn nguyên.
- MVP không cần Docker Compose thay đổi hay lịch chạy. Sau ClickHouse load, Power BI Import vẫn cần refresh thủ công.

# Phụ lục B — Dữ liệu & ML

## Tạo chuỗi tháng

Gộp `fact_order_summary` theo tháng mua hàng:

- `gmv`: tổng `order_gmv` của `is_valid = 1`.
- `valid_order_count`: số đơn hợp lệ.
- `aov`: GMV chia số đơn hợp lệ.
- Với GMV, có thể lấy các cột đã có trong `fact_order_summary`. Với review, không dùng trực tiếp `review_score` cuối trong Gold làm feature tại cutoff vì nó có thể chứa review đến sau cutoff.
- `avg_review_score_asof`: lấy `order_reviews` có `review_creation_date <= cutoff_date`, nối về đơn và tháng mua, tính điểm trung bình review hợp lệ của mỗi đơn trước rồi mới lấy trung bình cấp tháng. Cách gộp này khớp Power BI; khác biệt là Data/ML chỉ dùng review đã được tạo đến cutoff.
- `reviewed_order_count_asof` và `review_coverage_asof`: số đơn đã có điểm tại cutoff và tỷ lệ trên tổng số đơn mua trong tháng đó; lưu để phân biệt điểm có nhiều review với điểm còn ít độ phủ.

## Review và giao hàng tại cutoff

- Với SMA-3, lấy `avg_review_score_asof` của origin và hai tháng trước đó, bỏ qua tháng chưa có điểm rồi tính trung bình ngang trọng số trên các tháng còn lại. Giữ `review_coverage_asof` để thể hiện độ phủ, không dùng coverage làm trọng số. Nếu cả ba tháng không có điểm thì không tạo forecast review; không điền điểm 0.
- Trong backtest, mỗi fold phải giữ đúng thời điểm origin: review đến sau cutoff không được thêm ngược vào feature; nhãn huấn luyện chỉ dùng thông tin đã có tại cutoff của fold dự báo. Coverage giúp nhận diện các tháng còn thiếu review.
- Có thể khảo sát `late_rate` và `avg_delivery_days` như feature trễ cho Ridge. Chỉ tính trên đơn đã giao trước hoặc tại cutoff; đơn chưa giao không được coi là giao đúng hạn. Tỷ lệ giao hàng đã quan sát được trên toàn bộ đơn mua trong tháng nên được lưu làm feature/diagnostic coverage. Như vậy, giá trị từ sự kiện giao sau cutoff không lọt vào input.
- Các cột giao hàng có trong Gold giúp tạo tổng hợp tháng, nhưng snapshot cuối không tự chứng minh giá trị đó đã biết tại cutoff lịch sử. Backtest point-in-time phải lọc bằng ngày sự kiện giao hàng; nếu không dựng được trạng thái này thì chỉ coi phép thử delivery feature là khảo sát snapshot.

## Đầu ra bàn giao của Dữ liệu & ML

1. Module forecast tạo monthly series, feature và forecast theo từng origin; trả Spark DataFrame đúng schema `monthly_forecast`. Với mỗi origin hợp lệ có đúng hai dòng, một `gmv` và một `avg_review_score`.
2. Walk-forward backtest và kiểm tra tự động cho định nghĩa KPI, cutoff/feature leakage, giới hạn giá trị và grain output. Bàn giao kết luận model được chọn cùng `model_name`/`model_version` và các giả định còn lại.
3. Nền tảng dữ liệu & vận hành tích hợp module vào stage, ghi DataFrame đó vào Iceberg/Parquet và nạp ClickHouse. Nhóm Dữ liệu & ML chịu trách nhiệm nội dung/giá trị forecast; nhóm nền tảng chịu trách nhiệm chạy và phát hành ổn định.

Phần Data/ML được triển khai tại `layers/forecasting/core.py` (logic độc lập Spark, có thể kiểm thử cục bộ) và `layers/forecasting/forecast.py` (đọc Gold/Silver, dựng as-of review và trả Spark DataFrame). Nền tảng tích hợp stage `forecast` trong `olist_pipeline.py`: kiểm tra cutoff, ghi đè Iceberg `iceberg.gold.monthly_forecast`, rồi export Parquet vào `s3a://lakehouse/exports/gold/monthly_forecast/`. DDL, ClickHouse staging/serving, load/swap và runner đã được nối theo thứ tự `gold → clickhouse-market/seller → forecast → clickhouse-forecast`, nên lỗi forecast không chặn việc nạp Market/Seller. Cột ở Iceberg, Parquet và ClickHouse phải cùng thứ tự vì ClickHouse nạp bằng `SELECT *`.

Không cần cấu hình cutoff để chạy theo mặc định. Cách đổi origin được hướng dẫn trong [README](../README.md). Cutoff sai định dạng, muộn hơn tháng mua hàng mới nhất trong Gold, hoặc bảng đầu vào/output rỗng sẽ làm stage dừng với lỗi thay vì phát hành dữ liệu thiếu.

## Mô hình MVP

- **GMV:** fit Ridge riêng cho số đơn hợp lệ và AOV; mỗi mô hình nhận giá trị của chuỗi tương ứng trong ba tháng liền trước target (origin và hai tháng trước origin), cùng `time_index`. Dùng trực tiếp ba giá trị tháng thay vì thêm trung bình trượt 3 tháng, để cách mô tả input rõ ràng và không lặp lại thông tin đã có trong ba giá trị đó. Chặn dự báo từng phần ở 0 trở lên rồi nhân để ra GMV.
- **Review:** SMA-3 trên tối đa ba điểm tháng as-of kết thúc ở origin; mỗi tháng có điểm ngang trọng số. Coverage chỉ là diagnostic, không dùng làm trọng số.
- GMV Ridge chỉ phát hành khi có ít nhất 6 tháng lịch sử dùng để train. Review SMA-3 cần ít nhất một tháng có điểm trong cửa sổ ba tháng; nếu không thì không tạo forecast review.
- Ridge dùng `alpha=1`, chọn từ validation của thí nghiệm; chuẩn hóa feature theo tập train của từng lần fit. Đây là tham số MVP tạm thời vì Ridge không thắng baseline trên holdout. Tạo chuỗi liên tục theo tháng; tháng không có đơn hợp lệ có GMV/count bằng 0, AOV lag dùng giá trị gần nhất đã quan sát.
- Dùng `model_name` ổn định `gmv_ridge_count_aov` và `review_sma3_asof`, phiên bản `1.0`; tăng `model_version` khi đổi logic. MVP lưu kết quả và metadata, không lưu model artifact hay dùng registry. Validation metrics của mỗi origin chỉ tổng hợp các fold có target không muộn hơn origin; các fold này là chỉ số tham khảo, không phải đánh giá độc lập sau khi tham số đã được chọn.

Kiểm thử core bằng lệnh `python -m unittest discover -s olist-lakehouse\tests -p test_forecasting_core.py -v` từ repository root. Các test bao phủ Ridge, hợp đồng hai metric/target kế tiếp, SMA-3 và bất biến dự báo origin khi dữ liệu tháng sau thay đổi.

## Thử nghiệm và đối chứng (Dữ liệu & ML)

- Backtest cuốn chiếu theo tháng; mọi feature phải khả dụng tại cutoff. Khi fit mô hình, target huấn luyện phải trước target dự báo; không chọn feature/tham số dựa trên các fold tương lai. Với Ridge, fit scaler riêng trong từng fold.
- **GMV:** alpha=1 được chọn trên 6 tháng validation (Jul–Dec 2017). Trên holdout Jan–Aug 2018, linear trend 6 tháng đạt MAE R$83.7k, thấp hơn Ridge phân rã (R$107.6k); không dùng holdout để đổi mô hình. Vì vậy Ridge phân rã chưa được chứng minh là lựa chọn tốt hơn baseline.
- **Review:** SMA-3 as-of đạt MAE 0.166 trên 8 tháng holdout so với Ridge as-of 0.186. Seasonal naive-12 đạt 0.115 nhưng chỉ có 3 fold validation do lịch sử review năm trước quá thưa; cần thêm dữ liệu/fold trước khi coi đây là lựa chọn đã được xác nhận.
- `review_coverage_asof` được giữ để theo dõi độ phủ. Coverage của origin trong holdout trung bình khoảng 57% (dao động 41–70%); actual cuối cùng trong CSV có coverage cao hơn vì đã có thêm thời gian nhận review.
- Điểm review tính tại cuối tháng mục tiêu và điểm tính từ snapshot cuối có thể khác đáng kể; vì vậy hai thời điểm này là hai định nghĩa actual khác nhau. Mô hình chỉ dùng review có `review_creation_date` đến cutoff origin, không đặt thời gian chờ cố định.
- **Giới hạn point-in-time:** review được lọc theo ngày tạo, nhưng tập đơn vẫn dựa trên Silver-like facts đã dựng từ snapshot cuối, gồm status và quy tắc lọc timeline. GMV cũng dựa trên status cuối để xác định đơn hợp lệ. Backtest vì thế chưa tái dựng đầy đủ dữ liệu đơn nào thực sự biết được tại từng cutoff.
- `late_rate` và `avg_delivery_days` chưa được đưa vào các mô hình point-in-time đã đánh giá; không có kết luận từ thử nghiệm này về giá trị dự báo của chúng. Nếu khảo sát tiếp, chỉ dùng thông tin sự kiện giao hàng đã xảy ra trước cutoff.
- Không dùng kết quả Jan–Aug để khẳng định forecast Apr đã có thể biết tại cutoff Mar; mỗi origin chỉ được dùng dữ liệu và folds không muộn hơn cutoff đó. Sep 2018 rất thưa (sau Silver-like filter chỉ còn một đơn), không phải holdout đáng tin cậy.

## Kiểm thử logic

Đã thêm `olist-lakehouse/tests/test_forecasting_core.py`. Core tests kiểm tra Ridge chuẩn hóa, tháng cutoff, SMA-3 khi đủ/thiếu review, giới hạn giá trị, đúng hai metric cho mỗi origin, target là tháng kế tiếp, metadata validation và việc thay đổi dữ liệu sau origin không làm đổi forecast/metrics của origin đó.

Chạy từ repository root: `python -m unittest discover -s olist-lakehouse\tests -p test_forecasting_core.py -v`.

Spark adapter đã chạy trên Spark 3.5.3 và Iceberg với fixture lấy mẫu từ CSV Olist trong repo: 530 đơn và 522 review, tối đa 25 đơn mỗi tháng trong giai đoạn 2016-09 đến 2018-08. Mẫu được dựng theo các bộ lọc timeline Silver và quy tắc GMV/valid của Gold. Adapter tạo 30 dòng cho 15 origin; forecast review của origin 2018-07 khớp phép tính as-of độc lập (4,25), không dùng review tạo sau cutoff. Các dòng fixture đã được xóa và truy vấn xác nhận không còn dòng mang prefix kiểm thử. Đây chưa phải kiểm thử toàn bộ 98 nghìn đơn hay toàn pipeline Bronze → Silver → Gold; cần chạy lại trên bảng Gold/Silver đầy đủ trước khi phát hành.

# Phụ lục C — Power BI

## Semantic model

1. Thêm bảng `monthly_forecast` qua hàm M `GoldTable("monthly_forecast")`, theo pattern hiện có; khai báo kiểu dữ liệu rõ trong Power Query/TMDL.
2. Dùng `Date` cho các trường tháng/ngày; `metric`, model và explanation là text; forecast/MAE/RMSE là số; số folds là integer; `generated_at` là UTC datetime.
3. Tháng được lưu dưới dạng ngày đầu tháng (`2018-03-01` cho origin Mar); `cutoff_date` là ngày cuối tháng (`2018-03-31`).
4. Không tạo relationship khiến forecast bị nhân dòng hoặc bị slicer vùng/ngành lọc ngoài ý muốn. Grain duy nhất là `(origin_month, metric)`.

## Trục tháng và measures

- Giữ slicer range hiện có trên `dim_date[Month Start]`.
- Tạo trục tháng forecast độc lập, có `month_start`, nhãn `YYYY-MM` và cột sort. Trục phải chứa các tháng actual và các `target_month` trong forecast.
- Với mỗi điểm trên trục, measure actual ánh xạ tháng về `dim_date` (ví dụ `TREATAS`) và vẫn tôn trọng range slicer.
- Measure forecast lấy tháng cuối của range slicer làm origin, rồi lọc `monthly_forecast` theo origin đó, metric đang vẽ và target tháng trên trục.
- Không có forecast cho origin/target thì trả blank; không lấy nhầm forecast của origin trước đó.
- Cả actual và forecast trong hai chart phải là tổng hệ thống. Bỏ filter từ các slicer phi thời gian trên trang hoặc tắt các tương tác tương ứng, đồng nhất cho cả hai series.

## Visuals và refresh

- Cập nhật `gmv_trend` và `quality_trend` trên `p1_executive_overview`; chuyển category axis sang trục tháng độc lập.
- GMV hiện là combo chart; đề xuất giữ actual dạng cột và thể hiện forecast thành đường. Review là line chart với actual và forecast thành hai series. Xác nhận trực quan trong Power BI Desktop trước khi merge.
- Màu đề xuất: GMV actual xanh dương/forecast xanh lá; review actual cam/forecast xanh lá. Tooltip gồm model, cutoff, MAE/RMSE đúng đơn vị, explanation ngắn.
- Sau khi ClickHouse load xong, refresh semantic model Import rồi xác nhận range Jan–Mar hiện actual Jan–Mar và forecast Apr; range kết thúc Feb hiện forecast Mar.
- Kiểm tra forecast không đổi theo slicer vùng/bang/category/payment type; không sửa cache `.pbi`, chỉ sửa TMDL/PBIR.

## Tài liệu tham chiếu

- [Gold mart design](./GOLD_DESIGN.md)
- [Gold transformations](../layers/gold/market/build_marts.py), [Silver transactions](../layers/silver/transactions.py)
- [ClickHouse schema](../layers/clickhouse/forecast/init_forecast.sql), [ClickHouse load](../layers/clickhouse/forecast/load_forecast.sql)
- [Pipeline entrypoint](../olist_pipeline.py), [Lakehouse runner](../run_lakehouse.bat)
- [Power BI order summary model](../../serving/olist-eda/powerbi/Olist%20Market%20Analysis.SemanticModel/definition/tables/order_summary.tmdl)
