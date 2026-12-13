# Báo cáo thử nghiệm dự báo GMV và điểm review

## 1. Mục tiêu và kết luận chính

Đây là báo cáo các thử nghiệm trước khi đưa hai dự báo vào dashboard. Thử nghiệm dùng dữ liệu Olist hiện có, không thay đổi pipeline sản phẩm và không huấn luyện mô hình để triển khai.

**Kết luận ngắn:**

- **GMV:** Ridge phân rã (dự báo số đơn hợp lệ và AOV riêng rồi nhân) được chọn trên validation, nhưng không thắng trên holdout cuối. Linear trend 6 tháng có MAE thấp nhất trên 8 tháng test. Kết quả hiện tại chưa đủ để khẳng định Ridge là lựa chọn tốt hơn baseline.
- **Điểm review:** SMA-3 as-of có MAE 0,166 trên test, tốt hơn Ridge as-of (0,186) và naive origin (0,206). Seasonal naive-12 tốt nhất trên test (0,115), nhưng chỉ có 3 fold validation; chưa đủ bằng chứng để chọn nó thay cho mô hình khác.
- **Chưa có mô hình nào được xác nhận là thắng ổn định.** Nên xem Ridge phân rã và SMA-3 là các cấu hình MVP tạm thời, không phải lựa chọn đã được chứng minh. Không nên dùng holdout này để đổi mô hình rồi tiếp tục báo cáo chính holdout đó như đánh giá độc lập.
- Mô hình điểm review dùng review đến cutoff origin, nhưng backtest chưa tái dựng đầy đủ trạng thái dữ liệu đơn tại từng thời điểm. GMV cũng dùng trạng thái đơn cuối cùng để xác định đơn hợp lệ. Vì vậy kết quả chỉ là đánh giá gần đúng theo thời gian, chưa phải backtest point-in-time hoàn chỉnh.

## 2. Kế hoạch thử nghiệm đã thực hiện

| Thử nghiệm | Mục đích |
|---|---|
| Đối chiếu cách dựng dữ liệu | Kiểm tra số lượng đơn kiểu Silver/Gold, chuỗi tháng và phép tính điểm review cấp đơn rồi tổng hợp theo tháng mua. |
| So sánh dự báo GMV | So Ridge dự báo trực tiếp, Ridge phân rã, naive, SMA-3, seasonal naive-12 và linear trend 6 tháng. Chọn alpha Ridge bằng validation. |
| Kiểm tra đầu vào GMV | Ablation: lần lượt bỏ chỉ số thời gian, từng lag; chỉ dùng lag số đơn hoặc lag AOV. |
| Diễn giải dự báo GMV | Tách thay đổi dự báo thành phần số đơn và phần AOV bằng phân rã số học, không diễn giải là quan hệ nhân quả. |
| So sánh dự báo review | So SMA-3 ngang trọng số theo tháng, SMA-3 gộp theo số đơn có review, SMA-6, naive origin as-of, trung bình mở rộng, seasonal naive-12 và Ridge. |
| Kiểm tra khả dụng review | Chỉ dùng review có `review_creation_date` không muộn hơn cutoff; đo coverage tại origin, cuối tháng mục tiêu và snapshot cuối. |
| Kiểm tra độ nhạy dữ liệu review | So tie-break `first`/`last` khi dữ liệu nguồn không đủ để tái tạo chính xác thứ tự phiên bản Bronze. |
| Kiểm tra actual thay đổi theo thời điểm | So điểm review quan sát được cuối tháng mục tiêu với điểm từ snapshot cuối; đây là chẩn đoán maturity, không phải một metric forecast thay thế. |

`late_rate` và `avg_delivery_days` không được đưa vào các mô hình trong backtest này. Muốn đánh giá chúng công bằng cần tái dựng được những sự kiện giao hàng đã xảy ra trước từng cutoff; dùng trạng thái giao hàng cuối cùng sẽ làm rò rỉ tương lai.

## 3. Dữ liệu và cách chia train / validation / test

### Dữ liệu thử nghiệm

- Dựng lại **98.059 đơn Silver-like** từ CSV, theo các điều kiện lọc timeline và liên kết đã có trong Silver; từ đó tạo chuỗi GMV Gold-like theo tháng.
- Chuỗi tháng liên tục từ 2016-09 đến 2018-10. Tháng 2016-11 và 2018-10 không có đơn hợp lệ; 2018-09 chỉ còn một đơn hợp lệ nên không dùng làm test.
- CSV review có 99.224 dòng và 98.410 `review_id` khác nhau. Sau khi áp dụng tập đơn Silver-like, tie-break `first` và `last` tạo lần lượt 97.038 và 97.037 dòng review đủ điều kiện.
- Với review, mỗi review được gán về **tháng mua đơn**. Tại một cutoff lịch sử chỉ giữ review có `review_creation_date <= cutoff_date`; tính điểm trung bình review trong mỗi đơn trước, rồi mới lấy trung bình các đơn trong tháng.

### Chia theo thời gian

Không xáo trộn dữ liệu. Mỗi fold dự báo đúng **một tháng kế tiếp** từ origin là tháng liền trước; cửa sổ train mở rộng theo thời gian:

| Giai đoạn | Target tháng | Cách sử dụng |
|---|---|---|
| Train khởi tạo | 2017-01 đến 2017-06 | Sáu target tháng đầu để bắt đầu backtest; lag đầu vào có thể lấy từ các tháng trước đó. |
| Validation | 2017-07 đến 2017-12 | Sáu fold theo thứ tự thời gian; dùng để chọn alpha Ridge và so sánh ứng viên trước holdout. |
| Test cuối | 2018-01 đến 2018-08 | Tám fold sau validation; kết quả không được dùng để chọn alpha hay điều chỉnh mô hình. |

Ở mỗi fold, chỉ các target tháng trước target đang dự báo mới được dùng làm train. Ví dụ, dự báo 2018-04 dùng target huấn luyện không muộn hơn 2018-03 và cutoff là cuối tháng 2018-03. Ridge chuẩn hóa feature riêng trong từng lần fit. Với mô hình review Ridge, nhãn các tháng lịch sử cũng được dựng theo những review đã có tại cutoff của fold hiện tại.

Seasonal naive-12 của review chỉ có **3 fold validation** dùng được vì điểm của cùng tháng năm trước còn thiếu ở các tháng đầu chuỗi. Do đó, chỉ số test tốt của mô hình này là tín hiệu cần kiểm tra thêm, không phải cơ sở đủ mạnh để chốt mô hình.

## 4. Kết quả GMV

### So sánh trên holdout cuối

MAE/RMSE được tính trên cùng 8 tháng test; đơn vị là Real Brazil (R$).

| Mô hình | MAE (R$) | RMSE (R$) |
|---|---:|---:|
| Linear trend 6 tháng | **83.656** | 113.679 |
| SMA-3 | 97.084 | **111.038** |
| Ridge dự báo trực tiếp | 98.329 | 124.679 |
| Naive — lấy GMV tháng liền trước | 104.606 | 126.099 |
| Ridge phân rã — số đơn × AOV | 107.578 | 122.768 |
| Seasonal naive-12 | 604.230 | 634.591 |

Validation chọn alpha=1 cho cả Ridge phân rã và Ridge trực tiếp. Ridge phân rã có MAE 104.989 R$ trên validation, thấp hơn linear trend 6 tháng (128.962 R$), nên được chọn trong validation. Trên holdout, linear trend tốt hơn; không được chọn lại mô hình bằng chính holdout này rồi coi kết quả là đánh giá khách quan.

![Dự báo GMV trên các tháng test](./experiment-results/gmv_test_forecasts.png)

![Sai số từng tháng của các mô hình GMV](./experiment-results/gmv_test_errors.png)

### Input nào có ích trong Ridge phân rã?

Các con số dưới đây là **ablation trên test** để chẩn đoán, không dùng để chọn lại mô hình:

| Biến thể | MAE (R$) |
|---|---:|
| Không có `time_index` | 83.147 |
| Bỏ lag 3 | 90.419 |
| Chỉ dùng lag số đơn | 96.821 |
| Ridge phân rã đầy đủ | 107.578 |
| Bỏ lag 1 | 107.985 |
| Chỉ dùng lag AOV | 152.734 |
| Bỏ lag 2 | 145.908 |

Trong cấu hình Ridge phân rã này, kết quả không cho thấy `time_index` giúp dự báo trên holdout; bỏ lag 2 làm sai số tăng nhiều. Tuy nhiên, do đây là phân tích trên cùng holdout dùng để đánh giá, các con số chỉ giúp hình thành giả thuyết cho một lần đánh giá mới, không phải căn cứ để tinh chỉnh và tuyên bố hiệu năng mới.

### Phân rã thay đổi GMV dự báo

So với GMV của origin, thay đổi dự báo có thể viết thành phần do số đơn và phần do AOV:

`GMV_dự_báo - GMV_origin = (số_đơn_dự_báo - số_đơn_origin) × AOV_origin + số_đơn_dự_báo × (AOV_dự_báo - AOV_origin)`

Trung bình 8 fold test, phần số đơn là **+R$108,0k**, phần AOV là **−R$16,3k**, tổng thay đổi dự báo là **+R$91,8k** mỗi tháng. Đây là phân rã số học của output mô hình, không chứng minh số đơn gây ra thay đổi GMV hay là giải thích nhân quả.

## 5. Kết quả điểm review

### So sánh trên holdout cuối

Actual dùng để chấm là điểm review cuối cùng trong CSV hiện có, được gán theo tháng mua đơn. Điểm này có thể thay đổi nếu review mới được bổ sung về sau.

| Mô hình | Số fold test | MAE (điểm) | RMSE (điểm) |
|---|---:|---:|---:|
| Seasonal naive-12 | 8 | **0,115** | **0,151** |
| SMA-3 gộp theo số đơn có review | 8 | 0,165 | 0,205 |
| SMA-3 ngang trọng số theo tháng | 8 | 0,166 | 0,203 |
| Ridge as-of (alpha=1, chọn trên validation) | 8 | 0,186 | 0,212 |
| Naive origin as-of | 8 | 0,206 | 0,264 |
| SMA-6 ngang trọng số theo tháng | 8 | 0,219 | 0,231 |
| Trung bình mở rộng | 8 | 0,229 | 0,243 |

Trên validation, Ridge alpha=1 có MAE 0,095; SMA-3 ngang trọng số theo tháng có MAE 0,121. Thứ hạng đổi trên test, nên kết quả không ủng hộ kết luận Ridge ổn định hơn SMA-3. Seasonal naive-12 cho kết quả test tốt nhất nhưng chỉ có 3 fold validation, nên chưa có đủ căn cứ để ưu tiên nó.

![Dự báo điểm review và actual cuối tháng mục tiêu](./experiment-results/review_test_forecasts.png)

### Coverage và thời điểm actual được quan sát

- Coverage review của origin trong 8 fold test trung bình **57%**, dao động **41–70%**. Đây là phần đơn ở tháng origin đã có review tại cutoff, không phải tỷ lệ dự báo đúng.
- Coverage của các đơn target cuối tháng mục tiêu trung bình **62%**; ở snapshot cuối, coverage trung bình **98,9%**. Các mẫu số sử dụng cùng tập đơn Silver-like, nên đây là so sánh mức độ hoàn thiện review theo thời gian trong dữ liệu đã dựng.
- Điểm target tính cuối tháng mục tiêu khác điểm từ snapshot cuối trung bình **0,164 điểm** theo trị tuyệt đối trên 8 tháng. Giá trị cuối tháng mục tiêu vì vậy là một ảnh chụp còn thiếu review, không nên nhầm với actual cuối cùng.
- Không đặt embargo hay thời gian chờ cố định. Input được xác định bằng ngày tạo review so với cutoff origin; actual tháng target cần được hiểu là kết quả sau khi dữ liệu review đã đến đủ hơn.

Độ nhạy tie-break review `first`/`last` rất nhỏ trong thí nghiệm này: SMA-3 có MAE lần lượt 0,1667 và 0,1660. Tuy vậy, dữ liệu CSV không giữ đủ thứ tự phiên bản Bronze để xác nhận chính xác tie-break nào phản ánh pipeline thực tế.

![Coverage review tại origin theo từng tháng dự báo](./experiment-results/review_origin_coverage.png)

## 6. Giới hạn và cách diễn giải

1. **Chưa có point-in-time hoàn chỉnh cho đơn hàng.** GMV hợp lệ phụ thuộc `order_status` cuối cùng. Tập đơn Silver-like cũng đã áp dụng quy tắc lọc timeline từ snapshot hiện tại. Điều này có thể khiến một fold lịch sử dùng thông tin chưa sẵn có tại cutoff.
2. **Actual review có thể được cập nhật.** Input review tuân thủ cutoff ngày tạo, nhưng actual test là snapshot cuối của CSV hiện có. Đánh giá lại trên snapshot khác có thể cho sai số khác.
3. **Ít fold.** Chỉ có 8 tháng test; seasonal naive-12 có 3 fold validation. Không đủ dữ liệu để kết luận về độ ổn định dài hạn hay tính mùa vụ.
4. **Dữ liệu cuối chuỗi thưa.** 2018-09 chỉ có một đơn hợp lệ; 2018-10 không có đơn hợp lệ. Hai tháng này không được dùng làm holdout đáng tin cậy.
5. **Ablation và phân rã không phải nhân quả.** Ablation dùng test để phân tích sau đánh giá; không dùng để chọn biến thể triển khai. Phân rã GMV chỉ mô tả phép tính của dự báo.
6. **Chưa đánh giá interval hay drift.** Báo cáo chỉ có dự báo điểm và sai số lịch sử; không có khoảng tin cậy, giám sát vận hành hay bằng chứng dữ liệu tương lai.

## 7. Khuyến nghị

- Giữ **Ridge phân rã GMV** và **SMA-3 as-of review** ở trạng thái đề xuất tạm thời nếu cần tiếp tục thiết kế MVP; không mô tả chúng là mô hình thắng cuộc dựa trên kết quả hiện tại.
- Trước khi gọi là mô hình được xác nhận, cần có thêm giai đoạn kiểm định độc lập hoặc dữ liệu theo thời gian mới. Khi đó có thể đưa linear trend 6 tháng và seasonal naive-12 vào tập ứng viên mà không tái sử dụng holdout này để chọn.
- Nếu không thể có dữ liệu mới, hãy báo cáo rõ đây là **demo/backtest trên dữ liệu Olist lịch sử**, kèm các giới hạn point-in-time; tránh diễn giải như hiệu năng triển khai thực tế.
- Chưa thêm `late_rate` hay `avg_delivery_days` vào mô hình. Chỉ xem xét lại sau khi có thể dựng giá trị as-of từ sự kiện giao hàng phát sinh trước cutoff.

## 8. Tái lập và tệp kết quả

Notebook đã chạy end-to-end trong môi trường Python cục bộ. Có thể mở và chọn **Run All** trong [notebook thử nghiệm](../notebooks/ml_forecasting_experiments.ipynb). Mã nguồn dạng script tương ứng nằm tại [ml_forecasting_experiments.py](../notebooks/ml_forecasting_experiments.py); chạy lại sẽ tái tạo các CSV và biểu đồ trong [experiment-results](./experiment-results).

Các bảng kết quả chi tiết:

- [GMV validation](./experiment-results/gmv_validation_scores.csv), [GMV test](./experiment-results/gmv_test_scores.csv), [GMV ablation](./experiment-results/gmv_test_ablation_predictions.csv), [phân rã số đơn/AOV](./experiment-results/gmv_count_aov_decomposition.csv).
- [Review validation](./experiment-results/review_validation_scores.csv), [review test](./experiment-results/review_test_scores.csv), [dự báo và coverage từng tháng](./experiment-results/review_test_predictions.csv), [độ nhạy dedup](./experiment-results/review_duplicate_sensitivity.csv).
