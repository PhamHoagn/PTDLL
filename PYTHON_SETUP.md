# Hướng dẫn sử dụng môi trường Python trên Windows

Dự án sử dụng Python 3.12 với môi trường riêng tại `D:\PTDLL\.venv`.
Mở Docker Desktop và chờ Docker Engine chạy trước khi kiểm tra các dịch vụ.
Trong VS Code, mở `D:\PTDLL`, chọn **Python: Select Interpreter** và chọn
`D:\PTDLL\.venv\Scripts\python.exe`. Chọn cùng môi trường trong **Select Kernel**
nếu sử dụng notebook.

## Kích hoạt môi trường trong PowerShell

```powershell
cd D:\PTDLL
Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned
.\.venv\Scripts\Activate.ps1
python check_environment.py
python -m pip check
```

Execution Policy ở trên chỉ áp dụng cho cửa sổ PowerShell hiện tại.
Khi đầu dòng có `(.venv)`, môi trường đã được kích hoạt.
Để thoát môi trường, chạy `deactivate`.

## Kiểm tra mà không cần kích hoạt môi trường

Có thể gọi trực tiếp Python của dự án:

```powershell
cd D:\PTDLL
.\.venv\Scripts\python.exe check_environment.py
.\.venv\Scripts\python.exe -m pip check
```

Kết quả mong đợi là các dòng `PASS` và `No broken requirements found.`
Thông báo khóa API `not configured` có nghĩa là chưa khai báo khóa,
không phải lỗi cài đặt Python.

## Cài lại môi trường theo phiên bản đã lưu

Chỉ chạy khi cần tạo lại môi trường. Dùng đúng Python 3.12 đã có trên máy:

```powershell
cd D:\PTDLL
& 'C:\Users\Admin\AppData\Local\Programs\Python\Python312\python.exe' -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-lock.txt
```

`requirements.txt` liệt kê thư viện cần dùng; `requirements-lock.txt` lưu
chính xác phiên bản đã cài trên Windows. Môi trường Windows không dùng trực
tiếp được trong Ubuntu; nếu chuyển sang chạy Python trong WSL, cần tạo
môi trường Linux riêng.

## Khai báo khóa API

Khi đã có khóa NASA FIRMS và OpenAQ, mở file `D:\PTDLL\.env` và thêm hai dòng
dưới đây. Điền khóa của bạn sau dấu `=`:

```dotenv
FIRMS_MAP_KEY=
OPENAQ_API_KEY=
```

Lưu file rồi chạy lại `check_environment.py`. Script chỉ báo khóa đã được
cấu hình hay chưa, không in giá trị khóa và chưa kiểm tra khóa với nhà cung cấp.
Không đưa file `.env` chứa mật khẩu và khóa API lên Git.

## Phạm vi môi trường hiện tại

Môi trường phục vụ xử lý dữ liệu theo lô. MongoDB có cấu hình trong profile
`full` của Docker Compose nhưng chưa được bật. Spark và Sedona chưa được cài.

## Lưu ý về dữ liệu S3 local

Ngày 14/10/2026, S3 local được chuyển sang SeaweedFS 4.48 với Docker volume
`ptdll_s3_durable_data`. File thử nghiệm giữ nguyên sau restart và tạo lại
container; các file Bronze thực cũng được kiểm tra checksum sau restart.
Dữ liệu Bronze được lưu đồng thời trong `D:\PTDLL\data\bronze` và S3.
Giữ bản sao lưu tại `D:\PTDLL\backups`; không chạy `docker compose down --volumes`
nếu muốn giữ dữ liệu. Xem [pipeline dữ liệu](docs/PIPELINE_DU_LIEU.md) để chạy lô thu thập.
