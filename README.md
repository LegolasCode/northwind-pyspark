# Northwind ETL Data Warehouse Using PySpark

## 1. Project Overview

Proyek ini mengimplementasikan proses **Extract, Transform, Load (ETL)** menggunakan Python dan Apache PySpark untuk membangun Data Warehouse berdasarkan database operasional Northwind.

Data diekstraksi dari database sumber Northwind ke Oracle Staging Schema, diperiksa kualitasnya, dibersihkan dan ditransformasikan menjadi curated dataset berformat Parquet, kemudian dimuat ke Oracle Data Warehouse. Tahap akhir melakukan validasi struktur, kualitas, grain, dan integritas data warehouse.

Data Warehouse menggunakan pendekatan **dimensional modeling dengan Star Schema**, yang terdiri dari enam dimension tables dan satu fact table.

### Project Objectives

- Mengimplementasikan pipeline ETL menggunakan PySpark.
- Memisahkan penyimpanan data staging, curated, dan Data Warehouse.
- Memeriksa kualitas data sebelum transformasi.
- Membersihkan dan menstandarkan data menggunakan PySpark.
- Membentuk dimension dan fact tables dengan surrogate keys.
- Menerapkan validasi pasca-loading.
- Menyediakan proses eksekusi terpusat melalui satu pipeline runner.
- Menggunakan logging terpusat untuk memudahkan pemantauan dan troubleshooting.

---

## 2. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Bahasa pemrograman |
| Apache Spark 4.3.0 / PySpark 4.3.0 | Pemrosesan dan transformasi data menggunakan Spark Standalone |
| Oracle Database | Staging dan Data Warehouse |
| Oracle JDBC Driver (`ojdbc11.jar`) | Koneksi Spark ke Oracle |
| Jupyter Notebook | Eksplorasi, pengembangan, dan pengujian ETL |
| Parquet | Penyimpanan curated dataset |
| `python-dotenv` | Pengelolaan konfigurasi melalui environment variables |
| pandas dan openpyxl | Ekspor laporan Data Quality Check ke Excel |
| SQL Developer | Administrasi dan pemeriksaan Oracle Database |
| Windows Task Scheduler | Opsi penjadwalan pipeline di lingkungan Windows |

Versi Python dan PySpark di atas merupakan versi lingkungan proyek saat dokumentasi ini diperbarui. Lingkungan pengujian menggunakan Java 17 dan distribusi Spark `spark-4.3.0-bin-hadoop3`.

---

## 3. Architecture

Pipeline memisahkan data ke dalam tiga lapisan penyimpanan utama:

1. **Staging** — salinan data hasil ekstraksi dari sumber.
2. **Curated** — data yang telah dibersihkan dan disimpan sebagai Parquet.
3. **Data Warehouse** — tabel dimensi dan fakta untuk kebutuhan analitik.

### High-Level ETL Data Architecture

```text
                  NORTHWIND DATABASE
                         |
                         v
                      EXTRACTION
                         |
                         v
                 ORACLE STAGING SCHEMA
                      MG_STAGING
                         |
                         v
                 STAGING DATA QUALITY
                         |
                         v
                DATA TRANSFORMATION
                       PySpark
                         |
                    Cleaning / Trim
                         |
                         v
                 CURATED DATA (PARQUET)
                         |
                 +--------+--------+
                 |                 |
                 v                 v
          DIMENSION ETL         FACT ETL
                 |                 |
                 v                 |  Dimension lookup
           DIMENSION TABLES <------+
                 |                 |
                 +--------+--------+
                         |
                         v
                 ORACLE DATA WAREHOUSE
                   MG_DATAWAREHOUSE
                         |
                         v
               DATA WAREHOUSE VALIDATION
                         |
                         v
                VALIDATED ANALYTICAL DATA
```

### Spark Standalone Cluster Architecture

Pemrosesan PySpark pada proyek ini dikonfigurasi menggunakan **Spark Standalone**. Spark Master mengelola resource cluster, sedangkan Spark Worker menyediakan resource komputasi tempat Executor dijalankan.

```text
                 PYTHON ETL MODULE / DRIVER
                           |
                           v
                     SPARK MASTER
                  (resource allocation)
                           |
                 +---------+---------+
                 |                   |
                 v                   v
           SPARK WORKER 1      SPARK WORKER 2
             Executor            Executor
             Task execution      Task execution
                 |                   |
                 +---------+---------+
                           |
                           v
              ORACLE / SHARED DATA STORAGE
```

Komponen utamanya:

| Component | Responsibility |
|---|---|
| Spark Master | Menerima registrasi Worker dan mengelola alokasi resource untuk aplikasi Spark. Master tidak menjalankan task transformasi. |
| Spark Worker | Menyediakan CPU dan memori pada node cluster serta menjalankan proses Executor. |
| Driver | Menjalankan program PySpark, membentuk rencana eksekusi, dan mengoordinasikan Spark Application. |
| Executor | Proses pada Worker yang mengeksekusi task dan menyimpan data sementara sesuai kebutuhan aplikasi. |
| Task | Unit pekerjaan yang dijadwalkan untuk memproses satu partisi pada suatu stage. |

Spark membagi pekerjaan DataFrame/RDD menjadi stage dan task. Driver melalui scheduler menjadwalkan task ke Executor yang tersedia. Pembagian task dilakukan otomatis oleh Spark berdasarkan partisi, operasi, dependensi, dan resource. Data Engineer dapat memengaruhi paralelisme melalui jumlah partisi dan konfigurasi resource.

**Jumlah Worker tidak sama dengan jumlah modul ETL.** Satu Spark Application dapat menggunakan Executor dari beberapa Worker sekaligus. Sebaliknya, beberapa modul yang dijalankan sebagai proses Python terpisah dapat membuat Spark Application masing-masing dan meminta resource dari Master yang sama.

Worker dapat berjalan pada mesin yang sama dengan Master untuk pengujian, atau pada beberapa server fisik untuk membentuk cluster lintas mesin. Untuk cluster multi-node, seluruh node harus memiliki konektivitas jaringan dan akses ke sumber/tujuan data. Direktori lokal `data/curated/northwind/` tidak otomatis tersedia pada komputer lain. Gunakan shared storage atau distributed storage yang dapat diakses semua node jika Parquet akan dibaca lintas mesin.

Arsitektur Spark mengatur komputasi, sedangkan urutan extraction, DQC, transformation, dimension, fact, dan validation tetap diatur oleh pipeline runner.

### Database schemas

| Schema | Fungsi |
|---|---|
| `MG_STAGING` | Menyimpan data hasil ekstraksi dari database Northwind. |
| `MG_DATAWAREHOUSE` | Menyimpan enam dimension tables dan satu fact table hasil transformasi. |

Staging dan Data Warehouse dipisahkan agar data sumber hasil ekstraksi tidak tercampur dengan struktur analitik.

---

## 4. Source Data

Sumber data adalah database Northwind. Delapan tabel digunakan dalam proses ETL.

| Source table | Keterangan |
|---|---|
| `CATEGORIES` | Kategori produk |
| `CUSTOMERS` | Data pelanggan |
| `EMPLOYEES` | Data karyawan |
| `ORDERS` | Header transaksi pemesanan |
| `ORDER_DETAILS` | Detail produk pada setiap transaksi |
| `PRODUCTS` | Data produk |
| `SHIPPERS` | Perusahaan pengiriman |
| `SUPPLIERS` | Pemasok produk |

Tabel staging yang digunakan pada implementasi PySpark memakai prefix `STG_SPARK_`, yaitu:

- `STG_SPARK_CATEGORIES`
- `STG_SPARK_CUSTOMERS`
- `STG_SPARK_EMPLOYEES`
- `STG_SPARK_ORDERS`
- `STG_SPARK_ORDER_DETAILS`
- `STG_SPARK_PRODUCTS`
- `STG_SPARK_SHIPPERS`
- `STG_SPARK_SUPPLIERS`

---

## 5. ETL Process

### 5.1 Extraction to Staging

**Module:** `src.extraction.extract_to_staging`

Modul extraction membaca delapan tabel sumber Northwind dan memuatnya ke Oracle schema `MG_STAGING`.

Tujuan tahap ini adalah menyediakan salinan data sumber di staging agar pemeriksaan kualitas dan transformasi dapat dilakukan tanpa mengubah database sumber.

Mode pemuatan extraction mengikuti implementasi Full Refresh proyek. Karena itu, menjalankan ulang pipeline akan mengulangi proses extraction dari awal, bukan melanjutkan dari tahap terakhir yang gagal.

### 5.2 Staging Data Quality Check (DQC)

**Module:** `src.quality.data_quality`

DQC memeriksa data yang berada di Oracle staging sebelum data masuk ke tahap cleaning dan transformation.

Jenis pemeriksaan yang diimplementasikan meliputi:

- Null check pada kolom yang diwajibkan.
- Duplicate check berdasarkan primary key atau business key.
- Whitespace check pada kolom teks.
- Referential integrity check untuk relasi antar tabel.
- Business rule check, misalnya harga dan freight tidak negatif, quantity harus positif, dan discount berada pada rentang yang valid.

DQC menghasilkan ringkasan pemeriksaan dan daftar isu. Laporan diekspor ke:

```text
data/data_quality/Northwind_DQC_Report.xlsx
```

Workbook laporan memuat ringkasan dan detail hasil pemeriksaan, termasuk isu pada record yang teridentifikasi oleh proses DQC.

Temuan whitespace pada beberapa kolom `CUSTOMERS`, `ORDERS`, dan `SUPPLIERS` ditangani pada tahap cleaning. Pemeriksaan DQC tidak dengan sendirinya mengubah data staging.

**Catatan operasional:** tutup file Excel laporan sebelum menjalankan ulang DQC apabila file tersebut sedang terbuka. Windows dapat mengunci workbook sehingga proses ekspor tidak dapat menimpanya.

### 5.3 Data Transformation and Cleaning

**Module:** `src.transformation.data_transformation`

Tahap ini membaca tabel staging menggunakan PySpark, melakukan cleaning, dan menyimpan hasilnya sebagai curated dataset berformat Parquet.

Aktivitas utamanya meliputi:

- Membersihkan whitespace di awal dan akhir nilai string menggunakan `trim`.
- Menyiapkan representasi data yang konsisten untuk transformasi dimensi dan fakta.
- Menyesuaikan struktur dan tipe data sesuai kebutuhan Data Warehouse.
- Menulis hasil transformasi ke direktori curated.

Lokasi curated dataset:

```text
data/curated/northwind/
```

Curated Parquet merupakan **sumber utama** untuk proses transformasi dimension dan fact. Dengan demikian, modul-modul setelah tahap ini tidak perlu membaca ulang tabel staging untuk membentuk tabel Data Warehouse.

### 5.4 Dimension Transformation and Loading

**Module:** `src.dimension.transform_dimension`

Modul ini membaca curated dataset dan membentuk enam dimension tables di schema `MG_DATAWAREHOUSE`.

| Dimension table | Business key | Surrogate key |
|---|---|---|
| `D_SPARK_CUSTOMER` | `CUSTOMER_ID` | `CUSTOMER_SK` |
| `D_SPARK_PRODUCT` | `PRODUCT_ID` | `PRODUCT_SK` |
| `D_SPARK_EMPLOYEE` | `EMPLOYEE_ID` | `EMPLOYEE_SK` |
| `D_SPARK_SUPPLIER` | `SUPPLIER_ID` | `SUPPLIER_SK` |
| `D_SPARK_SHIPPER` | `SHIPPER_ID` | `SHIPPER_SK` |
| `D_SPARK_DATE` | `FULL_DATE` | `DATE_SK` |

Karakteristik desain:

- Business key berasal dari identitas data sumber.
- Surrogate key digunakan sebagai key internal Data Warehouse.
- Menggunakan pendekatan **Slowly Changing Dimension Type 1 (SCD Type 1)**.
- Atribut kategori produk disimpan pada product dimension (denormalisasi); tidak dibuat category dimension tersendiri.
- `DATE_SK` menggunakan format `YYYYMMDD`.
- Date dimension mendukung beberapa peran tanggal pada fact table (*role-playing dimension*).

SCD Type 1 berarti perubahan atribut dimensi memperbarui nilai yang tersimpan dan tidak mempertahankan histori nilai sebelumnya.

### 5.5 Fact Transformation and Loading

**Module:** `src.fact.transform_fact`

Fact table yang dibentuk adalah:

```text
MG_DATAWAREHOUSE.FT_SPARK_ORDER_DETAIL
```

Fact dibentuk menggunakan curated data dari `ORDERS`, `ORDER_DETAILS`, dan `PRODUCTS`. Modul juga membaca dimension tables dari Oracle untuk memperoleh surrogate keys.

**Fact grain:** satu record merepresentasikan satu baris detail produk dalam satu order.

Natural key sumber untuk mengidentifikasi detail transaksi adalah kombinasi:

```text
ORDER_ID + PRODUCT_ID
```

Di dalam fact table, `PRODUCT_ID` direpresentasikan dengan `PRODUCT_SK`.

#### Fact table columns

| Column | Keterangan |
|---|---|
| `ORDER_ID` | Degenerate dimension / identitas order |
| `CUSTOMER_SK` | Key ke customer dimension |
| `PRODUCT_SK` | Key ke product dimension |
| `EMPLOYEE_SK` | Key ke employee dimension |
| `SHIPPER_SK` | Key ke shipper dimension |
| `ORDER_DATE_SK` | Key tanggal order |
| `REQUIRED_DATE_SK` | Key tanggal yang diminta |
| `SHIPPED_DATE_SK` | Key tanggal pengiriman |
| `UNIT_PRICE` | Harga satuan |
| `QUANTITY` | Jumlah produk |
| `DISCOUNT` | Rasio diskon |
| `EXTRACT_DATE_SK` | Key tanggal ekstraksi |
| `SUPPLIER_SK` | Key ke supplier dimension |
| `QUANTITY_PER_UNIT` | Deskripsi kuantitas/kemasan per unit dari data produk |

#### Dimension lookup

Sebelum loading, modul melakukan lookup untuk memperoleh `CUSTOMER_SK`, `PRODUCT_SK`, `EMPLOYEE_SK`, `SHIPPER_SK`, `SUPPLIER_SK`, serta date keys.

`SHIPPER_SK`, `REQUIRED_DATE_SK`, dan `SHIPPED_DATE_SK` dapat bernilai NULL sesuai kondisi data sumber. Key wajib lainnya harus tersedia.

`QUANTITY_PER_UNIT` merupakan atribut deskriptif berbentuk teks, bukan measure numerik yang dapat dijumlahkan.

#### Measures

- `UNIT_PRICE`
- `QUANTITY`
- `DISCOUNT`

Contoh metrik turunan untuk analisis:

```text
Gross Sales   = UNIT_PRICE * QUANTITY
Total Discount = UNIT_PRICE * QUANTITY * DISCOUNT
Net Sales     = UNIT_PRICE * QUANTITY * (1 - DISCOUNT)
```

Perhitungan tersebut belum memperhitungkan pajak maupun biaya pengiriman.

### 5.6 Data Warehouse Validation

**Module:** `src.validation.datawarehouse_validation`

Tahap validasi membaca tujuh tabel Data Warehouse dan memeriksa kesesuaian hasil loading terhadap desain yang ditetapkan.

Validasi mencakup:

1. Koneksi dan ketersediaan tabel.
2. Struktur tabel dan jumlah record.
3. Null dan duplikasi surrogate key pada dimension tables.
4. Null pada kolom fact yang diwajibkan.
5. Keunikan grain fact berdasarkan `ORDER_ID` dan `PRODUCT_SK`.
6. Referential integrity antara fact dan dimension tables.
7. Kesesuaian `DATE_SK` dengan `FULL_DATE`.
8. Validitas measure, termasuk harga, quantity, dan discount.
9. Konsistensi relasi produk dan supplier.
10. Preview agregasi fact untuk pemeriksaan analitik.

Validasi bersifat pemeriksaan pasca-loading dan tidak dimaksudkan untuk mengubah data Data Warehouse.

---

## 6. Data Warehouse Model

Data Warehouse menggunakan Star Schema dengan satu fact table sebagai pusat model dan enam dimension tables sebagai tabel referensi.

### Dimension tables

1. `D_SPARK_CUSTOMER`
2. `D_SPARK_PRODUCT`
3. `D_SPARK_EMPLOYEE`
4. `D_SPARK_SUPPLIER`
5. `D_SPARK_SHIPPER`
6. `D_SPARK_DATE`

### Fact table

1. `FT_SPARK_ORDER_DETAIL`

### Model characteristics

- Fact grain adalah satu baris per order detail.
- Fact table menyimpan `ORDER_ID` sebagai degenerate dimension.
- Surrogate keys menghubungkan fact dengan dimension tables.
- `D_SPARK_DATE` digunakan untuk beberapa atribut tanggal.
- Informasi kategori disimpan di product dimension.
- Dimension menggunakan SCD Type 1.

---

## 7. Project Structure

Struktur utama proyek disusun untuk memisahkan konfigurasi, data, modul ETL, notebook, dan laporan.

```text
NORTHWIND_PYSPARK_DWH/
|
+-- config/
|   +-- __init__.py
|   +-- settings.py
|   +-- logging_config.py
|   +-- spark_config.py
|
+-- data/
|   +-- curated/
|   |   +-- northwind/
|   |       +-- CATEGORIES/
|   |       +-- CUSTOMERS/
|   |       +-- EMPLOYEES/
|   |       +-- ORDERS/
|   |       +-- ORDER_DETAILS/
|   |       +-- PRODUCTS/
|   |       +-- SHIPPERS/
|   |       +-- SUPPLIERS/
|   |
|   +-- data_quality/
|       +-- Northwind_DQC_Report.xlsx
|
+-- drivers/
|   +-- ojdbc11.jar
|
+-- logs/
|   +-- northwind_etl.log
|
+-- notebooks/
|   +-- 01_data_extraction.ipynb
|   +-- 02_extract_to_staging.ipynb
|   +-- 03_data_quality_check.ipynb
|   +-- 04_data_transformation.ipynb
|   +-- 05_transform_dimension.ipynb
|   +-- 06_transform_fact.ipynb
|   +-- 07_datawarehouse_validation.ipynb
|
+-- src/
|   +-- extraction/
|   |   +-- extract_to_staging.py
|   +-- quality/
|   |   +-- data_quality.py
|   +-- transformation/
|   |   +-- data_transformation.py
|   +-- dimension/
|   |   +-- transform_dimension.py
|   +-- fact/
|   |   +-- transform_fact.py
|   +-- validation/
|       +-- datawarehouse_validation.py
|
+-- tests/
+-- .env
+-- .gitignore
+-- requirements.txt
+-- run_pipeline.py
+-- README.md
```

Nama atau lokasi notebook dapat berbeda mengikuti file aktual pada direktori proyek. Direktori data curated dan file laporan dibuat atau diisi ketika pipeline berjalan. Folder `.venv` tidak ditampilkan karena merupakan lingkungan virtual lokal.

---

## 8. Configuration and Database Connectivity

### Environment configuration

Konfigurasi proyek dikelola melalui `config/settings.py` dan environment variables yang disimpan di file `.env`.

File `.env` berisi informasi sensitif seperti host, service name, username, dan password Oracle. **Jangan commit file `.env` ke Git repository.**

Contoh variabel konfigurasi (sesuaikan nama variabel dengan `config/settings.py` yang digunakan):

```dotenv
ORACLE_HOST=your_oracle_host
ORACLE_PORT=1522
ORACLE_SERVICE=XEPDB1

SOURCE_USER=your_source_user
SOURCE_PASSWORD=your_source_password

STAGING_USER=your_staging_user
STAGING_PASSWORD=your_staging_password

DW_USER=your_dw_user
DW_PASSWORD=your_dw_password
```

Gunakan nilai aktual di lingkungan lokal. Jangan menuliskan password asli ke README, notebook, atau source code.

### Spark Standalone configuration

SparkSession untuk modul yang membutuhkan Spark dibuat melalui factory terpusat:

```python
from config.spark_config import get_spark_session

spark = get_spark_session(app_name="Northwind_Data_Transformation")
```

Factory tersebut membaca konfigurasi Spark dari environment sehingga mode eksekusi tidak perlu ditulis ulang pada setiap modul. Modul yang hanya menjalankan operasi SQL/database dan tidak menggunakan Spark tidak perlu membuat SparkSession.

Contoh konfigurasi `.env` untuk Spark Standalone (sesuaikan alamat IP, resource, dan nama variabel dengan lingkungan aktual):

```dotenv
SPARK_MODE=STANDALONE
SPARK_MASTER_URL=spark://192.168.56.1:7077
SPARK_DRIVER_HOST=192.168.56.1
SPARK_DRIVER_BIND_ADDRESS=0.0.0.0
SPARK_EXECUTOR_CORES=1
SPARK_EXECUTOR_MEMORY=1g
SPARK_MAX_CORES=4
SPARK_SHUFFLE_PARTITIONS=8
SPARK_APP_NAME=Northwind_PySpark_DataWarehouse
```

Keterangan:

| Variable | Fungsi |
|---|---|
| `SPARK_MODE` | Memilih mode eksekusi, misalnya `LOCAL` atau `STANDALONE`. |
| `SPARK_MASTER_URL` | URL Spark Master, misalnya `spark://<master-host>:7077`. |
| `SPARK_DRIVER_HOST` | Alamat IP/hostname Driver yang dapat dijangkau Worker. |
| `SPARK_DRIVER_BIND_ADDRESS` | Interface tempat Driver melakukan bind. |
| `SPARK_EXECUTOR_CORES` | Jumlah core per Executor. |
| `SPARK_EXECUTOR_MEMORY` | Alokasi memori per Executor. |
| `SPARK_MAX_CORES` | Batas total core yang dapat digunakan aplikasi pada Standalone. |
| `SPARK_SHUFFLE_PARTITIONS` | Jumlah partisi default untuk operasi shuffle SQL/DataFrame. |
| `SPARK_APP_NAME` | Nama default aplikasi Spark. |

Alamat `192.168.56.1` di atas merupakan contoh dari lingkungan pengujian, bukan alamat universal. Ganti dengan alamat Master yang benar dan dapat dijangkau dari Driver/Worker. `SPARK_MAX_CORES` harus disesuaikan dengan total kapasitas Worker dan kebutuhan aplikasi. Menambah Worker saja tidak menambah core yang dapat dipakai aplikasi apabila batas ini tetap lebih rendah.

Untuk mode Local, ubah `SPARK_MODE=LOCAL` sesuai dukungan `config.spark_config`. Periksa file `spark_config.py` sebagai sumber kebenaran untuk nama environment variable dan properti Spark yang benar-benar diterapkan.

### Menjalankan Spark Standalone

Pada mesin Master, jalankan dari direktori instalasi Spark:

```powershell
Set-Location C:\spark\spark-4.3.0-bin-hadoop3
.\bin\spark-class.cmd org.apache.spark.deploy.master.Master --host <MASTER_IP> --port 7077 --webui-port 8080
```

Pada setiap mesin Worker:

```powershell
Set-Location C:\spark\spark-4.3.0-bin-hadoop3
.\bin\spark-class.cmd org.apache.spark.deploy.worker.Worker spark://<MASTER_IP>:7077 --host <WORKER_IP> --port 7078 --webui-port 8081 --cores 2 --memory 2g
```

Sesuaikan alamat IP, port, cores, dan memory dengan lingkungan aktual. Jika beberapa Worker berjalan pada mesin yang sama, gunakan port Worker dan Web UI yang berbeda. Periksa log startup dan Spark Master Web UI untuk memastikan Worker berstatus `ALIVE`.

Master mengelola resource cluster, tetapi Driver tetap mengoordinasikan setiap Spark Application. Pada deployment client mode, Driver berjalan pada mesin yang mengirimkan aplikasi; karena itu alamat Driver dan port komunikasinya harus dapat dijangkau oleh Worker. Pastikan firewall mengizinkan komunikasi Spark dan koneksi JDBC/Oracle yang diperlukan.

### Oracle JDBC

JDBC URL yang digunakan proyek:

```text
jdbc:oracle:thin:@//<ORACLE_HOST>:1522/XEPDB1
```

Driver:

```text
drivers/ojdbc11.jar
```

Spark dikonfigurasi agar JDBC driver tersedia bagi JVM. Lokasi JAR dan properti koneksi dikelola melalui konfigurasi proyek.

### Python virtual environment

Buat virtual environment menggunakan Python 3.11:

```powershell
python -3.11 -m venv .venv
```

Aktifkan pada Windows PowerShell:

```powershell
.\.venv\Scripts\Activate.ps1
```

Jika launcher `py` tidak tersedia, gunakan executable Python 3.11 dengan path lengkap, misalnya:

```powershell
& "C:\Path\To\Python311\python.exe" -m venv .venv
```

Install dependencies:

```powershell
python -m pip install --upgrade pip
python -m pip install -r requirements.txt
```

Pastikan interpreter yang digunakan memang Python 3.11:

```powershell
python --version
python -m pip check
```

---

## 9. Running the ETL Pipeline

### Recommended execution: one command

Pipeline terpusat dijalankan melalui `run_pipeline.py` dari root project:

```powershell
python run_pipeline.py
```

Runner mengeksekusi modul ETL secara berurutan menggunakan interpreter Python yang sama dengan interpreter pemanggil (`sys.executable`).

Urutan proses:

| Sequence | Python module | Process |
|---|---|---|
| 1 | `src.extraction.extract_to_staging` | Extract Northwind ke Oracle staging |
| 2 | `src.quality.data_quality` | Staging Data Quality Check |
| 3 | `src.transformation.data_transformation` | Cleaning dan curated Parquet generation |
| 4 | `src.dimension.transform_dimension` | Dimension transformation dan loading |
| 5 | `src.fact.transform_fact` | Fact transformation dan loading |
| 6 | `src.validation.datawarehouse_validation` | Data Warehouse validation |

Runner menerapkan prinsip **fail-fast**: jika satu modul mengembalikan exit code non-zero, proses pipeline dihentikan dan modul setelahnya tidak dijalankan. Dengan demikian, kegagalan tidak diteruskan diam-diam ke tahap berikutnya.

**Penting:** menjalankan ulang `python run_pipeline.py` akan memulai pipeline dari tahap extraction. Runner bukan mekanisme resume dari modul yang terakhir gagal.

### Running individual modules

Untuk pengembangan atau troubleshooting, setiap modul dapat dijalankan secara terpisah dari root project:

```powershell
python -m src.extraction.extract_to_staging
python -m src.quality.data_quality
python -m src.transformation.data_transformation
python -m src.dimension.transform_dimension
python -m src.fact.transform_fact
python -m src.validation.datawarehouse_validation
```

Penggunaan `python -m` membantu Python mengenali modul sebagai bagian dari package proyek.

### Role of Jupyter notebooks

Notebook digunakan untuk eksplorasi data, pengembangan, debugging, dan dokumentasi proses. Untuk eksekusi ETL terjadwal atau berulang, gunakan modul Python melalui `run_pipeline.py`, bukan menjalankan notebook satu per satu secara manual.

---

## 10. Logging and Output Reports

Logging terpusat dikonfigurasi melalui:

```text
config/logging_config.py
```

File log utama:

```text
logs/northwind_etl.log
```

Logging digunakan untuk merekam informasi proses, status tahapan, durasi, dan error agar troubleshooting dapat dilakukan dari satu lokasi. Konfigurasi menggunakan rotating log file sehingga ukuran log tidak terus bertambah tanpa batas.

Output penting proyek:

| Output | Lokasi |
|---|---|
| Curated Parquet | `data/curated/northwind/` |
| DQC Excel report | `data/data_quality/Northwind_DQC_Report.xlsx` |
| Central ETL log | `logs/northwind_etl.log` |
| Oracle staging | Schema `MG_STAGING` |
| Oracle Data Warehouse | Schema `MG_DATAWAREHOUSE` |

---

## 11. Spark Standalone Operations and Monitoring

Spark Master Web UI secara default menggunakan port `8080`, kecuali port tersebut sudah digunakan atau konfigurasi memilih port lain. Worker Web UI menggunakan port yang ditentukan saat Worker dijalankan.

Gunakan Master Web UI untuk memeriksa:
- Status Worker (`ALIVE` atau tidak).
- Total resource CPU dan memori yang tersedia.
- Spark Applications yang sedang berjalan atau telah selesai.
- Executor yang dialokasikan untuk aplikasi.

Spark Application UI (umumnya port `4040` pada mesin Driver) digunakan untuk memeriksa Jobs, Stages, Tasks, Executors, dan Storage. Port ini tersedia selama aplikasi aktif, kecuali event logging dan History Server dikonfigurasi.

Untuk troubleshooting performa, bandingkan jumlah partisi, jumlah task, durasi stage, executor cores, dan waktu setiap modul ETL. Jumlah Worker yang lebih banyak tidak selalu membuat pipeline lebih cepat. Workload kecil, operasi yang menunggu Oracle/JDBC, shuffle, disk I/O, dan overhead jaringan dapat membatasi manfaat paralelisme.

### Cluster deployment notes

- Untuk pengujian, Master dan Worker boleh berjalan pada satu komputer.
- Untuk cluster multi-node, jalankan Master pada host yang stabil dan Worker pada mesin komputasi yang terhubung melalui jaringan.
- Jangan menganggap direktori lokal `data/curated/northwind/` otomatis dapat diakses dari semua Worker. Pada deployment multi-node, gunakan shared storage/distributed storage atau lokasi data yang dapat diakses semua node.
- Hindari menjalankan dua proses Full Refresh secara bersamaan pada target database yang sama.
- Driver harus dapat berkomunikasi dengan Executor. Mengatur `SPARK_DRIVER_HOST` saja tidak menggantikan konfigurasi firewall dan routing jaringan.

## 12. Data Refresh and Operational Considerations

Implementasi pipeline menggunakan pendekatan Full Refresh pada proses extraction dan loading yang dikonfigurasi untuk refresh. Karena itu, pipeline harus dijalankan dengan memperhatikan urutan dan kondisi tabel target.

Hal-hal yang perlu diperhatikan:

- Jalankan pipeline dari root project agar konfigurasi dan relative paths ditemukan dengan benar.
- Pastikan Oracle dapat diakses dan kredensial pada `.env` valid.
- Pastikan `ojdbc11.jar` tersedia di lokasi yang dikonfigurasi.
- Tutup workbook DQC sebelum ekspor ulang.
- Jangan menjalankan dua proses Full Refresh secara bersamaan pada target schema yang sama.
- Pastikan dependency antar tabel dan foreign key Oracle diperhatikan ketika melakukan pengosongan atau pemuatan ulang tabel.
- Simpan backup data penting sebelum perubahan skema atau eksperimen Full Refresh.
- Jika suatu modul gagal, periksa error pertama pada log modul dan `logs/northwind_etl.log`; jangan hanya melihat error lanjutan dari runner.

Full Refresh mengulang pemuatan data dan tidak sama dengan incremental load. Pipeline ini belum didokumentasikan sebagai CDC atau incremental processing.

---

## Benchmark Observation

Pada salah satu pengujian terbaru, Spark Local membutuhkan 21 menit 30 detik, sedangkan Spark Standalone dengan dua Worker membutuhkan 19 menit 8 detik. Hasil tersebut menunjukkan selisih 2 menit 22 detik atau sekitar 11% lebih cepat pada pengujian tersebut.

Angka ini merupakan observasi pengujian, bukan jaminan performa atau benchmark terkontrol. Hasil dapat dipengaruhi konfigurasi core, memori, partisi, kondisi Oracle, cache, disk, jaringan, dan beban mesin. Lakukan beberapa pengulangan dengan konfigurasi setara dan bandingkan median durasi total maupun durasi setiap modul sebelum menarik kesimpulan performa.

## 13. Validation Baseline

Pada salah satu eksekusi yang berhasil, jumlah data yang teramati adalah:

| Dataset / table | Record count |
|---|---:|
| Staging CATEGORIES | 8 |
| Staging CUSTOMERS | 91 |
| Staging EMPLOYEES | 9 |
| Staging ORDERS | 830 |
| Staging ORDER_DETAILS | 2,155 |
| Staging PRODUCTS | 77 |
| Staging SHIPPERS | 3 |
| Staging SUPPLIERS | 29 |
| `D_SPARK_CUSTOMER` | 91 |
| `D_SPARK_PRODUCT` | 77 |
| `D_SPARK_EMPLOYEE` | 9 |
| `D_SPARK_SUPPLIER` | 29 |
| `D_SPARK_SHIPPER` | 3 |
| `D_SPARK_DATE` | 11,118 |
| `FT_SPARK_ORDER_DETAIL` | 2,155 |

Angka di atas merupakan baseline dari eksekusi yang pernah dilakukan, bukan jaminan bahwa setiap eksekusi berikutnya akan menghasilkan jumlah yang sama. Perubahan data sumber dapat mengubah jumlah record.

Validasi fact yang pernah berhasil menunjukkan 2.155 baris fact sesuai jumlah detail transaksi yang diharapkan, tanpa duplikasi grain dan tanpa null pada key wajib. Gunakan hasil validasi dan laporan aktual dari eksekusi terbaru sebagai acuan operasional.

---

## 14. Troubleshooting

| Gejala | Kemungkinan penyebab | Tindakan |
|---|---|---|
| `ModuleNotFoundError` | Perintah dijalankan bukan dari root project atau package belum dikenali | Jalankan dari root project dan pastikan folder package memiliki `__init__.py` bila diperlukan |
| Python version tidak sesuai | Virtual environment dibuat dari interpreter berbeda | Periksa `python --version`; buat ulang `.venv` menggunakan Python 3.11 |
| JDBC driver tidak ditemukan | Path `ojdbc11.jar` salah atau file tidak tersedia | Periksa `drivers/ojdbc11.jar` dan konfigurasi Spark |
| Oracle connection gagal | Host, port, service, kredensial, atau akses jaringan salah | Periksa `.env`, konektivitas Oracle, dan hak akses schema |
| DQC Excel `PermissionError` | Workbook sedang dibuka atau dikunci proses lain | Tutup Excel/workbook, periksa atribut read-only dan izin folder, lalu jalankan ulang |
| Pipeline berhenti setelah satu modul gagal | Perilaku fail-fast runner | Perbaiki error modul yang gagal; jalankan ulang pipeline dari awal |
| Worker tidak muncul sebagai `ALIVE` | Master URL, IP, port, firewall, atau jaringan tidak sesuai | Periksa alamat Master pada perintah Worker, konektivitas jaringan, port, firewall, dan log Worker |
| Driver tidak dapat berkomunikasi dengan Executor | Driver host/bind address atau firewall tidak sesuai | Pastikan alamat Driver dapat dijangkau Worker dan port komunikasi Spark diizinkan |
| Aplikasi tidak memperoleh seluruh core yang tersedia | `SPARK_MAX_CORES` atau resource Worker terlalu kecil/sedang digunakan aplikasi lain | Periksa Master UI dan sesuaikan batas core dengan kapasitas cluster |
| Parquet tidak dapat dibaca dari Worker lain | Data hanya berada pada filesystem lokal salah satu mesin | Gunakan shared storage/distributed storage atau lokasi data yang dapat diakses semua node |
| Spark gagal saat shutdown atau membersihkan file sementara | File JAR atau file sementara masih digunakan proses JVM/Windows | Pastikan SparkSession berhenti dan tidak ada proses Python/JVM lama yang masih berjalan |

---

## 15. Current Project Status

Status dokumentasi berdasarkan implementasi dan pengujian yang telah dilakukan selama pengembangan:

| Component | Status |
|---|---|
| Oracle staging preparation | Implemented |
| Northwind extraction module | Implemented and executed |
| Staging Data Quality Check | Implemented and executed |
| Data cleaning and curated Parquet | Implemented and executed |
| Dimension transformation and loading | Implemented and executed |
| Fact transformation and loading | Implemented and executed |
| Data Warehouse validation | Implemented and executed |
| Central logging configuration | Implemented |
| Central pipeline runner | Implemented and execution tested |
| End-to-end operational hardening | Can be refined further |
| Automated unit/integration testing | Future improvement |
| BI integration | Future improvement |

Keberhasilan menjalankan modul atau runner tidak menggantikan pemeriksaan hasil akhir. Setiap eksekusi tetap perlu ditinjau melalui log, DQC report, jumlah record, dan hasil Data Warehouse validation.

---

## 16. Future Improvements

Pengembangan berikutnya dapat difokuskan pada:

1. Menambahkan automated unit dan integration tests.
2. Memperkuat penanganan kegagalan dan recovery saat proses loading.
3. Mengembangkan mekanisme incremental load jika kebutuhan bisnis mengharuskannya.
4. Menambahkan notifikasi ketika pipeline berhasil atau gagal.
5. Menjadwalkan pipeline melalui Windows Task Scheduler.
6. Mempertimbangkan workflow orchestrator seperti Prefect ketika kebutuhan monitoring, retry, dan dependency workflow semakin kompleks.
7. Mengintegrasikan Data Warehouse dengan Power BI atau platform Business Intelligence lain.
8. Menambahkan dokumentasi data dictionary dan diagram Star Schema.

---

## 17. Project Notes

- Data sumber: Northwind Database.
- Database staging dan Data Warehouse: Oracle Database.
- Processing engine: Apache Spark 4.3.0 / PySpark 4.3.0.
- Java runtime: Java 17.
- Python runtime: Python 3.11.
- Curated storage: Parquet.
- Data Warehouse model: Star Schema.
- Dimension tables: enam tabel dengan surrogate keys.
- Fact table: `FT_SPARK_ORDER_DETAIL`.
- Dimension strategy: SCD Type 1.
- Fact grain: satu baris per order detail.
- ETL execution: modul Python melalui `run_pipeline.py`.
- Spark deployment: Spark Standalone dengan Master dan satu atau lebih Worker.
- SparkSession: dibuat melalui factory terpusat `config.spark_config.get_spark_session` pada modul yang membutuhkan Spark.
- Logging utama: `logs/northwind_etl.log`.
- Kredensial database harus dikelola melalui environment variables dan tidak boleh disimpan di repository.

---

**Project:** Northwind ETL Data Warehouse Using PySpark  
**Database:** Oracle Database  
**Processing Engine:** Apache Spark 4.3.0 / PySpark 4.3.0  
**Programming Language:** Python 3.11  
**Architecture:** ETL Pipeline and Star Schema Data Warehouse  
**Execution:** Python modules orchestrated by `run_pipeline.py`
