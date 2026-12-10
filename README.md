# Northwind ETL Data Warehouse Using PySpark

## 1. Project Overview

Proyek ini merupakan implementasi proses **Extract, Transform, Load (ETL)** menggunakan Apache PySpark untuk membangun Data Warehouse berdasarkan database Northwind.

Tujuan utama proyek adalah mengekstraksi data dari database sumber Northwind, menyimpannya ke dalam staging database, melakukan pemeriksaan kualitas data, membersihkan dan mentransformasikan data, kemudian memuat hasilnya ke dalam Data Warehouse berbasis Oracle Database.

Data Warehouse dirancang menggunakan pendekatan **Dimensional Modeling dengan Star Schema**, yang terdiri dari enam dimension tables dan satu fact table.

Proyek ini juga mencakup proses Data Quality Check (DQC) dan Data Warehouse Validation untuk memastikan data yang dimuat memenuhi aturan kualitas, konsistensi, integritas referensial, dan grain yang telah ditentukan.

### Project Objectives

- Mengimplementasikan proses ETL menggunakan Apache PySpark.
- Mengekstraksi data dari database Northwind.
- Membangun staging database sebagai tempat penyimpanan data hasil ekstraksi.
- Melakukan Data Quality Check terhadap data staging.
- Melakukan data cleaning dan transformation menggunakan PySpark.
- Merancang dan membangun Data Warehouse menggunakan Star Schema.
- Mengimplementasikan surrogate key pada dimension tables.
- Membentuk fact table melalui proses lookup dimension keys.
- Melakukan validasi kualitas dan integritas Data Warehouse.
- Menyediakan dataset terstruktur yang siap digunakan untuk kebutuhan analisis dan Business Intelligence.

---

## 2. Technology Stack

| Technology | Purpose |
|---|---|
| Python 3.11 | Programming language |
| Apache Spark 3.5.6 | Distributed data processing |
| PySpark | ETL and data transformation |
| Jupyter Notebook | ETL development and execution |
| Oracle Database | Staging and Data Warehouse storage |
| Oracle JDBC Driver (ojdbc11) | Database connectivity |
| SQL Developer | Database administration and SQL execution |
| Parquet | Curated data storage |
| python-dotenv | Environment configuration |

---

## 3. Data Architecture

Proyek ini menggunakan arsitektur ETL bertahap yang memisahkan proses ekstraksi, staging, data cleaning, transformation, loading, dan validation.

### High-Level ETL Architecture

```text
              NORTHWIND DATABASE
                      |
                      |
                 EXTRACTION
                      |
                      v
             ORACLE STAGING
                MG_STAGING
                      |
                      |
              DATA QUALITY CHECK
                      |
                      v
              DATA TRANSFORMATION
                  PySpark
                      |
                      |
               DATA CLEANING
                      |
                      v
               CURATED DATA
                  Parquet
                      |
                      |
             DIMENSION TRANSFORMATION
                      |
                      v
              DIMENSION TABLES
                Oracle Database
                      |
                      |
                FACT TRANSFORMATION
                      |
                DIMENSION LOOKUP
                      |
                      v
                 FACT TABLE
                      |
                      |
            DATA WAREHOUSE VALIDATION
                      |
                      v
             MG_DATAWAREHOUSE
```

### Database Architecture

Proyek menggunakan dua schema Oracle yang memiliki tanggung jawab berbeda.

| Schema | Responsibility |
|---|---|
| MG_STAGING | Menyimpan data hasil ekstraksi dari database Northwind sebelum proses transformasi. |
| MG_DATAWAREHOUSE | Menyimpan dimension tables dan fact table yang telah melalui proses ETL. |

Pemisahan schema bertujuan menjaga agar data staging dan Data Warehouse tidak tercampur.

---

## 4. Source Database

Database sumber yang digunakan adalah **Northwind Database**, yang berisi data operasional perusahaan perdagangan.

Tabel sumber yang digunakan dalam proses ETL meliputi:

| Source Table | Description |
|---|---|
| CATEGORIES | Informasi kategori produk. |
| CUSTOMERS | Informasi pelanggan. |
| EMPLOYEES | Informasi karyawan. |
| ORDERS | Informasi transaksi pemesanan. |
| ORDER_DETAILS | Detail produk dalam setiap pesanan. |
| PRODUCTS | Informasi produk. |
| SHIPPERS | Informasi perusahaan pengiriman. |
| SUPPLIERS | Informasi pemasok produk. |

## 5. ETL Process

Proses ETL dibagi menjadi beberapa tahapan agar setiap aktivitas dapat dikembangkan, diuji, dan divalidasi secara terpisah.

### 5.1 Data Extraction

Tahap pertama adalah mengekstraksi data dari database Northwind dan memindahkannya ke Oracle staging schema.

**Source:** Northwind Database

**Destination:** Oracle `MG_STAGING`

Tabel staging yang digunakan:

- STG_CATEGORIES
- STG_CUSTOMERS
- STG_EMPLOYEES
- STG_ORDERS
- STG_ORDER_DETAILS
- STG_PRODUCTS
- STG_SHIPPERS
- STG_SUPPLIERS

Tahap ini bertujuan menyediakan salinan data sumber untuk proses selanjutnya tanpa melakukan transformasi bisnis yang kompleks.

### 5.2 Staging Data Quality Check

Setelah ekstraksi selesai, dilakukan pemeriksaan kualitas data pada staging tables.

Pemeriksaan mencakup:

- Pemeriksaan jumlah record.
- Pemeriksaan nilai NULL.
- Pemeriksaan duplicate records.
- Pemeriksaan primary key dan business key.
- Pemeriksaan konsistensi tipe data.
- Pemeriksaan whitespace pada kolom teks.
- Pemeriksaan validitas nilai atribut.

Dari hasil tersebut ditemukan 23 isu kualitas data.

Salah satu temuan adalah adanya whitespace pada beberapa kolom teks di tabel CUSTOMERS, ORDERS, dan SUPPLIERS.

Temuan tersebut ditangani pada proses data cleaning menggunakan PySpark.

Penting: hasil pemeriksaan staging tidak berarti seluruh data harus dihapus atau diperbaiki langsung pada database sumber. Penanganan dilakukan pada tahapan transformasi agar data sumber tetap terjaga.

### 5.3 Data Transformation and Cleaning

Tahap transformation menggunakan PySpark untuk membaca data dari Oracle staging, melakukan pembersihan, dan menghasilkan curated dataset dalam format Parquet.

Aktivitas cleaning meliputi:

- Menghapus whitespace di awal dan akhir nilai string menggunakan fungsi `trim`.
- Menstandarkan nilai teks sesuai kebutuhan transformasi.
- Menyiapkan struktur DataFrame untuk proses pembentukan dimension dan fact tables.
- Memastikan tipe data sesuai dengan kebutuhan Data Warehouse.

Curated dataset menjadi sumber utama untuk proses transformasi dimensi dan fakta.

**Output:** Curated Parquet Dataset.

### 5.4 Dimension Transformation and Loading

Tahap ini membentuk enam dimension tables berdasarkan data curated.

Dimension tables yang dibangun:

| Dimension Table | Business Key | Surrogate Key |
|---|---|---|
| D_SPARK_CUSTOMER | CUSTOMER_ID | CUSTOMER_SK |
| D_SPARK_PRODUCT | PRODUCT_ID | PRODUCT_SK |
| D_SPARK_EMPLOYEE | EMPLOYEE_ID | EMPLOYEE_SK |
| D_SPARK_SUPPLIER | SUPPLIER_ID | SUPPLIER_SK |
| D_SPARK_SHIPPER | SHIPPER_ID | SHIPPER_SK |
| D_SPARK_DATE | FULL_DATE | DATE_SK |

Karakteristik implementasi:

- Menggunakan surrogate key untuk mengidentifikasi setiap record dimensi.
- Menggunakan business key dari database sumber sebagai identitas bisnis.
- Menerapkan pendekatan Slowly Changing Dimension Type 1 (SCD Type 1).
- Menambahkan atribut kategori ke dalam product dimension (denormalisasi).
- Menggunakan format `YYYYMMDD` sebagai DATE_SK pada date dimension.

**SCD Type 1** digunakan karena perubahan atribut dimensi akan memperbarui nilai sebelumnya tanpa mempertahankan histori perubahan.

### 5.5 Fact Transformation and Loading

Fact table dibangun berdasarkan data transaksi ORDERS dan ORDER_DETAILS dengan tambahan informasi produk.

Fact table yang digunakan:

`FT_SPARK_ORDER_DETAIL`

**Fact Grain:**

Satu record fact merepresentasikan satu detail produk dalam satu transaksi pemesanan.

Natural key sumber yang digunakan adalah kombinasi:

`ORDER_ID + PRODUCT_ID`

Kombinasi tersebut digunakan untuk mengidentifikasi satu baris detail transaksi dari sumber. Pada fact table, PRODUCT_ID direpresentasikan melalui PRODUCT_SK.

### Fact Table Structure

| Column | Description |
|---|---|
| ORDER_ID | Degenerate dimension yang menyimpan identitas transaksi. |
| CUSTOMER_SK | Foreign key ke customer dimension. |
| PRODUCT_SK | Foreign key ke product dimension. |
| EMPLOYEE_SK | Foreign key ke employee dimension. |
| SHIPPER_SK | Foreign key ke shipper dimension. |
| ORDER_DATE_SK | Foreign key ke date dimension untuk tanggal pemesanan. |
| REQUIRED_DATE_SK | Foreign key ke date dimension untuk tanggal yang diminta. |
| SHIPPED_DATE_SK | Foreign key ke date dimension untuk tanggal pengiriman. |
| UNIT_PRICE | Harga satuan produk. |
| QUANTITY | Jumlah produk yang dipesan. |
| DISCOUNT | Persentase diskon. |
| EXTRACT_DATE_SK | Foreign key ke date dimension untuk tanggal ekstraksi. |
| SUPPLIER_SK | Foreign key ke supplier dimension. |
| QUANTITY_PER_UNIT | Informasi kuantitas atau kemasan per unit produk dari sumber. |

### Fact Measurements

Measures yang digunakan:

- UNIT_PRICE
- QUANTITY
- DISCOUNT

Perlu diperhatikan bahwa DISCOUNT merupakan nilai rasio diskon, sedangkan QUANTITY_PER_UNIT merupakan atribut deskriptif berbentuk teks dan bukan measure numerik yang dapat dijumlahkan.

### Surrogate Key Lookup

Sebelum fact table dimuat, PySpark melakukan lookup terhadap dimension tables untuk mendapatkan surrogate keys.

Proses lookup dilakukan untuk CUSTOMER_SK, PRODUCT_SK, EMPLOYEE_SK, SHIPPER_SK, ORDER_DATE_SK, REQUIRED_DATE_SK, SHIPPED_DATE_SK, EXTRACT_DATE_SK, dan SUPPLIER_SK.

Beberapa foreign key dapat bernilai NULL sesuai karakteristik data sumber, seperti SHIPPER_SK, REQUIRED_DATE_SK, dan SHIPPED_DATE_SK.

---

## 6. Data Warehouse Design

Data Warehouse menggunakan pendekatan Star Schema.

### Dimension Tables

1. D_SPARK_CUSTOMER
2. D_SPARK_PRODUCT
3. D_SPARK_EMPLOYEE
4. D_SPARK_SUPPLIER
5. D_SPARK_SHIPPER
6. D_SPARK_DATE

### Fact Table

1. FT_SPARK_ORDER_DETAIL

### Schema Characteristics

- Satu fact table sebagai pusat model.
- Enam dimension tables sebagai tabel referensi.
- Surrogate key sebagai penghubung fact dan dimension.
- Date dimension digunakan untuk beberapa peran tanggal (role-playing dimension).
- Category attributes disimpan dalam product dimension.
- Fact table menyimpan degenerate dimension ORDER_ID.

---

## 7. Data Warehouse Validation

Setelah proses loading selesai, dilakukan validasi untuk memastikan hasil transformasi dan loading sesuai dengan desain Data Warehouse.

Pemeriksaan meliputi:

### 7.1 Table Structure and Record Count

Memastikan tujuh tabel Data Warehouse tersedia dan memiliki struktur yang sesuai.

### 7.2 Surrogate Key Validation

Memastikan surrogate key pada setiap dimension table:

- Tidak memiliki nilai NULL.
- Tidak memiliki nilai duplikat.

### 7.3 Fact Table Null Validation

Memeriksa kolom wajib pada fact table untuk memastikan tidak ada nilai NULL yang tidak diperbolehkan.

Foreign key yang secara bisnis bersifat opsional tetap diperbolehkan NULL.

### 7.4 Fact Grain and Duplicate Validation

Memastikan tidak terdapat duplikasi pada kombinasi:

`ORDER_ID + PRODUCT_SK`

Hal ini menjaga konsistensi grain fact table.

### 7.5 Referential Integrity

Memastikan foreign keys pada fact table memiliki pasangan surrogate key yang valid pada dimension tables.

### 7.6 Date Dimension Validation

Memastikan DATE_SK sesuai dengan FULL_DATE dalam format YYYYMMDD serta tidak terdapat duplikasi tanggal.

### 7.7 Measurement Validation

Memeriksa validitas nilai measures:

- UNIT_PRICE tidak boleh negatif.
- QUANTITY harus lebih besar dari nol.
- DISCOUNT harus berada pada rentang 0 sampai 1.

### 7.8 Product-Supplier Consistency

Jika struktur product dimension menyimpan supplier key, konsistensi supplier pada product dimension dan fact table dapat diperiksa.

### 7.9 Fact Aggregation Preview

Melakukan pemeriksaan agregasi untuk memastikan data fact dapat digunakan dalam analisis.

Perhitungan yang digunakan:

**Gross Sales**

```text
UNIT_PRICE * QUANTITY
```

**Total Discount**

```text
UNIT_PRICE * QUANTITY * DISCOUNT
```

**Net Sales**

```text
UNIT_PRICE * QUANTITY * (1 - DISCOUNT)
```

Net Sales pada perhitungan ini belum memperhitungkan pajak dan biaya pengiriman.

---

## 8. Database Connection

Koneksi PySpark ke Oracle menggunakan Oracle JDBC Driver.

Contoh JDBC URL:

```text
jdbc:oracle:thin:@//10.100.0.10:1522/XEPDB1
```

Driver yang digunakan:

```text
ojdbc11.jar
```

Contoh konfigurasi Spark:

```python
SparkSession.builder \
    .appName("Northwind_ETL") \
    .config("spark.jars", str(JDBC_JAR)) \
    .config("spark.driver.extraClassPath", str(JDBC_JAR)) \
    .getOrCreate()
```

Informasi koneksi dan kredensial database sebaiknya dikelola melalui environment variables dan tidak ditulis langsung di notebook atau source code.

---

## 9. Project Execution Sequence

Urutan pelaksanaan pipeline:

| Sequence | Notebook | Process |
|---|---|---|
| 01 | 01_data_extraction.ipynb | Extract Northwind to Oracle Staging |
| 02 | 02_staging_data_quality_check.ipynb | Staging Data Quality Check |
| 03 | 03_staging_exploration.ipynb | Staging Data Exploration |
| 04 | 04_data_transformation.ipynb | Data Cleaning and Curated Parquet Generation |
| 05 | 05_transform_dimension.ipynb | Dimension Transformation and Loading |
| 06 | 06_transform_fact.ipynb | Fact Transformation and Loading |
| 07 | 07_datawarehouse_validation.ipynb | Data Warehouse Validation |

Catatan: nama notebook di atas merupakan konvensi dokumentasi. Sesuaikan dengan nama file aktual di direktori proyek.

---

## 10. Current Project Status

Berdasarkan implementasi yang telah dilakukan:

| Process | Status |
|---|---|
| Northwind Data Extraction | Completed |
| Oracle Staging Preparation | Completed |
| Staging Data Quality Check | Executed |
| Data Cleaning with PySpark | Completed |
| Curated Parquet Generation | Completed |
| Dimension Transformation | Completed |
| Dimension Loading | Completed |
| Fact Transformation | Completed |
| Fact Loading | Completed |
| Data Warehouse Validation Notebook | Executed |
| Project Directory Finalization | In Progress |
| Code Refactoring and Modularization | Planned |
| Automated Unit Testing | Planned |
| Final Documentation | In Progress |
| Power BI Integration | Not Started |

Status PASS/FAIL masing-masing pemeriksaan validasi harus mengacu pada laporan validasi aktual, bukan hanya keberhasilan notebook dieksekusi.

---

## 11. Future Improvements

Pengembangan berikutnya difokuskan pada peningkatan maintainability, reproducibility, dan dokumentasi proyek.

Rencana pengembangan:

1. Merapikan struktur direktori proyek.
2. Memusatkan konfigurasi database dan path.
3. Memisahkan fungsi ETL yang reusable ke dalam modul Python.
4. Mengimplementasikan logging untuk setiap tahapan ETL.
5. Menambahkan automated tests menggunakan pytest.
6. Menambahkan dokumentasi teknis untuk seluruh proses ETL.
7. Melakukan final verification terhadap seluruh pipeline.
8. Mengintegrasikan Data Warehouse dengan platform Business Intelligence pada tahap pengembangan selanjutnya.

---

## 12. Project Notes

- Data sumber berasal dari Northwind Database.
- Staging dan Data Warehouse menggunakan Oracle Database.
- Transformasi dan data processing dilakukan menggunakan PySpark.
- Curated Parquet digunakan sebagai sumber data transformasi dimensi dan fakta.
- Data Warehouse menerapkan Star Schema.
- Dimension tables menggunakan surrogate key.
- Slowly Changing Dimension menggunakan pendekatan Type 1.
- Fact grain adalah satu baris per detail produk dalam transaksi.
- Validasi dilakukan setelah proses loading ke Data Warehouse.
- Kredensial database harus disimpan secara aman melalui environment variables.

---

**Project:** Northwind ETL Data Warehouse Using PySpark  
**Database:** Oracle Database  
**Processing Engine:** Apache Spark 3.5.6  
**Programming Language:** Python 3.11  
**Architecture:** ETL Pipeline and Star Schema Data Warehouse  
**Status:** ETL Implementation Completed; Project Finalization In Progress
