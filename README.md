# NYC Taxi | Submission 2
## Table of Content
| ข้อ | Content |
|--:|---|
| 1 | Which taxi type was the most used in the first half of 2024?|
| 2 | ข้อมูลและ Pipeline + Rules|
| 3 | หลักฐานการรัน pipeline และสถานะการทำงาน|
| 4 | ตัวอย่างข้อมูล ผลตรวจคุณภาพ และผลวิเคราะห์จาก Athena |
| 5 | การตัดสินใจสำคัญในการออกแบบ Pipeline |
| 6 | จาก Submission 1 สู่ Submission 2 |
| 7 | Learning Reflection |
| 8 | ข้อจำกัดของ Pipeline ปัจจุบัน |
### Which taxi type was the most used in the first half of 2024?
วัดจากจำนวนเที่ยว FHVHV มาอันดับหนึ่งด้วย **120,864,668 เที่ยว (80.76%)** จากทั้งหมด 149,655,451 เที่ยว (ดูผล Query ในข้อ 4)

| อันดับ | ประเภทรถ | จำนวนเที่ยว | สัดส่วน |
|---:|---|---:|---:|
| 1 | FHVHV (High Volume For-Hire Vehicles) | 120,864,668 | 80.76% |
| 2 | Yellow Taxi | 20,331,754 | 13.59% |
| 3 | FHV (For-Hire Vehicles) | 8,119,228 | 5.43% |
| 4 | Green Taxi | 339,801 | 0.23% |

### ข้อมูลและ Pipeline + Rules

ใช้ [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) เดือนมกราคม–มิถุนายน 2024 แยก 4 ประเภทรถรวม 24 ไฟล์ Parquet

**การตีความข้อมูลของผู้ทำโปรเจค**
- หนึ่งแถวคือหนึ่งเที่ยว นับตามเวลาเริ่มเที่ยว ไม่ได้นับผู้โดยสารรายคนเพราะบางทีผู้โดยสาร 0 คนอาจจะมาจากการที่ส่งสินค้า ไม่ได้ส่งคน
- มอง 1 batch = "1 เดือน รถ 4 ประเภท"

![แผนภาพ Pipeline จาก NYC TLC ผ่าน Step Functions และ S3 ไปยัง Athena](docs-public/Taxi-Diagram.drawio.png)

1. **Ingestion** รัน Script จาก Local ให้ Lambda ทำการ Download Dataset ลงไปใน S3 Raw เอง **เหตุผล**เพราะว่า ไม่ขึ้นอยู่กับ internet ของคนที่รัน Script ประหยัดพื้นที่ใน local **ข้อสังเกตุ**คือเราจะเสียค่า compute เยอะขึ้นระหว่าง Download ข้อมูล ถ้า NYC TLC ล้ม Pipeline เราก็จะล้มตาม
2. **Validate&Transform** ทำ Validation + Transform ตาม Rules ที่ได้กำหนดไว้ถ้าไม่ผ่านจะเข้า Quarantine ถ้าผ่านจะอยู่ที่ Transformed Zone
3. **Integrate & Verify** Athena รวมข้อมูลรถทั้ง 4 ประเภทลง Trusted Zone แล้วตรวจเวลาและจำนวนเที่ยว เมื่อ Lambda ตรวจไฟล์และยอดรวมผ่านจึงเขียน `_SUCCESS.json` ของเดือนนั้น
4. **Query** เมื่อครบ 6 เดือน รัน `analyze.py` ให้ Athena นับเที่ยวที่เริ่มในครึ่งแรกของปี 2024 แล้วจัดอันดับประเภทรถจากจำนวนเที่ยวมากไปน้อย

#### Rules
- Rules ส่วนใหญ่จะเป็น Base on จาก Submission 1 มาแบ่งประเภทให้ชัดเจนมากขึ้น
- Validation Rules จะเช็คความถูกต้องของข้อมูลที่มาจาก Raw
- Transformation Rules จะเป็นกฏที่บอกว่าเราแปลงข้อมูลของเราเป็นหน้าตายังไง
- Verificaiton Rules จะเช็คความถูกต้องของข้อมูลที่ผ่าน Pipeline มาแล้วใน Trusted Zone
##### 1. Validation Rules

| ข้อ | กฎ | ตัวอย่าง | ที่มา |
|---|---|---|---|
| 1 | เช็ค format ของเดือนว่าเป็น `YYYY-MM` ไหม | `2025-01`✅ `2024-13`❌ `2024-7`❌ | ป้องกัน format เดือนผิด|
| 2 | เช็คประเภทรถ | `yellow`✅ `taxi` ❌ | ต่อยอดจาก Submission 1 ที่เรากำหนด taxi_type เองตอน Standardize แต่จริงๆใน Submission2 เราำหนดไว้ใน Code อยู่แล้วอันนี้จึงเป็นแค่ Fall back|
| 3 | เช็คขนาดของไฟล์ตรงกับ `Content-Length` (ถ้ามี) | โหลดได้ 55 จาก 1,024 ไบต์ → ลบไฟล์และหยุด 🗑️ | พอ Lambda เป็นตัวโหลดให้เราแล้วก็ต้องให้เขาเช็คด้วยว่าโหลดมาครบไหม |
| 4 | มีอย่างน้อย 1 แถว | ไฟล์เสียหรือมี 0 แถว → Quarantine | แค่กฏข้อ 3 อาจจะไม่พอต้องมี Fall back|
| 5 | เช็คว่ามีคอลัมน์เวลาและรหัสพื้นที่รับ–ครบ 4 คอลัมน์ | Yellow ขาด `tpep_dropoff_datetime` → Quarantine ทั้งไฟล์ | ต่อยอดจาก Submission 1 |
| 6 | เช็คว่าเวลาเริ่มและจบไม่เป็น NULL | ขาดเวลาเริ่ม → `missing_time` | ต่อยอดจาก Submission 1 |
| 7 | เช็คว่าเวลาจบ ≥ เวลาเริ่ม | 10:00 → 09:59 ผิดกฎ `negative_duration` แต่ 10:00 → 10:00 ผ่าน | Submission 1 |


##### 2. Transformation Rules

| ข้อ | กฎ | ตัวอย่าง | ที่มา |
|---|---|---|---|
| 1 | เพิ่ม `taxi_type` | ไฟล์ Green → `taxi_type = 'green'` | มาจาก Submission 1 เพราะตอนเราไป integrate จะได้รู้ว่ามาจาก source อะไร|
| 2 | ปรับชื่อ Column เวลาให้ตรงกันทุกประเภทรถ | `tpep_pickup_datetime` → `pickup_datetime` และ `dropOff_datetime` → `dropoff_datetime` | Submission 1 |
| 3 | ปรับชื่อ Column รหัสพื้นที่ให้ตรงกันทุกประเภทรถ | `PULocationID` → `pickup_location_id` และ `DOlocationID` → `dropoff_location_id` | Submission 1 |
| 4 | แปลง Datatype ให้ตรงกัน แยกไฟล์ที่แปลงไม่ได้ | ประเภทรถ `string` เวลา `timestamp[us]` รหัสพื้นที่ `int64` หรือ NULL | เพิ่มมาใหม่ใน Submission 2 ป้อง Type ผิดพลาด |
| 5 | แยกแถวที่ผิดกฎ Validation ข้อ 6–7 เก็บเหตุผลแรกและสรุปยอด | `error_reason` เก็บสาเหตุ ส่วน `quality_report.json` เก็บยอด | ต่อยอดจาก Submission 1 |
| 6 | อ่านครั้งละไม่เกิน 65,536 แถว เขียน Parquet แยกเดือนและประเภทรถ | `transformed/2024-07/green/data/trips.parquet` | แบ่งอ่านเป็น batch ป้องกัน Lambda ใช้ RAM มากเกินไป (เป็นค่าเริ่มต้นของ pyarrow อยู่แล้ว)|
| 7 | รวม 4 ประเภทด้วย `UNION ALL` แล้วใช้ `UNLOAD` เขียน Parquet ลง Trusted | ข้อมูลเหมือนกัน 2 แถว ยังนับ 2 เที่ยว | ต่อยอดจาก Submission 1 |

##### 3. Verification Rules

| ข้อ | กฎ | ตัวอย่าง | ที่มา |
|---|---|---|---|
| 1 | ก่อน Integrate ต้องมีผล Map สำเร็จครบ 4 ประเภทอย่างละหนึ่งครั้ง หากขาดหรือซ้ำให้หยุดก่อนล้างผลเดิม | ขาด FHVHV → `IncompleteBatch` | หลังผ่าน Pipeline มา data จะแนบผล Map มาด้วย เพื่อเอามาเช็คในขั้น Verify นี้ |
| 2 | เช็คว่ามีรถครบ 4 ประเภท ประเภทละอย่างน้อย 1 เที่ยว(row) | Green เหลือ 0 เที่ยว → ไม่ผ่าน | ต่อยอดจาก Submission 1 |
| 3 | เช็คกฎ Validation ข้อ 6–7 ซ้ำหลังรวมข้อมูล | พบเวลาจบก่อนเริ่ม 1 แถว → ไม่ผ่าน | ต่อยอดจาก Submission 1 |
| 4 | เช็คยอดรายประเภทว่า Raw = Valid + Quarantine และ Athena นับได้เท่ากับ Valid | Valid 98 แต่ Athena นับได้ 97 → ไม่ผ่าน | ต่อยอดจาก Submission 1 |
| 5 | เช็คชื่อ ลำดับ ชนิดของ 5 คอลัมน์ และยอดแถวใน Parquet | report 8 แถว แต่ไฟล์มี 7 แถว → ไม่ผ่าน | ตอน Transform เสร็จ Lambda จะสร้าง Quality_report.json ของรถแต่ละชนิดแล้วนำมารวมกัน มาเช็คไฟล์ใน Trusted Zone อีกที |

### หลักฐานการรัน pipeline และสถานะการทำงาน
1. run Script เริ่ม Pipeline ``` python scripts/run_batch.py --month 2024-01 ``` ![Evidence1](docs-public/Ev1.png)
2. หากเราลอง run pipeline เดือน 1 ปี 2024 ซ้ำ ![Evidence2](docs-public/Ev2.png) จะเห็นได้ว่า Stepfunction จะข้าม Pipeline แล้วจบเลย ทั้งนี้เราสามารถที่จะเพิ่ม Argument ```--force``` เข้าไปได้หากต้องการรัน Pipeline นั้นซ้ำ
3. run Script ที่ทดลอง Negative test โดยที่ลองตัด fhvhv ออก ``` python scripts/test_missing_source.py --month 2024-01 --omit fhvhv ``` ![Evidence3](docs-public/Ev3.png) เราจะเห็นว่า Stepfunction จะขึ้นแจ้งเตือน
4. ตัวอย่างไฟล์ Structure ของ S3
```S3 Data Lake
├── raw/
│   └── 2024-01/
│       ├── yellow.parquet
│       ├── green.parquet
│       ├── fhv.parquet
│       └── fhvhv.parquet
├── quarantine/
│   └── 2024-01/yellow/
│       └── rejected.parquet
├── transformed/
│   └── 2024-01/yellow/
│       ├── data/trips.parquet
│       └── quality_report.json
└── trusted/
    └── 2024-01/
        ├── data/
        └── _SUCCESS.json
```

5. **หลักฐาน Data Lake Structure**  
   S3 แบ่งข้อมูลเป็น 4 โซน และแยกผล negative ไว้ใน `negative-tests/` เพราะว่าจะได้สามารถแสดงให้เห็นได้ง่าย 

   ![Evidence4](docs-public/Ev4.png)

6. **Raw**  
   มีไฟล์ Parquet ครบ 4 ประเภทรถทุกเดือน ตั้งแต่มกราคมถึงมิถุนายน 2024 รวม 24 ไฟล์ ขนาด 3.1 GiB

   ![Evidence5](docs-public/Ev5.png)

7. **Transformed และ Quarantine**  
   เดือนมกราคม 2024 มี `trips.parquet` และ `quality_report.json` ครบทั้ง 4 ประเภท ส่วนแถวที่ไม่ผ่านเกณฑ์ของ Yellow เก็บไว้ใน `quarantine/2024-01/yellow/rejected.parquet`

   ![Evidence6](docs-public/Ev6.png)

8. **Trusted**  
   มี `_SUCCESS.json` ครบ 6 เดือน แสดงว่าทุกเดือนผ่านขั้นตอน Verify แล้ว

   ![Evidence7](docs-public/Ev7.png)

9. **ขนาดรวมของ Data Lake**  
   มีทั้งหมด 153 objects ขนาดรวม 6.4 GiB

   ![Evidence8](docs-public/Ev8.png)

10. **Negative Test ใน S3 เมื่อไม่มี FHVHV**

    แยกไฟล์ที่เทสแต่ละรอบไว้ใน `negative-tests/<uuid>/` เพื่อให้ดูได้ว่า Pipeline ทำงานถึงขั้นไหน ภาพนี้มี 2 รอบ โดยรอบเวลา 21:28 น. ตรงกับข้อ 3

    ใน `raw/` และ `transformed/` มีเฉพาะ Yellow, Green และ FHV พอขั้น `Prepare` จะเจอว่าขาด FHVHV เลยบอกว่า `IncompleteBatch` และหยุดก่อน `Integrate` รอบนี้จะไม่มีข้อมูลใน `trusted/` และไม่มี `_SUCCESS.json`

    ![Evidence9](docs-public/Ev9.png)

### ตัวอย่างข้อมูล ผลตรวจคุณภาพ และผลวิเคราะห์จาก Athena

#### 1. ตัวอย่างข้อมูลพร้อมวิเคราะห์

ลอง Query ตาราง `trusted` เดือนมกราคม 2024 มา 10 แถว แต่ละแถวคือ 1 เที่ยว มีประเภทรถ เวลาและรหัสพื้นที่รับ–ส่ง พร้อมเดือนของ Batch

![Evidence10](docs-public/Ev10.png)

#### 2. ผลตรวจคุณภาพข้อมูล

เช็คข้อมูลใน Trusted ทั้ง 6 เดือนรวม **149,655,496 แถว** รถทั้ง 4 ประเภทมีค่า `missing_time` และ `negative_duration` เป็น 0 ทุกเที่ยวมีเวลารับและส่งครบ และไม่มีเที่ยวที่ส่งก่อนรับ

![Evidence11](docs-public/Ev11.png)

#### 3. ประเภทรถที่มีจำนวนเที่ยวมากที่สุดในครึ่งแรกของปี 2024
เมื่อกรองตามเวลาเริ่มเที่ยว พบว่า Yellow 39 เที่ยวและ Green 6 เที่ยวอยู่นอกครึ่งแรกของปี 2024 จึงเหลือ **149,655,451 เที่ยว** สำหรับจัดอันดับ โดย **FHVHV มาอันดับหนึ่งที่ 120,864,668 เที่ยว (80.76%)**

![Evidence12](docs-public/Ev12.png)

รัน `python scripts/analyze.py` จากโฟลเดอร์หลักของโปรเจกต์เพื่อจัดอันดับผ่าน Athena ได้เหมือนกัน สคริปต์แสดงจำนวนเที่ยวในช่วงและนอกช่วงแยกตามประเภทรถ ส่วนเปอร์เซ็นต์ในภาพคำนวณเพิ่มใน Athena Query Editor

![Evidence13](docs-public/Ev13.png)

### การตัดสินใจสำคัญในการออกแบบ Pipeline
![Decision](docs-public/DC1.png)
1. **ให้ Lambda โหลดไฟล์จาก NYC TLC แล้วอัปโหลดเข้า S3** เพราะถ้าโหลดลงเครื่องแล้วอัปโหลดขึ้น S3 อีกครั้ง ความเร็วจะขึ้นอยู่กับอินเทอร์เน็ตที่บ้าน และต้องใช้พื้นที่ในเครื่องเก็บไฟล์ด้วยข้อจำกัดคือเราจำเป็นที่จะต้องเสียค่า Compute เพิ่มขึ้นและหากต้นทางล้มหรือมีการเปลี่ยน endpoint ในการ download วิธีนี้ก็จะไม่สามารถใช้งานได้
2. **แยก Validate และ Transform เป็น 4 แบบตามประเภทรถ** เพราะเผื่อไว้ว่าอยากจะเพิ่มกฏเฉพาะของแต่ละ Source หรืออยากเพิ่ม Source ใหม่เราก็จะสามารถ Maintenance ได้ง่ายมากกว่า
### จาก Submission 1 สู่ Submission 2

- **ย้ายขั้นตอนเตรียมข้อมูลจาก Notebook บนเครื่องขึ้น AWS** เพื่อให้ Pipeline เราสามารถใช้ Resource บน Clouad แทนได้ซึ่งจะมีความ Reliability มากกว่ารันบน Local ของเรา
- **แบ่งการประมวลผลเป็นรายเดือน** เพื่อเพิ่มข้อมูลเดือนใหม่ได้โดยไม่ต้องรันเดือนเก่าซ้ำ
- **ยัง Base on Rules จาก Submission 1 มาใช้ใน Pipeline** แล้วเพิ่มการเก็บ Row ที่ผิด Rules พร้อมเหตุผลไปไว้ใน Quarantine เพื่อให้ตรวจสอบย้อนหลังได้
- **เพิ่มการตรวจยอดก่อนวิเคราะห์** เพื่อเช็คว่าข้อมูลครบทั้ง 4 ประเภทและจำนวนเที่ยวหลังรวมตรงกับรายงานของแต่ละประเภท
- **ใช้ Athena จัดอันดับจากข้อมูลใน S3** เพื่อให้รันผลวิเคราะห์ซ้ำได้โดยไม่ต้องโหลดไฟล์ลงเครื่อง ผลจัดอันดับทั้ง 4 ประเภทตรงกับ Submission 1

### Learning Reflection

ตอนแรกกะว่าจะโหลดไฟล์ทั้ง 6 เดือนลงเครื่องแล้วค่อยอัปโหลดขึ้น S3 แต่เน็ตที่บ้านช้า แถมพื้นที่ในเครื่องก็ใกล้เต็ม กลัวว่าจะส่งงานไม่ทัน เลยนึกขึ้นได้ว่าในเมื่อใช้ AWS อยู่แล้ว ทำไมไม่ให้ Lambda โหลดจาก NYC TLC เข้า S3 ไปเลย พอลองทำก็สะดวกขึ้นเยอะ เพราะไฟล์ไม่ต้องผ่านเน็ตบ้านหรือกินพื้นที่ในเครื่องเรา แต่พอมาคิดเรื่องค่าใช้จ่าย ถ้าฝั่ง NYC TLC ส่งไฟล์ช้า เราก็เสียค่า Lambda เพิ่มตามเวลาที่รอด้วย

### ข้อจำกัดของ Pipeline ปัจจุบัน

- **ขนาดไฟล์** Lambda แต่ละครั้งมีเวลา 15 นาทีและพื้นที่ชั่วคราว 4 GiB ถ้าไฟล์ใหญ่ขึ้นอาจประมวลผลไม่ทันหรือพื้นที่ไม่พอ
- **ข้อมูลต้นทาง** ถ้า NYC TLC ยังเผยแพร่ไฟล์ไม่ครบ 4 ประเภท ต้องรอแล้วสั่งรันเดือนนั้นใหม่
