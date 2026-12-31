# NYC Taxi | Submission 2
## Table of Content
| ข้อ | Content |
|--:|---|
| 1 | Which taxi type was the most used in the first half of 2024?|
| 2 | ข้อมูลและ Pipeline + Rules|
### Which taxi type was the most used in the first half of 2024?
วัดจากจำนวนเที่ยว FHVHV มาอันดับหนึ่งด้วย **120,864,668 เที่ยว (80.76%)** จากทั้งหมด 149,655,451 เที่ยว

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

1. **Ingestion** ขั้นตอน 1-3 รัน Script จาก Local ให้ Lambda ทำการ Download Dataset ลงไปใน S3 Raw เอง **เหตุผล**เพราะว่า ไม่ขึ้นอยู่กับ internet ของคนที่รัน Script ประหยัดพื้นที่ใน local **ข้อสังเกตุ**คือเราจะเสียค่า compute เยอะขึ้นระหว่าง Download ข้อมูล ถ้า NYC TLC ล้ม Pipeline เราก็จะล้มตาม
2. **เตรียมข้อมูล** ทำ Validation + Transform ตาม Rules ที่ได้กำหนดไว้ก่อนนำมา Integrate แล้ว Verify
3. **รวมและตรวจผล** Athena รวมข้อมูลลง Trusted ตรวจยอดและเวลา แล้ว Lambda ตรวจไฟล์จริงก่อนเขียน `_SUCCESS.json` ประจำเดือน

#### Rules
- Rules ส่วนใหญ่จะเป็น Base on จาก Submission 1 มาแบ่งประเภทให้ชัดเจนมากขึ้น
- Validation Rules จะเช็คความถูกต้องของข้อมูลที่มาจาก Raw
- Transformation Rules จะเป็นกฏที่บอกว่าเราแปลงข้อมูลของเราเป็นหน้าตายังไง
- Verificaiton Rules จะเช็คความถูกต้องของข้อมูลที่ผ่าน Pipeline มาแล้วใน Trusted Zone
##### 1. Validation Rules

| ข้อ | กฎ | ตัวอย่าง | ที่มา |
|---|---|---|---|
| 1 | เช็ค format ของเดือนว่าเป็น `YYYY-MM` ไหม | `2025-01`✅ `2024-13`❌ `2024-7`❌ | ป้องกัน format เดือนผิด|
| 2 | เช็คประเภทรถ | `yellow`✅ `taxi` ❌ | ต่อยอดจาก Assignment 1 |
| 3 | เช็คขนาดของไฟล์ตรงกับ `Content-Length` (ถ้ามี) | โหลดได้ 55 จาก 1,024 ไบต์ → ลบไฟล์และหยุด 🗑️ | พอ Lambda เป็นตัวโหลดให้เราแล้วก็ต้องให้เขาเช็คด้วยว่าโหลดมาครบไหม |
| 4 | มีอย่างน้อย 1 แถว | ไฟล์เสียหรือมี 0 แถว → Quarantine | แค่กฏข้อ 3 อาจจะไม่พอต้องมี Fall back|
| 5 | เช็คว่ามีคอลัมน์เวลาและรหัสพื้นที่รับ–ครบ 4 คอลัมน์ | Yellow ขาด `tpep_dropoff_datetime` → Quarantine ทั้งไฟล์ | ต่อยอดจาก Assignment 1 |
| 6 | เช็คว่าเวลาเริ่มและจบไม่เป็น NULL | ขาดเวลาเริ่ม → `missing_time` | ต่อยอดจาก Assignment 1 |
| 7 | เช็คว่าเวลาจบ ≥ เวลาเริ่ม | 10:00 → 09:59 ผิดกฎ `negative_duration` แต่ 10:00 → 10:00 ผ่าน | Assignment 1 |


##### 2. Transformation Rules

| ข้อ | กฎ | ตัวอย่าง | ที่มา |
|---|---|---|---|
| 1 | เพิ่ม `taxi_type` | ไฟล์ Green → `taxi_type = 'green'` | มาจาก Assignment 1 เพราะตอนเราไป integrate จะได้รู้ว่ามาจาก source อะไร|
| 2 | ปรับชื่อ Column เวลาให้ตรงกันทุกประเภทรถ | `tpep_pickup_datetime` → `pickup_datetime` และ `dropOff_datetime` → `dropoff_datetime` | Assignment 1 |
| 3 | ปรับชื่อ Column รหัสพื้นที่ให้ตรงกันทุกประเภทรถ | `PULocationID` → `pickup_location_id` และ `DOlocationID` → `dropoff_location_id` | Assignment 1 |
| 4 | แปลง Datatype ให้ตรงกัน แยกไฟล์ที่แปลงไม่ได้ | ประเภทรถ `string` เวลา `timestamp[us]` รหัสพื้นที่ `int64` หรือ NULL | เพิ่มมาใหม่ใน Assignment 2 ป้อง Type ผิดพลาด |
| 5 | แยกแถวที่ผิดกฎ Validation ข้อ 6–7 เก็บเหตุผลแรกและสรุปยอด | `error_reason` เก็บสาเหตุ ส่วน `quality_report.json` เก็บยอด | ต่อยอดจาก Assignment 1 |
| 6 | อ่านครั้งละไม่เกิน 65,536 แถว เขียน Parquet แยกเดือนและประเภทรถ | `transformed/2024-07/green/data/trips.parquet` | Assignment 2 |
| 7 | รวม 4 ประเภทด้วย `UNION ALL` แล้วใช้ `UNLOAD` เขียน Parquet ลง Trusted | ข้อมูลเหมือนกัน 2 แถว ยังนับ 2 เที่ยว | ต่อยอดจาก Assignment 1 |

##### 3. Verification Rules

| ข้อ | กฎ | ตัวอย่าง | ที่มา |
|---|---|---|---|
| 1 | ก่อน Integrate ต้องมีผล Map สำเร็จครบ 4 ประเภทอย่างละหนึ่งครั้ง หากขาดหรือซ้ำให้หยุดก่อนล้างผลเดิม | ขาด FHVHV → `IncompleteBatch` | หลังผ่าน Pipeline มา data จะแนบผล Map มาด้วย เพื่อเอามาเช็คในขั้น Verify นี้ |
| 2 | เช็คว่ามีรถครบ 4 ประเภท ประเภทละอย่างน้อย 1 เที่ยว(row) | Green เหลือ 0 เที่ยว → ไม่ผ่าน | ต่อยอดจาก Assignment 1 |
| 3 | เช็คกฎ Validation ข้อ 6–7 ซ้ำหลังรวมข้อมูล | พบเวลาจบก่อนเริ่ม 1 แถว → ไม่ผ่าน | ต่อยอดจาก Assignment 1 |
| 4 | เช็คยอดรายประเภทว่า Raw = Valid + Quarantine และ Athena นับได้เท่ากับ Valid | Valid 98 แต่ Athena นับได้ 97 → ไม่ผ่าน | ต่อยอดจาก Assignment 1 |
| 5 | เช็คชื่อ ลำดับ ชนิดของ 5 คอลัมน์ และยอดแถวใน Parquet | รายงาน 8 แถว แต่ไฟล์มี 7 แถว → ไม่ผ่าน | |
