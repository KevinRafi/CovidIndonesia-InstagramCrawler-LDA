-- component/delete.sql  (BigQuery, "part data delete" -> stg_lfa.gbq_component_delete)
-- Di script shell hasilnya banyak kolom (select * except) dan dimuat dengan pemisah koma.
-- Di sini ditulis ulang menjadi SATU kolom dengan pemisah '|', urutan kolom sama dengan staging:
--   policy_number | life_number | coverage | rider | header__change_seq | header__change_oper | csv_history | rnk
-- Aturan waktu = param_timeYY di script shell: 3 kondisi seperti aturan umum, tapi kolomnya attu_timestamp.
-- Ditulis langsung di sini dan diberi penanda supaya tercatat di log:
--   jam 05      : DATE(attu_timestamp) >= current_date() - 1
--   jam 07      : attu_timestamp >= awal jam dari 120 menit lalu (Asia/Jakarta)
--   jam lainnya : attu_timestamp >= awal jam dari 60 menit lalu (Asia/Jakarta)

with rank_data AS (
select CHDRNUM, LIFE, COVERAGE, RIDER,
header__change_seq, header__change_oper,
substring('${csv_time}',1,10)||' '||substring('${csv_time}',12,8) as csv_history,
row_number() over (partition by CHDRNUM, LIFE, COVERAGE, RIDER order by header__change_seq desc) as rnk, attu_timestamp
from lifeasia_cdc.covrpf where validflag != '2'
--and chdrnum IN (select chdrnum FROM lifeasia.covrpf where ${param_timeY} AND CHDRNUM NOT IN ('01154991', '14089516','29698092', '59478261') and validflag != '2' group by chdrnum)
--and chdrnum IN ('13024979','13024374','13024401','13024381')
order by header__change_seq)
select
CONCAT(
COALESCE(CAST(CHDRNUM AS STRING), ''), '|',
COALESCE(CAST(LIFE AS STRING), ''), '|',
COALESCE(CAST(COVERAGE AS STRING), ''), '|',
COALESCE(CAST(RIDER AS STRING), ''), '|',
COALESCE(CAST(header__change_seq AS STRING), ''), '|',
COALESCE(CAST(header__change_oper AS STRING), ''), '|',
csv_history, '|',
CAST(rnk AS STRING)
) AS baris
from rank_data A
where header__change_oper = 'D' and rnk = 1
and CASE SUBSTRING('${csv_time}', 12, 2) WHEN '05' THEN DATE(attu_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY) WHEN '07' THEN FORMAT_TIMESTAMP("%Y-%m-%d %k:%M:%S", attu_timestamp) >= FORMAT_TIMESTAMP("%Y-%m-%d %k:00:00", TIMESTAMP_SUB(current_datetime("Asia/Jakarta"), INTERVAL 120 MINUTE)) ELSE FORMAT_TIMESTAMP("%Y-%m-%d %k:%M:%S", attu_timestamp) >= FORMAT_TIMESTAMP("%Y-%m-%d %k:00:00", TIMESTAMP_SUB(current_datetime("Asia/Jakarta"), INTERVAL 60 MINUTE)) END   -- paramtime
