-- policy/zcmp.sql  (padanan blok #ZCMPPF di new_ods_policy.sh)
-- Variabel teks: ${csv_time}, disisipkan runner.
-- Aturan waktu mengikuti script shell policy (2 kondisi), ditulis langsung di sini
-- dan diberi penanda supaya tercatat di log:
--   jam 05      : DATE(DATIME) >= current_date() - 1
--   jam lainnya : datime >= awal jam dari 60 menit lalu (Asia/Jakarta)
-- Susunan kolom harus sama dengan tabel stg_lfa.gbq_zcmp.
-- CEK: baris POLNUM09 tidak terlihat jelas di foto. Cocokkan dengan script shell.

SELECT
CASE WHEN TRIM(CHDRCOY) is null THEN '' else TRIM(CHDRCOY) end||'|'||
CASE WHEN TRIM(CHDRNUM) is null THEN '' else TRIM(CHDRNUM) end||'|'||
CASE WHEN TRIM(CNTTYPE) is null THEN '' else TRIM(CNTTYPE) end||'|'||
CASE WHEN TRIM(lifcnum) is null THEN '' else TRIM(lifcnum) end||'|'||
CASE WHEN effdate is null THEN 0 else effdate end||'|'||
CASE WHEN next_act_date is null THEN 0 else next_act_date end||'|'||
CASE WHEN TRIM(POLNUM01) is null THEN '' else TRIM(POLNUM01) end||'|'||
CASE WHEN TRIM(POLNUM02) is null THEN '' else TRIM(POLNUM02) end||'|'||
CASE WHEN TRIM(POLNUM03) is null THEN '' else TRIM(POLNUM03) end||'|'||
CASE WHEN TRIM(POLNUM04) is null THEN '' else TRIM(POLNUM04) end||'|'||
CASE WHEN TRIM(POLNUM05) is null THEN '' else TRIM(POLNUM05) end||'|'||
CASE WHEN TRIM(POLNUM06) is null THEN '' else TRIM(POLNUM06) end||'|'||
CASE WHEN TRIM(POLNUM07) is null THEN '' else TRIM(POLNUM07) end||'|'||
CASE WHEN TRIM(POLNUM08) is null THEN '' else TRIM(POLNUM08) end||'|'||
CASE WHEN TRIM(POLNUM09) is null THEN '' else TRIM(POLNUM09) end||'|'||
CASE WHEN TRIM(POLNUM10) is null THEN '' else TRIM(POLNUM10) end||'|'||
CASE WHEN TRIM(STFLAG) is null THEN '' else TRIM(STFLAG) end||'|'||
datime||'|'||
current_datetime('Asia/Jakarta')||'|'||
substring('${csv_time}',1,10)||' '||substring('${csv_time}',12,8)
FROM lifeasia.zcmppf
where
IF(SUBSTRING('${csv_time}', 12, 2) = '05', DATE(DATIME) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY), FORMAT_TIMESTAMP("%Y-%m-%d %k:%M:%S", datime) >= FORMAT_TIMESTAMP("%Y-%m-%d %k:00:00", TIMESTAMP_SUB(current_datetime("Asia/Jakarta"), INTERVAL 60 MINUTE)))   -- paramtime
-- uji satu polis: ganti baris kondisi waktu di atas dengan, misalnya:  chdrnum IN ('isi-nomor-polis')
