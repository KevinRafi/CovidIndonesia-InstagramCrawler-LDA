-- component/update_ods.sql  (PostgreSQL, dijalankan SETELAH delete_ods.sql)
-- Padanan baris "change empty to null" di new_ods_component.sh.
UPDATE ods.component SET component_status = null WHERE component_status = ''
