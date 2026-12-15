-- component/delete_ods.sql  (PostgreSQL, dijalankan SETELAH ods.fnc_gbq_component)
-- Padanan baris "DELETE DATA" di new_ods_component.sh.
-- Staging delete dikosongkan tiap run, jadi tidak perlu filter csv_history.
delete from ods.component where POLICY_NUMBER||LIFE_NUMBER||COVERAGE||RIDER in (SELECT POLICY_NUMBER||LIFE_NUMBER||COVERAGE||RIDER FROM stg_lfa.gbq_component_delete where header__change_oper = 'D' and rnk = 1)
