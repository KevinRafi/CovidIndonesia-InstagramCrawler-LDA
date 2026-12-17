"""
etl_runner.py - kerangka ETL BigQuery -> PostgreSQL yang dipakai semua job.

Ini padanan bagian "tetap" dari script shell:
  cek mount -> ambil waktu -> catat START -> query BigQuery -> tulis file CSV
  -> COPY ke staging -> (hapus data lama di ODS, kalau ada) -> panggil fungsi ODS
  -> (SQL PostgreSQL tambahan setelah ODS, kalau ada) -> catat DONE

Dua jenis job:
  - satu tabel sumber  : isi file_sql, prefix_file, tabel_staging (lihat beneficiary.py)
  - banyak tabel sumber: isi sumber=[...] berisi daftar kamus (lihat policy.py)
"""

import logging
import os
import re
import sys
from pathlib import Path
from string import Template

import psycopg2
from google.cloud import bigquery
from google.oauth2 import service_account
from psycopg2 import sql

import config

# Isi file mount yang menandakan mount aman (nilai dari script shell lama).
MOUNT_RADIT = "PunyaRaditJanganDiHapus"

# Folder tempat file .sql berada: sub-folder "sql" di samping file ini.
FOLDER_SQL = Path(__file__).resolve().parent / "sql"

# Variabel aturan waktu umum yang bisa dipakai di file .sql
VARIABEL_WAKTU = "param_timeY"

# Penanda di file .sql untuk baris aturan waktu yang ditulis sendiri, contoh:
#   WHERE DATE(datime) >= IF(...)   -- paramtime
PENANDA_PARAMTIME = "-- paramtime"


# ---------------------------------------------------------------
# Fungsi bantu
# ---------------------------------------------------------------
def _siapkan_log(nama_job):
    """Log ke layar sekaligus ke file di folder log (ditimpa tiap run)."""
    file_log = Path(config.PATH_LOG) / f"LOG_PY_{nama_job.upper()}.txt"
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        handlers=[
            logging.StreamHandler(),
            logging.FileHandler(file_log, mode="w", encoding="utf-8"),
        ],
    )


def _ident(nama):
    """'ods.beneficiary' -> nama tabel/fungsi yang aman dipakai di SQL."""
    return sql.Identifier(*nama.split("."))


def buat_param_time_y(csv_time):
    """
    Padanan param_timeX / param_timeY di script shell: potongan kondisi SQL UTUH
    (termasuk nama kolom), dipakai di file .sql sebagai  ${param_timeY}

    Aturan memakai jam dari csv_time (waktu PostgreSQL), seperti cut -c 12-13:
      - jam 05      : DATE(DATIME) >= current_date() - 1
      - jam 07      : datime >= awal jam dari 120 menit lalu (Asia/Jakarta)
      - jam lainnya : datime >= awal jam dari 60 menit lalu (Asia/Jakarta)

    Waktu "sekarang" dihitung oleh BigQuery saat query berjalan, sama seperti
    di script shell, jadi Python tidak perlu menghitung zona waktu.
    """
    jam = int(csv_time[11:13])  # contoh csv_time: 2026-12-08-10:42:15 -> 10

    if jam == 5:
        return "DATE(DATIME) >= current_date() - 1"

    menit = 120 if jam == 7 else 60
    return f'FORMAT_TIMESTAMP("%Y-%m-%d %k:%M:%S", datime) >= FORMAT_TIMESTAMP("%Y-%m-%d %k:00:00", TIMESTAMP_SUB(current_datetime("Asia/Jakarta"), INTERVAL {menit} MINUTE))'


def _ambil_waktu(conn):
    """Ambil waktu dari PostgreSQL (sama seperti csv_time di script shell)."""
    with conn.cursor() as cur:
        cur.execute("SELECT REPLACE((DATE_TRUNC('second', (CURRENT_TIMESTAMP)::timestamp))::text, ' ', '-')")
        csv_time = cur.fetchone()[0]
    conn.commit()
    return csv_time


def _catat_status(conn, nama_job, status, pesan):
    """Tulis satu baris ke MONITORING.EXECUTION_STATUS, langsung di-commit."""
    with conn.cursor() as cur:
        cur.execute(
            "INSERT INTO MONITORING.EXECUTION_STATUS VALUES ('STG', %s, NOW(), %s, %s)",
            (nama_job, status, pesan),
        )
    conn.commit()


# ---------------------------------------------------------------
# Langkah-langkah ETL
# ---------------------------------------------------------------
def _log_paramtime(file_sql, teks_asli, teks_final, variabel_sql):
    """
    Catat aturan waktu yang BENAR-BENAR dipakai oleh satu file SQL:
      - memakai ${param_timeY}  : catat aturan umum
      - menulis aturan sendiri  : catat baris yang diberi penanda  -- paramtime
    """
    # Cek variabel umum di bagian kode saja (komentar -- ... diabaikan).
    kode_asli = re.sub(r"--[^\n]*", "", teks_asli)
    if re.search(r"\$\{" + VARIABEL_WAKTU + r"\}|\$" + VARIABEL_WAKTU + r"\b", kode_asli):
        logging.info("[%s] ParamY (${%s}): %s", file_sql, VARIABEL_WAKTU, variabel_sql[VARIABEL_WAKTU])
        return

    # Tidak memakai variabel umum: ambil baris kode yang diberi penanda -- paramtime.
    # Baris yang seluruhnya komentar (diawali --) diabaikan, walaupun menyebut penandanya.
    # Baris yang sama persis hanya dicatat sekali.
    baris_ditandai = []
    for baris in teks_final.splitlines():
        if PENANDA_PARAMTIME in baris.lower():
            kode = baris.lower().split(PENANDA_PARAMTIME)[0].strip()
            isi = baris[:len(baris.lower().split(PENANDA_PARAMTIME)[0])].strip()
            if kode and not kode.startswith("--") and isi not in baris_ditandai:
                baris_ditandai.append(isi)

    if baris_ditandai:
        for baris in baris_ditandai:
            logging.info("[%s] ParamY (ditulis di SQL): %s", file_sql, baris)
    else:
        logging.warning(
            "[%s] ParamY: tidak memakai ${param_timeY} dan tidak ada baris bertanda '%s'. Tambahkan penanda itu di akhir baris aturan waktu.",
            file_sql,
            PENANDA_PARAMTIME,
        )


def _query_bigquery_ke_csv(file_sql, parameter, variabel_sql, path_csv):
    """Jalankan query di BigQuery lalu tulis hasilnya ke file, satu baris satu teks."""
    teks_asli = (FOLDER_SQL / file_sql).read_text(encoding="utf-8")

    # Cara 1 (gaya shell): ${param_timeY} dan ${csv_time} diganti teksnya
    # sebelum query dikirim. Tulisan berawalan $ lainnya dibiarkan apa adanya.
    teks_sql = Template(teks_asli).safe_substitute(variabel_sql)
    _log_paramtime(file_sql, teks_asli, teks_sql, variabel_sql)

    # Cara 2 (parameter @nama): kirim hanya parameter yang benar-benar dipakai
    # di query. Yang hanya muncul di komentar (-- ...) tidak dihitung.
    teks_tanpa_komentar = re.sub(r"--[^\n]*", "", teks_sql)
    parameter = [p for p in parameter if f"@{p.name}" in teks_tanpa_komentar]

    # Koneksi BigQuery memakai service account dari file key (sama seperti akun bq di script shell).
    creds = service_account.Credentials.from_service_account_file(config.BQ_KEY_FILE)
    client = bigquery.Client(project=config.BQ_PROJECT, location=config.BQ_LOCATION, credentials=creds)
    job_config = bigquery.QueryJobConfig(query_parameters=parameter)
    hasil = client.query(teks_sql, job_config=job_config).result()

    jumlah = 0
    with open(path_csv, "w", encoding="utf-8") as f:
        for baris in hasil:
            # Padanan sed 's/\"//g': buang semua tanda kutip ganda.
            f.write(baris[0].replace('"', "") + "\n")
            jumlah += 1

    # Sama seperti script lama (chmod 777). Pertimbangkan 0o664 kalau memungkinkan.
    os.chmod(path_csv, 0o777)
    return jumlah


def _muat_ke_staging(conn, tabel_staging, path_csv, kosongkan_dulu=False, delimiter="|"):
    """
    Padanan  \\copy tabel_staging from 'file' DELIMITER '|'  (commit dilakukan oleh pemanggil).
    kosongkan_dulu=True: TRUNCATE tabel staging dulu, dalam transaksi yang sama dengan COPY,
    jadi kalau COPY gagal isi lama staging tidak hilang.
    delimiter: pemisah kolom di file CSV, harus sama dengan pemisah yang dirangkai di file SQL.
    """
    perintah = sql.SQL("COPY {} FROM STDIN DELIMITER {}").format(_ident(tabel_staging), sql.Literal(delimiter))
    with conn.cursor() as cur, open(path_csv, encoding="utf-8") as f:
        if kosongkan_dulu:
            cur.execute(sql.SQL("TRUNCATE TABLE {}").format(_ident(tabel_staging)))
            logging.info("TRUNCATE %s", tabel_staging)
        cur.copy_expert(perintah, f)


def _perbarui_ods(
    conn,
    csv_time,
    csv_history,
    tabel_staging_kunci,
    tabel_ods,
    kolom_kunci,
    fungsi_ods,
    sql_setelah_ods,
):
    """
    (Opsional) hapus data lama di ODS, lalu panggil fungsi ODS SEKALI untuk seluruh job,
    lalu (opsional) jalankan file SQL PostgreSQL di sql_setelah_ods.
    Langkah delete hanya jalan kalau kolom_kunci diisi. Semuanya dalam SATU transaksi:
    kalau salah satu gagal, ODS kembali seperti semula.
    Kunci yang dihapus = gabungan (UNION) kolom kunci dari semua tabel di tabel_staging_kunci.
    File di sql_setelah_ods boleh memakai ${csv_time} dan ${csv_history}.
    """
    panggil = sql.SQL("SELECT {fungsi}(%s)").format(fungsi=_ident(fungsi_ods))

    with conn.cursor() as cur:
        if kolom_kunci:
            # kolom_kunci boleh satu kolom ("policy_number") atau beberapa kolom (["policy_number", "client_number"]).
            daftar_kunci = [kolom_kunci] if isinstance(kolom_kunci, str) else list(kolom_kunci)
            kunci = sql.SQL(", ").join(sql.Identifier(k) for k in daftar_kunci)
            pilihan = sql.SQL(" UNION ").join(
                sql.SQL("SELECT {kunci} FROM {stg} WHERE csv_history = %s").format(
                    kunci=kunci,
                    stg=_ident(t),
                )
                for t in tabel_staging_kunci
            )
            hapus = sql.SQL("DELETE FROM {ods} WHERE ({kunci}) IN ({pilihan})").format(
                ods=_ident(tabel_ods),
                kunci=kunci,
                pilihan=pilihan,
            )
            cur.execute(hapus, (csv_history,) * len(tabel_staging_kunci))
            logging.info("Baris dihapus dari %s: %s", tabel_ods, cur.rowcount)

        cur.execute(panggil, (csv_time,))
        logging.info("Hasil %s: %s", fungsi_ods, cur.fetchone())

        for file_pg in sql_setelah_ods:
            teks_pg = (FOLDER_SQL / file_pg).read_text(encoding="utf-8")
            teks_pg = Template(teks_pg).safe_substitute(
                csv_time=csv_time,
                csv_history=csv_history,
            )
            logging.info("Jalankan SQL setelah ODS: %s", file_pg)
            cur.execute(teks_pg)
            logging.info("Selesai %s: %s baris terpengaruh", file_pg, cur.rowcount)
    conn.commit()


# ---------------------------------------------------------------
# Fungsi utama
# ---------------------------------------------------------------
def jalankan(
    nama_job,
    fungsi_ods,
    tabel_ods=None,
    kolom_kunci=None,
    sumber=None,
    prefix_file=None,
    file_sql=None,
    tabel_staging=None,
    delimiter="|",
    tabel_staging_kunci=None,
    sql_setelah_ods=None,
):
    """
    nama_job            : nama untuk tabel monitoring, contoh 'gbq_beneficiary'
    fungsi_ods          : contoh 'ods.fnc_gbq_beneficiary' (dipanggil sekali per job)

    Langkah delete di ODS (OPSIONAL, diisi per job):
    tabel_ods           : contoh 'ods.beneficiary'
    kolom_kunci         : kolom kunci untuk langkah delete, contoh 'policy_number'
                          atau beberapa kolom: ['policy_number', 'client_number'].
                          Kalau tidak diisi, TIDAK ada langkah delete (langsung fungsi ODS).

    Job dengan SATU tabel sumber (cara singkat):
    prefix_file         : awalan nama file CSV, contoh 'newodsBeneficiary'
    file_sql            : file query di folder sql, contoh 'beneficiary.sql'
    tabel_staging       : contoh 'stg_lfa.gbq_beneficiary'
    delimiter           : (opsional) pemisah kolom di file CSV, bawaan '|'. Contoh: '~'

    Job dengan BANYAK tabel sumber:
    sumber              : daftar kamus, tiap kamus berisi file_sql, prefix_file, tabel_staging,
                          dan (opsional) kosongkan_dulu=True untuk TRUNCATE staging sebelum COPY,
                          dan (opsional) delimiter, contoh "delimiter": "~" (bawaan '|')

    tabel_staging_kunci : tabel staging yang kolom kuncinya dipakai untuk langkah delete
                          (satu nama atau daftar). Kalau kosong: semua tabel staging di sumber.

    sql_setelah_ods     : (opsional) file SQL PostgreSQL di folder sql (satu nama atau daftar),
                          dijalankan SETELAH fungsi ODS dalam transaksi yang sama.
                          Contoh: delete khusus di ODS seperti job agent_licence.
    """
    if sumber is None:
        sumber = [
            {
                "file_sql": file_sql,
                "prefix_file": prefix_file,
                "tabel_staging": tabel_staging,
                "delimiter": delimiter,
            }
        ]
    for s in sumber:
        if not (s.get("file_sql") and s.get("prefix_file") and s.get("tabel_staging")):
            raise ValueError(f"Setiap sumber harus punya file_sql, prefix_file, dan tabel_staging: {s}")
    if len({s["prefix_file"] for s in sumber}) != len(sumber):
        raise ValueError("prefix_file tidak boleh sama antar sumber, karena file CSV akan saling menimpa")
    for s in sumber:
        if len(s.get("delimiter", "|")) != 1:
            raise ValueError(f"delimiter harus tepat satu karakter: {s}")
    if kolom_kunci and not tabel_ods:
        raise ValueError("tabel_ods wajib diisi kalau kolom_kunci diisi (langkah delete)")
    if tabel_staging_kunci is None:
        tabel_staging_kunci = [s["tabel_staging"] for s in sumber]
    elif isinstance(tabel_staging_kunci, str):
        tabel_staging_kunci = [tabel_staging_kunci]
    if sql_setelah_ods is None:
        sql_setelah_ods = []
    elif isinstance(sql_setelah_ods, str):
        sql_setelah_ods = [sql_setelah_ods]

    config.bersihkan_proxy()
    _siapkan_log(nama_job)

    # 1. Cek mount
    mount = config.baca_mount()
    logging.info("Mount: %s", mount)
    if mount != MOUNT_RADIT:
        logging.error("Mounting copot")
        sys.exit(1)

    conn = psycopg2.connect(**config.PG_PARAMS)
    try:
        # 2. Waktu dan filter
        csv_time = _ambil_waktu(conn)
        csv_history = csv_time[:10] + " " + csv_time[11:19]
        param_time_y = buat_param_time_y(csv_time)
        logging.info("Waktunya: %s", csv_time)
        logging.info("Jumlah sumber: %s", len(sumber))

        # Parameter query BigQuery (dipakai di SQL sebagai @csv_history)
        parameter = [bigquery.ScalarQueryParameter("csv_history", "STRING", csv_history)]

        # Variabel gaya shell (dipakai di SQL sebagai ${param_timeY} dan ${csv_time}),
        # sama seperti di script shell, supaya SQL shell bisa disalin apa adanya.
        variabel_sql = {
            "param_timeY": param_time_y,
            "csv_time": csv_time,
        }

        # 3. START -> semua query BigQuery -> satu CSV per sumber (database belum disentuh)
        _catat_status(conn, nama_job, "START", "QUERY STARTED")
        hasil_export = []
        for s in sumber:
            path_csv = f"{config.PATH_FILE}{s['prefix_file']}-{csv_time}.csv"
            logging.info("Export %s -> %s", s["file_sql"], path_csv)
            jumlah = _query_bigquery_ke_csv(s["file_sql"], parameter, variabel_sql, path_csv)
            logging.info("Selesai export %s: %s baris", s["file_sql"], jumlah)
            hasil_export.append((s, path_csv))

        # 4. Semua CSV -> staging masing-masing, dalam satu transaksi
        for s, path_csv in hasil_export:
            logging.info("COPY %s TO %s (delimiter %s)", path_csv, s["tabel_staging"], s.get("delimiter", "|"))
            _muat_ke_staging(conn, s["tabel_staging"], path_csv, s.get("kosongkan_dulu", False), s.get("delimiter", "|"))
        conn.commit()

        # 5. Staging -> ODS (delete kalau ada kolom_kunci, fungsi ODS sekali, lalu SQL setelah ODS kalau ada)
        logging.info("DELETE PREVIOUS DATA + STG LFA TO ODS" if kolom_kunci else "STG LFA TO ODS")
        _perbarui_ods(
            conn,
            csv_time,
            csv_history,
            tabel_staging_kunci,
            tabel_ods,
            kolom_kunci,
            fungsi_ods,
            sql_setelah_ods,
        )

        # 6. DONE (hanya kalau semua langkah di atas berhasil)
        _catat_status(conn, nama_job, "DONE", "QUERY ENDED")
        logging.info("Job %s selesai", nama_job)

    except Exception:
        logging.exception("Job %s GAGAL", nama_job)
        conn.rollback()
        sys.exit(1)
    finally:
        conn.close()
