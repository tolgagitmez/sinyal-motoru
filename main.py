from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import asyncio
import json
import logging
import os
import sqlite3
import time

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger
import ccxt
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import httpx
import pandas as pd
from pydantic import BaseModel
import yfinance as yf

try:
    import psycopg
    from psycopg.rows import dict_row
except ImportError:
    psycopg = None
    dict_row = None

# .env dosyasındaki ortam değişkenlerini yükle
load_dotenv()

# Türkiye saat dilimi (Render UTC sunucusunda bile doğru saat için)
TR_TZ = ZoneInfo("Europe/Istanbul")


def simdi_tr() -> datetime:
    """Türkiye saatine göre güncel datetime döndürür."""
    return datetime.now(TR_TZ)


# Loglama ayarları
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("sinyal_motoru")

# Telegram, veritabanı ve tarayıcı yapılandırması
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
TELEGRAM_COOLDOWN_SANIYE = int(os.getenv("TELEGRAM_COOLDOWN_SANIYE", "3600"))
TARAMA_ARALIGI_DAKIKA = int(os.getenv("TARAMA_ARALIGI_DAKIKA", "5"))
TARAMA_ZAMAN_DILIMI = os.getenv("TARAMA_ZAMAN_DILIMI", "1h").strip() or "1h"
DB_PATH = os.getenv("DB_PATH", "sinyal_motoru.db").strip() or "sinyal_motoru.db"
DATABASE_URL = os.getenv("DATABASE_URL", "").strip()

BILDIRIM_SINYALLERI = {"GÜÇLÜ AL (DİP)", "GÜÇLÜ SAT (TEPE)"}

# Spam engellemek için (sembol, olay) -> son bildirim zamanı kaydı
telegram_gonderim_gecmisi: dict[tuple[str, str], datetime] = {}

# Bellek içi önbellekler
FIRSAT_CACHE: dict[tuple[str, str], tuple[float, list[dict]]] = {}
FIRSAT_CACHE_SANIYE = 120
PIYASA_CACHE: tuple[float, dict] | None = None
PIYASA_CACHE_SANIYE = 300

DOSYA_ADI = "semboller.json"
POZISYON_DOSYASI = "pozisyonlar.json"

VARSAYILAN_SEMBOLLER = {
    "Kripto": ["BTC/USDT", "ETH/USDT", "SOL/USDT", "AVAX/USDT"],
    "Hisse": ["THYAO.IS", "ASELS.IS", "EREGL.IS", "AAPL"],
}

# Otomatik Fırsat Tarayıcısı için geniş piyasa evreni
FIRSAT_EVRENI = {
    "Kripto": [
        "BTC/USDT", "ETH/USDT", "BNB/USDT", "SOL/USDT", "XRP/USDT",
        "AVAX/USDT", "ADA/USDT", "DOGE/USDT", "LINK/USDT", "DOT/USDT",
        "MATIC/USDT", "LTC/USDT", "UNI/USDT", "ATOM/USDT", "NEAR/USDT",
        "APT/USDT", "ARB/USDT", "OP/USDT", "SUI/USDT", "RENDER/USDT",
    ],
    "BIST": [
        "THYAO.IS", "ASELS.IS", "EREGL.IS", "GARAN.IS", "AKBNK.IS",
        "YKBNK.IS", "ISCTR.IS", "SAHOL.IS", "KCHOL.IS", "TUPRS.IS",
        "SISE.IS", "BIMAS.IS", "FROTO.IS", "TOASO.IS", "TCELL.IS",
        "TTKOM.IS", "PETKM.IS", "KRDMD.IS", "ENKAI.IS", "ARCLK.IS",
        "PGSUS.IS", "TAVHL.IS", "MGROS.IS", "SASA.IS", "HEKTS.IS",
        "KOZAL.IS", "EKGYO.IS", "ASTOR.IS", "KONTR.IS", "AEFES.IS",
    ],
    "ABD": [
        "AAPL", "MSFT", "NVDA", "TSLA", "AMZN",
        "GOOGL", "META", "AMD", "NFLX", "PLTR",
    ],
}

# Yedek kripto borsası (ABD IP engeline takılmayan)
kucoin_exchange = ccxt.kucoin()
scheduler = AsyncIOScheduler()
telegram_dinleyici_gorevi: asyncio.Task | None = None


def kripto_verisi_cek(sembol: str, zaman_dilimi: str = "1h", limit: int = 180) -> pd.DataFrame:
    """ABD sunucu (Render) 451 engeline takılmadan 3 katmanlı kripto mum verisi çeker."""
    temiz = sembol.replace("/", "").upper()

    # 1. Katman: Binance Public Market Data API (geo-block yok)
    try:
        yanit = httpx.get(
            "https://data-api.binance.vision/api/v3/klines",
            params={"symbol": temiz, "interval": zaman_dilimi, "limit": limit},
            timeout=8.0,
        )
        if yanit.status_code == 200:
            ham = yanit.json()
            if isinstance(ham, list) and len(ham) >= 20:
                return pd.DataFrame(
                    [
                        [int(m[0]), float(m[1]), float(m[2]), float(m[3]), float(m[4]), float(m[5])]
                        for m in ham
                    ],
                    columns=["time", "open", "high", "low", "close", "volume"],
                )
    except Exception as e:
        logger.debug("Binance Vision geçici hata (%s): %s", sembol, e)

    # 2. Katman: KuCoin (ccxt)
    try:
        ohlcv = kucoin_exchange.fetch_ohlcv(sembol, timeframe=zaman_dilimi, limit=limit)
        if ohlcv and len(ohlcv) >= 20:
            return pd.DataFrame(ohlcv, columns=["time", "open", "high", "low", "close", "volume"])
    except Exception as e:
        logger.debug("KuCoin geçici hata (%s): %s", sembol, e)

    # 3. Katman: Yahoo Finance (BTC/USDT -> BTC-USD)
    baz = sembol.split("/")[0].upper()
    yf_sembol = f"{baz}-USD"
    yf_interval = "1h" if zaman_dilimi == "4h" else zaman_dilimi
    yf_period = "6mo" if yf_interval == "1d" else "2mo"
    df_yf = yf.Ticker(yf_sembol).history(period=yf_period, interval=yf_interval)
    if not df_yf.empty:
        df_yf = df_yf.rename(columns={"High": "high", "Low": "low", "Close": "close", "Volume": "volume"})
        if zaman_dilimi == "4h" and isinstance(df_yf.index, pd.DatetimeIndex):
            df_yf = (
                df_yf.resample("4h")
                .agg({"high": "max", "low": "min", "close": "last", "volume": "sum"})
                .dropna(subset=["close"])
            )
        return df_yf

    raise ValueError(f"{sembol} için kripto verisi hiçbir kaynaktan alınamadı.")


def hisse_verisi_cek(sembol: str, zaman_dilimi: str = "1h") -> pd.DataFrame:
    """Hisse verisini çeker; yfinance'in doğrudan desteklemediği 4h aralığını 1h'den üretir."""
    ticker = yf.Ticker(sembol)
    if zaman_dilimi == "4h":
        df = ticker.history(period="3mo", interval="1h")
        if df.empty:
            return df
        df = df.rename(columns={"High": "high", "Low": "low", "Close": "close", "Volume": "volume"})
        if isinstance(df.index, pd.DatetimeIndex):
            df = (
                df.resample("4h")
                .agg({"high": "max", "low": "min", "close": "last", "volume": "sum"})
                .dropna(subset=["close"])
            )
        return df

    period = "6mo" if zaman_dilimi == "1d" else "2mo"
    df = ticker.history(period=period, interval=zaman_dilimi)
    if df.empty:
        return df
    return df.rename(columns={"High": "high", "Low": "low", "Close": "close", "Volume": "volume"})


# --- ÇİFT MODLU VERİTABANI KATMANI (SUPABASE POSTGRESQL + YEREL SQLITE) ---
def postgres_aktif_mi() -> bool:
    """DATABASE_URL tanımlı ve psycopg kuruluysa PostgreSQL (Supabase) modunu kullanır."""
    return bool(DATABASE_URL and psycopg is not None)


def _sql_uyarla(sql: str, pg: bool) -> str:
    """SQLite '?' yer tutucularını PostgreSQL '%s' biçimine çevirir."""
    if not pg:
        return sql
    return sql.replace("?", "%s")


class _DbOturum:
    """SQLite ve PostgreSQL için tek tip sorgu arayüzü."""

    def __init__(self, conn, pg: bool):
        self.conn = conn
        self.pg = pg

    def execute(self, sql: str, params: tuple = ()):
        uyarlanmis = _sql_uyarla(sql, self.pg)
        if self.pg:
            cur = self.conn.cursor()
            cur.execute(uyarlanmis, params)
            return cur
        return self.conn.execute(uyarlanmis, params)

    def fetchone(self, sql: str, params: tuple = ()) -> dict | None:
        cur = self.execute(sql, params)
        row = cur.fetchone()
        return dict(row) if row is not None else None

    def fetchall(self, sql: str, params: tuple = ()) -> list[dict]:
        cur = self.execute(sql, params)
        return [dict(r) for r in cur.fetchall()]


@contextmanager
def db_baglan():
    """DATABASE_URL varsa Supabase PostgreSQL'e, yoksa yerel SQLite'a bağlanır."""
    if postgres_aktif_mi():
        conn = psycopg.connect(DATABASE_URL, row_factory=dict_row, connect_timeout=10)
        try:
            yield _DbOturum(conn, pg=True)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()
    else:
        db_dir = os.path.dirname(DB_PATH)
        if db_dir:
            os.makedirs(db_dir, exist_ok=True)
        conn = sqlite3.connect(DB_PATH, timeout=15)
        conn.row_factory = sqlite3.Row
        try:
            yield _DbOturum(conn, pg=False)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()


def veritabani_baslat():
    """Tabloları oluşturur ve boşsa eski JSON/varsayılan verileri otomatik aktarır."""
    pg = postgres_aktif_mi()
    id_tipi = "SERIAL PRIMARY KEY" if pg else "INTEGER PRIMARY KEY AUTOINCREMENT"

    ddl_ifadeleri = [
        """
        CREATE TABLE IF NOT EXISTS semboller (
            sembol TEXT NOT NULL,
            piyasa TEXT NOT NULL,
            eklenme_zamani TEXT NOT NULL,
            PRIMARY KEY (sembol, piyasa)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS pozisyonlar (
            sembol TEXT PRIMARY KEY,
            piyasa TEXT NOT NULL,
            alis_fiyati REAL NOT NULL,
            en_yuksek_fiyat REAL NOT NULL,
            hedef_1 REAL NOT NULL,
            hedef_2 REAL,
            stop_loss REAL NOT NULL,
            iz_suren_yuzde REAL NOT NULL DEFAULT 3.0,
            yatirim_tutari REAL,
            eklenme_zamani TEXT NOT NULL
        )
        """,
        f"""
        CREATE TABLE IF NOT EXISTS sinyal_gecmisi (
            id {id_tipi},
            sembol TEXT NOT NULL,
            piyasa TEXT NOT NULL,
            sinyal TEXT NOT NULL,
            skor INTEGER,
            giris_fiyati REAL NOT NULL,
            hedef_1 REAL,
            stop_loss REAL,
            rsi REAL,
            zaman TEXT NOT NULL,
            durum TEXT NOT NULL DEFAULT 'ACIK',
            cikis_fiyati REAL,
            getiri_yuzde REAL,
            kapanis_zamani TEXT
        )
        """,
        f"""
        CREATE TABLE IF NOT EXISTS fiyat_alarmlari (
            id {id_tipi},
            sembol TEXT NOT NULL,
            piyasa TEXT NOT NULL,
            hedef_fiyat REAL NOT NULL,
            yon TEXT NOT NULL,
            aktif INTEGER NOT NULL DEFAULT 1,
            olusturma_zamani TEXT NOT NULL
        )
        """,
    ]

    with db_baglan() as db:
        for ddl in ddl_ifadeleri:
            db.execute(ddl)

        sayim_row = db.fetchone("SELECT COUNT(*) AS adet FROM semboller")
        if (sayim_row or {}).get("adet", 0) == 0:
            kaynak = VARSAYILAN_SEMBOLLER
            if os.path.exists(DOSYA_ADI):
                try:
                    with open(DOSYA_ADI, "r", encoding="utf-8") as f:
                        kaynak = json.load(f)
                    logger.info("Eski %s verileri veritabanına aktarıldı.", DOSYA_ADI)
                except Exception as e:
                    logger.warning("%s okunamadı, varsayılan semboller yüklenecek: %s", DOSYA_ADI, e)

            simdi = simdi_tr().strftime("%Y-%m-%d %H:%M:%S")
            ekle_sql = (
                "INSERT INTO semboller (sembol, piyasa, eklenme_zamani) VALUES (?, ?, ?) ON CONFLICT DO NOTHING"
                if pg
                else "INSERT OR IGNORE INTO semboller (sembol, piyasa, eklenme_zamani) VALUES (?, ?, ?)"
            )
            for piyasa in ("Kripto", "Hisse"):
                for sembol in kaynak.get(piyasa, []):
                    db.execute(ekle_sql, (sembol, piyasa, simdi))

        poz_sayim = db.fetchone("SELECT COUNT(*) AS adet FROM pozisyonlar")
        if (poz_sayim or {}).get("adet", 0) == 0 and os.path.exists(POZISYON_DOSYASI):
            try:
                with open(POZISYON_DOSYASI, "r", encoding="utf-8") as f:
                    eski_pozlar = json.load(f)
                poz_sql = (
                    """
                    INSERT INTO pozisyonlar
                    (sembol, piyasa, alis_fiyati, en_yuksek_fiyat, hedef_1, hedef_2, stop_loss, iz_suren_yuzde, yatirim_tutari, eklenme_zamani)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING
                    """
                    if pg
                    else """
                    INSERT OR IGNORE INTO pozisyonlar
                    (sembol, piyasa, alis_fiyati, en_yuksek_fiyat, hedef_1, hedef_2, stop_loss, iz_suren_yuzde, yatirim_tutari, eklenme_zamani)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """
                )
                for p in eski_pozlar:
                    db.execute(
                        poz_sql,
                        (
                            p["sembol"],
                            p["piyasa"],
                            p["alis_fiyati"],
                            p.get("en_yuksek_fiyat", p["alis_fiyati"]),
                            p["hedef_1"],
                            p.get("hedef_2"),
                            p["stop_loss"],
                            p.get("iz_suren_yuzde", 3.0),
                            p.get("yatirim_tutari"),
                            p.get("eklenme_zamani", simdi_tr().strftime("%Y-%m-%d %H:%M")),
                        ),
                    )
            except Exception as e:
                logger.warning("%s aktarılırken hata: %s", POZISYON_DOSYASI, e)


def sembolleri_yukle() -> dict:
    """Takip listesini veritabanından yükler."""
    veritabani_baslat()
    sonuc = {"Kripto": [], "Hisse": []}
    with db_baglan() as db:
        for row in db.fetchall("SELECT sembol, piyasa FROM semboller ORDER BY eklenme_zamani ASC, sembol ASC"):
            if row["piyasa"] in sonuc:
                sonuc[row["piyasa"]].append(row["sembol"])
    return sonuc


def pozisyonlari_yukle() -> list[dict]:
    """Kullanıcının aldığı pozisyonları veritabanından yükler."""
    veritabani_baslat()
    with db_baglan() as db:
        return db.fetchall("SELECT * FROM pozisyonlar ORDER BY eklenme_zamani DESC")


def pozisyon_zirve_guncelle(sembol: str, yeni_zirve: float):
    """Pozisyonun görülen en yüksek fiyatını veritabanında günceller."""
    with db_baglan() as db:
        db.execute("UPDATE pozisyonlar SET en_yuksek_fiyat = ? WHERE sembol = ?", (yeni_zirve, sembol))


def alarmlari_yukle(sadece_aktif: bool = True) -> list[dict]:
    """Özel fiyat alarmlarını veritabanından döndürür."""
    veritabani_baslat()
    with db_baglan() as db:
        if sadece_aktif:
            return db.fetchall("SELECT * FROM fiyat_alarmlari WHERE aktif = 1 ORDER BY id DESC")
        return db.fetchall("SELECT * FROM fiyat_alarmlari ORDER BY id DESC LIMIT 50")


def sinyal_gecmisine_kaydet(veri: dict):
    """GÜÇLÜ AL / GÜÇLÜ SAT sinyallerini 6 saatlik tekilleştirme ile veritabanına kaydeder."""
    if veri.get("sinyal") not in BILDIRIM_SINYALLERI:
        return

    veritabani_baslat()
    esik = (simdi_tr() - timedelta(hours=6)).strftime("%Y-%m-%d %H:%M:%S")
    with db_baglan() as db:
        var_mi = db.fetchone(
            "SELECT id FROM sinyal_gecmisi WHERE sembol = ? AND sinyal = ? AND zaman >= ? LIMIT 1",
            (veri["sembol"], veri["sinyal"], esik),
        )
        if var_mi:
            return

        db.execute(
            """
            INSERT INTO sinyal_gecmisi
            (sembol, piyasa, sinyal, skor, giris_fiyati, hedef_1, stop_loss, rsi, zaman, durum)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACIK')
            """,
            (
                veri["sembol"],
                veri["piyasa"],
                veri["sinyal"],
                veri.get("skor"),
                veri["fiyat"],
                veri.get("hedef_fiyat"),
                veri.get("stop_loss"),
                veri.get("rsi"),
                veri.get("zaman", simdi_tr().strftime("%Y-%m-%d %H:%M:%S")),
            ),
        )


def acik_sinyalleri_degerlendir(fiyat_haritasi: dict[str, float]):
    """Veritabanındaki ACIK sinyalleri güncel fiyatlarla karşılaştırıp hedef/stop durumunu günceller."""
    if not fiyat_haritasi:
        return
    veritabani_baslat()
    simdi = simdi_tr().strftime("%Y-%m-%d %H:%M:%S")

    with db_baglan() as db:
        aciklar = db.fetchall("SELECT * FROM sinyal_gecmisi WHERE durum = 'ACIK'")
        for row in aciklar:
            guncel = fiyat_haritasi.get(row["sembol"])
            if guncel is None or row["giris_fiyati"] <= 0:
                continue

            giris = float(row["giris_fiyati"])
            degisim = round(((guncel - giris) / giris) * 100, 2)
            yeni_durum = None

            if "AL" in row["sinyal"]:
                if row["hedef_1"] and guncel >= float(row["hedef_1"]):
                    yeni_durum = "HEDEF TUTTU"
                elif row["stop_loss"] and guncel <= float(row["stop_loss"]):
                    yeni_durum = "STOP OLDU"
            elif "SAT" in row["sinyal"]:
                if degisim <= -3.0:
                    yeni_durum = "DÜŞÜŞ TUTTU"
                    degisim = abs(degisim)
                elif degisim >= 4.0:
                    yeni_durum = "TERSTE KALDI"
                    degisim = -abs(degisim)

            if yeni_durum:
                db.execute(
                    """
                    UPDATE sinyal_gecmisi
                    SET durum = ?, cikis_fiyati = ?, getiri_yuzde = ?, kapanis_zamani = ?
                    WHERE id = ?
                    """,
                    (yeni_durum, guncel, degisim, simdi, row["id"]),
                )


def sinyal_gecmisi_ozeti(limit: int = 50) -> dict:
    """Kayıtlı sinyal geçmişini ve genel performans özetini döndürür."""
    veritabani_baslat()
    with db_baglan() as db:
        veriler = db.fetchall("SELECT * FROM sinyal_gecmisi ORDER BY id DESC LIMIT ?", (limit,))
        tum = db.fetchall("SELECT durum, getiri_yuzde FROM sinyal_gecmisi")

        toplam = len(tum)
        basarili = sum(1 for r in tum if r["durum"] in ("HEDEF TUTTU", "DÜŞÜŞ TUTTU"))
        basarisiz = sum(1 for r in tum if r["durum"] in ("STOP OLDU", "TERSTE KALDI"))
        acik = sum(1 for r in tum if r["durum"] == "ACIK")
        kapali = basarili + basarisiz
        getiriler = [float(r["getiri_yuzde"]) for r in tum if r["getiri_yuzde"] is not None]

    return {
        "ozet": {
            "toplam": toplam,
            "basarili": basarili,
            "basarisiz": basarisiz,
            "acik": acik,
            "basari_orani": round((basarili / kapali) * 100) if kapali > 0 else None,
            "ort_getiri": round(sum(getiriler) / len(getiriler), 2) if getiriler else None,
        },
        "veriler": veriler,
    }


# --- PİYASA REJİM FİLTRESİ (XU100 + BTC + KORKU & AÇGÖZLÜLÜK) ---
FNG_TR = {
    "Extreme Fear": "Aşırı Korku",
    "Fear": "Korku",
    "Neutral": "Nötr",
    "Greed": "Açgözlülük",
    "Extreme Greed": "Aşırı Açgözlülük",
}


def piyasa_rejimini_getir(zorla: bool = False) -> dict:
    """BIST 100 (XU100.IS), Bitcoin ve Kripto Korku & Açgözlülük endeksini 5 dk önbellekli döndürür."""
    global PIYASA_CACHE
    simdi_ts = time.time()
    if not zorla and PIYASA_CACHE and (simdi_ts - PIYASA_CACHE[0]) < PIYASA_CACHE_SANIYE:
        return PIYASA_CACHE[1]

    bist = {"fiyat": None, "degisim": None, "trend": "BELİRSİZ"}
    btc = {"fiyat": None, "degisim": None, "trend": "BELİRSİZ"}
    korku_acgozluluk = {"skor": None, "etiket": "Alınamadı"}

    try:
        df_bist = yf.Ticker("XU100.IS").history(period="2mo", interval="1d")
        if len(df_bist) >= 2:
            son = float(df_bist["Close"].iloc[-1])
            onceki = float(df_bist["Close"].iloc[-2])
            ema20 = float(df_bist["Close"].ewm(span=20, adjust=False).mean().iloc[-1])
            bist = {
                "fiyat": round(son, 2),
                "degisim": round(((son - onceki) / onceki) * 100, 2) if onceki else 0.0,
                "trend": "YUKARI" if son >= ema20 else "DÜŞÜŞ",
            }
    except Exception as e:
        logger.warning("XU100.IS piyasa özeti alınamadı: %s", e)

    try:
        df_btc = kripto_verisi_cek("BTC/USDT", zaman_dilimi="1d", limit=30)
        if len(df_btc) >= 2:
            closes = df_btc["close"]
            son = float(closes.iloc[-1])
            onceki = float(closes.iloc[-2])
            ema20 = float(closes.ewm(span=20, adjust=False).mean().iloc[-1])
            btc = {
                "fiyat": round(son, 2),
                "degisim": round(((son - onceki) / onceki) * 100, 2) if onceki else 0.0,
                "trend": "YUKARI" if son >= ema20 else "DÜŞÜŞ",
            }
    except Exception as e:
        logger.warning("BTC/USDT piyasa özeti alınamadı: %s", e)

    try:
        yanit = httpx.get("https://api.alternative.me/fng/?limit=1", timeout=5.0)
        if yanit.status_code == 200:
            veri = yanit.json().get("data", [])
            if veri:
                skor = int(veri[0]["value"])
                ing = veri[0].get("value_classification", "Neutral")
                korku_acgozluluk = {"skor": skor, "etiket": FNG_TR.get(ing, ing)}
    except Exception as e:
        logger.warning("Fear & Greed endeksi alınamadı: %s", e)

    uyari = None
    if (bist["degisim"] is not None and bist["degisim"] <= -2.0) or (
        btc["degisim"] is not None and btc["degisim"] <= -3.5
    ):
        uyari = "⚠️ Piyasa genelinde sert satış baskısı var — dip alımlarında kademeli ve temkinli ilerleyin."
    elif korku_acgozluluk["skor"] is not None and korku_acgozluluk["skor"] <= 25:
        uyari = "🟢 Kripto piyasasında Aşırı Korku bölgesi — tarihsel olarak güçlü dip fırsatları oluşabilir."

    sonuc = {
        "bist100": bist,
        "btc": btc,
        "korku_acgozluluk": korku_acgozluluk,
        "uyari": uyari,
        "zaman": simdi_tr().strftime("%Y-%m-%d %H:%M:%S"),
    }
    PIYASA_CACHE = (simdi_ts, sonuc)
    return sonuc


class SembolIstek(BaseModel):
    sembol: str
    piyasa: str  # "Kripto" veya "Hisse"


class PozisyonIstek(BaseModel):
    sembol: str
    piyasa: str
    alis_fiyati: float
    hedef_1: float
    hedef_2: float | None = None
    stop_loss: float
    iz_suren_yuzde: float = 3.0
    yatirim_tutari: float | None = None


class FiyatAlarmIstek(BaseModel):
    sembol: str
    piyasa: str
    hedef_fiyat: float
    yon: str  # "USTUNDE" veya "ALTINDA"


def indikatorleri_hesapla(df: pd.DataFrame) -> pd.DataFrame:
    """RSI (14), Bollinger (20, 2), MACD (12, 26, 9), EMA50/200, ATR (14) ve Hacim oranını hesaplar."""
    delta = df["close"].diff()
    gain = delta.clip(lower=0).ewm(alpha=1 / 14, adjust=False).mean()
    loss = (-delta.clip(upper=0)).ewm(alpha=1 / 14, adjust=False).mean()
    rs = gain / loss.replace(0, float("nan"))
    df["rsi"] = 100 - (100 / (1 + rs))
    df["rsi"] = df["rsi"].where(loss != 0, 100.0)

    df["sma20"] = df["close"].rolling(window=20).mean()
    df["std20"] = df["close"].rolling(window=20).std()
    df["bb_upper"] = df["sma20"] + (df["std20"] * 2)
    df["bb_lower"] = df["sma20"] - (df["std20"] * 2)

    ema12 = df["close"].ewm(span=12, adjust=False).mean()
    ema26 = df["close"].ewm(span=26, adjust=False).mean()
    df["macd"] = ema12 - ema26
    df["macd_signal"] = df["macd"].ewm(span=9, adjust=False).mean()
    df["macd_hist"] = df["macd"] - df["macd_signal"]

    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
    df["ema200"] = df["close"].ewm(span=200, adjust=False).mean()

    high = df["high"] if "high" in df.columns else df["close"]
    low = df["low"] if "low" in df.columns else df["close"]
    prev_close = df["close"].shift(1)
    tr = pd.concat(
        [(high - low).abs(), (high - prev_close).abs(), (low - prev_close).abs()],
        axis=1,
    ).max(axis=1)
    df["atr"] = tr.ewm(alpha=1 / 14, adjust=False).mean()

    if "volume" in df.columns and df["volume"].notna().any():
        vol_sma = df["volume"].rolling(window=20).mean().replace(0, float("nan"))
        df["vol_ratio"] = df["volume"] / vol_sma
    else:
        df["vol_ratio"] = 1.0

    return df


def uyumsuzluk_tespit_et(df: pd.DataFrame) -> str | None:
    """Son 20 mum içinde RSI Pozitif (dip dönüşü) veya Negatif (tepe dönüşü) uyumsuzluk arar."""
    if len(df) < 20:
        return None

    pencere = df.tail(20)
    ilk = pencere.iloc[:12]
    son = pencere.iloc[12:]

    if son["close"].min() < ilk["close"].min() * 0.998 and son["rsi"].min() > ilk["rsi"].min() + 2.0 and float(son["rsi"].iloc[-1]) <= 45:
        return "POZİTİF"
    if son["close"].max() > ilk["close"].max() * 1.002 and son["rsi"].max() < ilk["rsi"].max() - 2.0 and float(son["rsi"].iloc[-1]) >= 55:
        return "NEGATİF"
    return None


def ust_zaman_dilimi_analizi(df: pd.DataFrame) -> dict:
    """Mevcut mumları 4'erli gruplayarak ekstra API çağrısı yapmadan üst zaman dilimi trendini kontrol eder."""
    if len(df) < 40:
        return {"trend": "NÖTR", "dusen_bicak": False}

    grup_indeksi = [i // 4 for i in range(len(df))]
    htf_close = df["close"].groupby(grup_indeksi).last().reset_index(drop=True)
    if len(htf_close) < 10:
        return {"trend": "NÖTR", "dusen_bicak": False}

    htf_ema20 = htf_close.ewm(span=20, adjust=False).mean()
    son_fiyat = float(htf_close.iloc[-1])
    son_ema = float(htf_ema20.iloc[-1])
    onceki_ema = float(htf_ema20.iloc[-3])
    ema_egim = (son_ema - onceki_ema) / onceki_ema if onceki_ema > 0 else 0.0

    if son_fiyat >= son_ema * 0.99 and ema_egim >= -0.002:
        return {"trend": "YUKARI", "dusen_bicak": False}
    if son_fiyat < son_ema * 0.95 and ema_egim < -0.01:
        return {"trend": "SERT DÜŞÜŞ", "dusen_bicak": True}
    return {"trend": "YATAY / ZAYIF", "dusen_bicak": False}


def mini_backtest_hesapla(df: pd.DataFrame) -> dict:
    """Son mumlar üzerinde RSI dip stratejisinin geçmiş hedefe ulaşma oranını hesaplar."""
    if len(df) < 45:
        return {"sinyal_sayisi": 0, "basarili": 0, "basari_orani": None, "ort_getiri": None}

    high_col = df["high"] if "high" in df.columns else df["close"]
    low_col = df["low"] if "low" in df.columns else df["close"]

    sinyal_sayisi = 0
    basarili = 0
    getiriler = []
    son_giris_idx = -10

    for i in range(20, len(df) - 12):
        if i - son_giris_idx < 8:
            continue
        rsi_val = df["rsi"].iloc[i]
        atr_val = df["atr"].iloc[i]
        giris = float(df["close"].iloc[i])
        if pd.isna(rsi_val) or pd.isna(atr_val) or giris <= 0:
            continue

        if rsi_val <= 35:
            sinyal_sayisi += 1
            son_giris_idx = i
            hedef = giris + max(giris * 0.03, float(atr_val) * 2.0)
            stop = giris - max(giris * 0.02, float(atr_val) * 1.5)

            sonuc_getiri = None
            ufuk = min(i + 20, len(df))
            for j in range(i + 1, ufuk):
                if float(low_col.iloc[j]) <= stop:
                    sonuc_getiri = ((stop - giris) / giris) * 100
                    break
                if float(high_col.iloc[j]) >= hedef:
                    basarili += 1
                    sonuc_getiri = ((hedef - giris) / giris) * 100
                    break

            if sonuc_getiri is None:
                cikis = float(df["close"].iloc[ufuk - 1])
                sonuc_getiri = ((cikis - giris) / giris) * 100
                if sonuc_getiri > 0:
                    basarili += 1

            getiriler.append(sonuc_getiri)

    if sinyal_sayisi == 0:
        return {"sinyal_sayisi": 0, "basarili": 0, "basari_orani": None, "ort_getiri": None}

    return {
        "sinyal_sayisi": sinyal_sayisi,
        "basarili": basarili,
        "basari_orani": round((basarili / sinyal_sayisi) * 100),
        "ort_getiri": round(sum(getiriler) / len(getiriler), 1),
    }


def sinyal_uret(sembol: str, piyasa: str, df: pd.DataFrame) -> dict:
    """Çoklu indikatör, ATR hedefleri, RSI uyumsuzluğu, üst zaman dilimi onayı ve mini backtest üretir."""
    if df is None or len(df) < 20:
        raise ValueError("İndikatör hesaplamak için yeterli mum verisi yok (en az 20 mum gerekli).")

    df = indikatorleri_hesapla(df.copy())
    son = df.iloc[-1]
    onceki = df.iloc[-2]

    if pd.isna(son["rsi"]) or pd.isna(son["bb_lower"]) or pd.isna(son["bb_upper"]):
        raise ValueError("İndikatör değerleri hesaplanamadı (eksik veri).")

    ham_fiyat = float(son["close"])
    basamak = 4 if ham_fiyat < 10 else 2
    fiyat = round(ham_fiyat, basamak)
    rsi = round(float(son["rsi"]), 2)
    bb_alt = float(son["bb_lower"])
    bb_orta = float(son["sma20"])
    bb_ust = float(son["bb_upper"])
    atr = float(son["atr"]) if not pd.isna(son["atr"]) and float(son["atr"]) > 0 else ham_fiyat * 0.02
    macd_hist = float(son["macd_hist"])
    onceki_hist = float(onceki["macd_hist"]) if not pd.isna(onceki["macd_hist"]) else macd_hist
    vol_ratio = float(son["vol_ratio"]) if not pd.isna(son["vol_ratio"]) else 1.0

    uyumsuzluk = uyumsuzluk_tespit_et(df)
    mtf = ust_zaman_dilimi_analizi(df)
    backtest = mini_backtest_hesapla(df)

    skor = 50
    nedenler = []

    if rsi <= 30:
        skor += 22
        nedenler.append(f"RSI {rsi} (Aşırı satım / dip bölgesi)")
    elif rsi <= 38:
        skor += 14
        nedenler.append(f"RSI {rsi} (Alım bölgesine yakın)")
    elif rsi >= 70:
        skor -= 22
        nedenler.append(f"RSI {rsi} (Aşırı alım / tepe bölgesi)")
    elif rsi >= 62:
        skor -= 14
        nedenler.append(f"RSI {rsi} (Kâr realizasyonu bölgesi)")

    if ham_fiyat <= bb_alt * 1.015:
        skor += 14
        nedenler.append("Fiyat Bollinger alt bandında (tepki potansiyeli)")
    elif ham_fiyat >= bb_ust * 0.985:
        skor -= 14
        nedenler.append("Fiyat Bollinger üst bandında (direnç bölgesi)")

    if uyumsuzluk == "POZİTİF":
        skor += 15
        nedenler.append("RSI Pozitif Uyumsuzluk (güçlü dip dönüşü)")
    elif uyumsuzluk == "NEGATİF":
        skor -= 15
        nedenler.append("RSI Negatif Uyumsuzluk (zayıflayan yükseliş)")

    if macd_hist > onceki_hist and macd_hist > 0:
        skor += 8
        nedenler.append("MACD pozitif momentumda")
    elif macd_hist > onceki_hist:
        skor += 5
        nedenler.append("MACD düşüşü yavaşladı (dönüş sinyali)")
    elif macd_hist < onceki_hist and macd_hist < 0:
        skor -= 8
        nedenler.append("MACD negatif baskıda")

    if mtf["trend"] == "YUKARI":
        skor += 6
        nedenler.append("Üst zaman dilimi trendi pozitif")
    elif mtf["dusen_bicak"] and uyumsuzluk != "POZİTİF":
        skor -= 10
        nedenler.append("⚠️ Üst zaman dilimi sert düşüşte (düşen bıçak riski)")

    if vol_ratio >= 1.5 and rsi <= 45:
        skor += 8
        nedenler.append(f"Hacim ortalamanın {vol_ratio:.1f}x katı (güçlü ilgi)")
    elif vol_ratio >= 1.5 and rsi >= 60:
        skor -= 5
        nedenler.append(f"Yüksek hacimli tepe ({vol_ratio:.1f}x)")

    skor = max(0, min(100, int(round(skor))))

    dinamik_stop = ham_fiyat - max(ham_fiyat * 0.015, min(atr * 1.5, ham_fiyat * 0.12))
    dinamik_hedef_1 = max(ham_fiyat + max(ham_fiyat * 0.025, atr * 2.0), bb_orta)
    dinamik_hedef_2 = max(dinamik_hedef_1 + max(ham_fiyat * 0.02, atr * 1.5), bb_ust)

    if rsi <= 30 and ham_fiyat <= bb_alt * 1.01:
        sinyal = "AL BÖLGESİ" if (mtf["dusen_bicak"] and uyumsuzluk != "POZİTİF") else "GÜÇLÜ AL (DİP)"
        hedef = round(dinamik_hedef_1, basamak)
        hedef_2 = round(dinamik_hedef_2, basamak)
        stop_loss = round(dinamik_stop, basamak)
    elif rsi <= 35 or (skor >= 72 and rsi <= 45):
        sinyal = "AL BÖLGESİ"
        hedef = round(dinamik_hedef_1, basamak)
        hedef_2 = round(dinamik_hedef_2, basamak)
        stop_loss = round(dinamik_stop, basamak)
    elif rsi >= 70 and ham_fiyat >= bb_ust * 0.99:
        sinyal = "GÜÇLÜ SAT (TEPE)"
        hedef = None
        hedef_2 = None
        stop_loss = None
    elif rsi >= 65 or (uyumsuzluk == "NEGATİF" and rsi >= 58):
        sinyal = "SAT BÖLGESİ"
        hedef = None
        hedef_2 = None
        stop_loss = None
    else:
        sinyal = "NÖTR"
        hedef = round(dinamik_hedef_1, basamak)
        hedef_2 = round(dinamik_hedef_2, basamak)
        stop_loss = round(dinamik_stop, basamak)

    potansiyel_yuzde = round(((hedef - ham_fiyat) / ham_fiyat) * 100, 1) if hedef and ham_fiyat > 0 else None
    risk = (ham_fiyat - stop_loss) if stop_loss else None
    odul = (hedef - ham_fiyat) if hedef else None
    risk_odul = round(odul / risk, 2) if risk and odul and risk > 0 else None

    if not nedenler:
        nedenler.append("Fiyat dengeli bölgede seyrediyor")

    return {
        "sembol": sembol,
        "piyasa": piyasa,
        "fiyat": fiyat,
        "rsi": rsi,
        "atr": round(atr, basamak),
        "skor": skor,
        "sinyal": sinyal,
        "hedef_fiyat": hedef,
        "hedef_2": hedef_2,
        "stop_loss": stop_loss,
        "potansiyel_yuzde": potansiyel_yuzde,
        "risk_odul": risk_odul,
        "uyumsuzluk": uyumsuzluk,
        "ust_trend": mtf["trend"],
        "dusen_bicak": mtf["dusen_bicak"],
        "backtest": backtest,
        "hacim_orani": round(vol_ratio, 2),
        "nedenler": nedenler,
        "zaman": simdi_tr().strftime("%Y-%m-%d %H:%M:%S"),
    }


def tek_sembol_analiz(sembol: str, piyasa: str, zaman_dilimi: str = "1h") -> dict:
    """Tek bir kripto veya hisse sembolünü çeker ve analiz eder (hata olursa izole eder)."""
    try:
        if piyasa == "Kripto":
            df = kripto_verisi_cek(sembol, zaman_dilimi=zaman_dilimi, limit=180)
            return sinyal_uret(sembol, "Kripto", df)
        else:
            df = hisse_verisi_cek(sembol, zaman_dilimi=zaman_dilimi)
            if df.empty:
                return {"sembol": sembol, "piyasa": piyasa, "hata": "Veri bulunamadı"}
            return sinyal_uret(sembol, piyasa, df)
    except Exception as e:
        logger.warning("%s tarama hatası (%s): %s", piyasa, sembol, e)
        return {"sembol": sembol, "piyasa": piyasa, "hata": str(e)}


def tum_sembolleri_tara(zaman_dilimi: str = "1h") -> list[dict]:
    """Takip listesindeki tüm sembolleri paralel tarar, güçlü sinyalleri kaydeder ve açık sinyalleri değerlendirir."""
    veri = sembolleri_yukle()
    gorevler = []
    for s in veri.get("Kripto", []):
        gorevler.append((s, "Kripto"))
    for s in veri.get("Hisse", []):
        gorevler.append((s, "Hisse"))

    sonuclar = []
    with ThreadPoolExecutor(max_workers=8) as havuz:
        future_map = {
            havuz.submit(tek_sembol_analiz, s, p, zaman_dilimi): (s, p)
            for s, p in gorevler
        }
        for fut in as_completed(future_map):
            sonuclar.append(fut.result())

    sira = {s: idx for idx, (s, _) in enumerate(gorevler)}
    sonuclar.sort(key=lambda x: sira.get(x["sembol"], 999))

    fiyat_haritasi = {}
    for item in sonuclar:
        if "hata" not in item:
            fiyat_haritasi[item["sembol"]] = item["fiyat"]
            if item.get("sinyal") in BILDIRIM_SINYALLERI:
                sinyal_gecmisine_kaydet(item)

    acik_sinyalleri_degerlendir(fiyat_haritasi)
    return sonuclar


def firsat_evrenini_tara(kategori: str = "TUMU", zaman_dilimi: str = "1h", zorla: bool = False) -> list[dict]:
    """Geniş BIST, ABD ve Kripto evrenini 2 dk önbellekli ve paralel tarayıp skora göre sıralar."""
    cache_key = (kategori, zaman_dilimi)
    simdi_ts = time.time()
    if not zorla and cache_key in FIRSAT_CACHE:
        kayit_ts, cached = FIRSAT_CACHE[cache_key]
        if (simdi_ts - kayit_ts) < FIRSAT_CACHE_SANIYE:
            return cached

    gorevler = []
    if kategori in ("TUMU", "Kripto"):
        gorevler.extend((s, "Kripto") for s in FIRSAT_EVRENI["Kripto"])
    if kategori in ("TUMU", "BIST", "Hisse"):
        gorevler.extend((s, "Hisse") for s in FIRSAT_EVRENI["BIST"])
    if kategori in ("TUMU", "ABD", "Hisse"):
        gorevler.extend((s, "Hisse") for s in FIRSAT_EVRENI["ABD"])

    sonuclar = []
    fiyat_haritasi = {}
    with ThreadPoolExecutor(max_workers=10) as havuz:
        future_map = {
            havuz.submit(tek_sembol_analiz, s, p, zaman_dilimi): (s, p)
            for s, p in gorevler
        }
        for fut in as_completed(future_map):
            res = fut.result()
            if "hata" not in res:
                sonuclar.append(res)
                fiyat_haritasi[res["sembol"]] = res["fiyat"]
                if res.get("sinyal") in BILDIRIM_SINYALLERI:
                    sinyal_gecmisine_kaydet(res)

    acik_sinyalleri_degerlendir(fiyat_haritasi)
    sonuclar.sort(key=lambda x: (x.get("skor", 0), -x.get("rsi", 50)), reverse=True)
    FIRSAT_CACHE[cache_key] = (simdi_ts, sonuclar)
    return sonuclar


def cooldown_aktif_mi(sembol: str, olay: str, simdi: datetime | None = None) -> bool:
    """Aynı sembol ve olay için soğuma süresinin (cooldown) dolup dolmadığını kontrol eder."""
    simdi = simdi or simdi_tr()
    son_gonderim = telegram_gonderim_gecmisi.get((sembol, olay))
    if son_gonderim is None:
        return False
    return (simdi - son_gonderim) < timedelta(seconds=TELEGRAM_COOLDOWN_SANIYE)


def telegram_mesaji_hazirla(veri: dict) -> str:
    """Telegram bildirimi için okunaklı HTML mesaj metni oluşturur."""
    para_birimi = "₺" if veri["sembol"].endswith(".IS") else "$"
    ikon = "🟢" if "AL" in veri["sinyal"] else "🔴"

    satirlar = [
        f"{ikon} <b>{veri['sinyal']}</b> (Skor: {veri.get('skor', '-')}/100)",
        f"📌 <b>Sembol:</b> {veri['sembol']} ({veri['piyasa']})",
        f"💰 <b>Fiyat:</b> {veri['fiyat']} {para_birimi}",
        f"📊 <b>RSI (14):</b> {veri['rsi']} | <b>Üst Trend:</b> {veri.get('ust_trend', '-')}",
    ]

    if veri.get("hedef_fiyat") is not None:
        yuzde = f" (+%{veri['potansiyel_yuzde']})" if veri.get("potansiyel_yuzde") else ""
        rr = f" | R/R: 1:{veri['risk_odul']}" if veri.get("risk_odul") else ""
        satirlar.append(f"🎯 <b>1. Hedef (ATR):</b> {veri['hedef_fiyat']} {para_birimi}{yuzde}{rr}")
    if veri.get("hedef_2") is not None:
        satirlar.append(f"🚀 <b>2. Hedef:</b> {veri['hedef_2']} {para_birimi}")
    if veri.get("stop_loss") is not None:
        satirlar.append(f"🛑 <b>Stop-Loss (ATR):</b> {veri['stop_loss']} {para_birimi}")

    bt = veri.get("backtest") or {}
    if bt.get("sinyal_sayisi", 0) > 0:
        satirlar.append(
            f"📈 <b>Geçmiş Karne:</b> %{bt['basari_orani']} başarı ({bt['basarili']}/{bt['sinyal_sayisi']})"
        )

    if veri.get("nedenler"):
        satirlar.append(f"💡 <b>Neden:</b> {', '.join(veri['nedenler'][:2])}")

    satirlar.append(f"🕒 <b>Zaman:</b> {veri['zaman']}")
    return "\n".join(satirlar)


async def telegram_direkt_mesaj_gonder(html_metin: str, chat_id: str | None = None) -> bool:
    """Cooldown olmadan doğrudan Telegram yanıtı gönderir."""
    hedef_chat = chat_id or TELEGRAM_CHAT_ID
    if not TELEGRAM_BOT_TOKEN or not hedef_chat:
        return False

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": hedef_chat, "text": html_metin, "parse_mode": "HTML"}
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            yanit = await client.post(url, json=payload)
            yanit.raise_for_status()
        return True
    except Exception as e:
        logger.error("Telegram mesajı gönderilemedi: %s", e)
        return False


async def telegram_ham_mesaj_gonder(sembol: str, olay: str, html_metin: str) -> bool:
    """Cooldown kontrolü yaparak Telegram'a bildirim gönderir."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return False
    if cooldown_aktif_mi(sembol, olay):
        logger.info("Soğuma süresi aktif, bildirim atlandı: %s (%s)", sembol, olay)
        return False

    basarili = await telegram_direkt_mesaj_gonder(html_metin)
    if basarili:
        telegram_gonderim_gecmisi[(sembol, olay)] = simdi_tr()
        logger.info("Telegram bildirimi gönderildi: %s (%s)", sembol, olay)
    return basarili


async def telegram_bildirim_gonder(veri: dict) -> bool:
    """Güçlü sinyalleri soğuma süresi kontrolüyle Telegram Bot API üzerinden gönderir."""
    return await telegram_ham_mesaj_gonder(
        veri["sembol"], veri["sinyal"], telegram_mesaji_hazirla(veri)
    )


def pozisyon_durumu_degerlendir(poz: dict, guncel: float | None, analiz: dict) -> tuple[dict, bool]:
    """Pozisyonun zirvesini, iz süren stop seviyesini, kâr/zarar tutarını ve durumunu hesaplar."""
    degisti = False
    en_yuksek = float(poz.get("en_yuksek_fiyat") or poz["alis_fiyati"])
    iz_yuzde = float(poz.get("iz_suren_yuzde") or 3.0)
    yatirim_tutari = poz.get("yatirim_tutari")

    if guncel is not None and guncel > en_yuksek:
        en_yuksek = guncel
        poz["en_yuksek_fiyat"] = en_yuksek
        degisti = True

    basamak = 4 if poz["alis_fiyati"] < 10 else 2
    iz_suren_stop = round(en_yuksek * (1 - iz_yuzde / 100.0), basamak)
    kar_yuzde = (
        round(((guncel - poz["alis_fiyati"]) / poz["alis_fiyati"]) * 100, 2)
        if guncel is not None and poz["alis_fiyati"] > 0
        else None
    )
    kar_tutari = (
        round(float(yatirim_tutari) * (kar_yuzde / 100.0), 2)
        if yatirim_tutari and kar_yuzde is not None
        else None
    )

    karda_zirve = en_yuksek >= poz["alis_fiyati"] * 1.03

    durum = "BEKLEMEDE"
    if guncel is not None:
        if karda_zirve and guncel <= iz_suren_stop and guncel > poz["alis_fiyati"]:
            durum = "İZ SÜREN STOP (KÂRI KİLİTLE / SAT)"
        elif poz.get("hedef_2") and guncel >= poz["hedef_2"]:
            durum = "2. HEDEF GELDİ (SAT)"
        elif guncel >= poz["hedef_1"]:
            durum = "1. HEDEF GELDİ (KÂR AL)"
        elif guncel <= poz["stop_loss"]:
            durum = "STOP-LOSS TETİKLENDİ"
        elif analiz.get("sinyal") == "GÜÇLÜ SAT (TEPE)":
            durum = "TEPE UYARISI (SAT)"

    zengin = {
        **poz,
        "en_yuksek_fiyat": en_yuksek,
        "iz_suren_yuzde": iz_yuzde,
        "iz_suren_stop": iz_suren_stop,
        "guncel_fiyat": guncel,
        "kar_yuzde": kar_yuzde,
        "kar_tutari": kar_tutari,
        "durum": durum,
        "rsi": analiz.get("rsi"),
    }
    return zengin, degisti


async def fiyat_alarmlarini_kontrol_et(zaman_dilimi: str):
    """Aktif özel fiyat alarmlarını kontrol eder; hedef fiyata ulaşınca Telegram atar ve kapatır."""
    alarmlar = alarmlari_yukle(sadece_aktif=True)
    if not alarmlar:
        return

    for al in alarmlar:
        analiz = await asyncio.to_thread(tek_sembol_analiz, al["sembol"], al["piyasa"], zaman_dilimi)
        if "hata" in analiz:
            continue

        fiyat = float(analiz["fiyat"])
        hedef = float(al["hedef_fiyat"])
        tetiklendi = (al["yon"] == "USTUNDE" and fiyat >= hedef) or (
            al["yon"] == "ALTINDA" and fiyat <= hedef
        )
        if tetiklendi:
            para = "₺" if al["sembol"].endswith(".IS") else "$"
            yon_txt = "üzerine çıktı" if al["yon"] == "USTUNDE" else "altına düştü"
            mesaj = (
                f"🔔 <b>ÖZEL FİYAT ALARMI TETİKLENDİ!</b>\n"
                f"📌 <b>Sembol:</b> {al['sembol']} ({al['piyasa']})\n"
                f"🎯 <b>Hedef Seviye:</b> {hedef} {para} ({yon_txt})\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para}"
            )
            await telegram_direkt_mesaj_gonder(mesaj)
            with db_baglan() as db:
                db.execute("UPDATE fiyat_alarmlari SET aktif = 0 WHERE id = ?", (al["id"],))
            logger.info("Fiyat alarmı tetiklendi ve kapatıldı: %s @ %s", al["sembol"], hedef)


# --- İKİ YÖNLÜ TELEGRAM BOT KOMUT İŞLEYİCİSİ ---
def firsat_listesi_mesaji(baslik: str, veriler: list[dict], adet: int = 5) -> str:
    """Fırsat taraması sonuçlarını kompakt Telegram HTML listesine dönüştürür."""
    secilen = [v for v in veriler if "hata" not in v and not v["sinyal"].startswith("GÜÇLÜ SAT")][:adet]
    if not secilen:
        return f"{baslik}\nŞu an öne çıkan güçlü bir dip/alım adayı bulunamadı."

    satirlar = [f"<b>{baslik}</b>", ""]
    for idx, item in enumerate(secilen, 1):
        para = "₺" if item["sembol"].endswith(".IS") else "$"
        bt = item.get("backtest") or {}
        bt_txt = f" | Karne: %{bt['basari_orani']}" if bt.get("sinyal_sayisi", 0) > 0 else ""
        uyari = " ⚠️" if item.get("dusen_bicak") else ""
        satirlar.append(
            f"{idx}. <b>{item['sembol']}</b> — Skor: <b>{item['skor']}/100</b>{uyari}\n"
            f"   💰 {item['fiyat']} {para} | RSI: {item['rsi']} | {item['sinyal']}\n"
            f"   🎯 Hedef: {item['hedef_fiyat']} {para} (+%{item.get('potansiyel_yuzde') or 0}) | 🛑 Stop: {item['stop_loss']} {para}{bt_txt}"
        )
    return "\n".join(satirlar)


async def telegram_komut_isle(metin: str, gonderen_chat_id: str) -> str | None:
    """Gelen Telegram komutunu işler ve yanıt metnini döndürür."""
    if TELEGRAM_CHAT_ID and str(gonderen_chat_id) != str(TELEGRAM_CHAT_ID):
        logger.warning("Yetkisiz chat_id komutu engellendi: %s", gonderen_chat_id)
        return None

    parcalar = metin.strip().split()
    if not parcalar:
        return None

    komut = parcalar[0].lower().split("@")[0]

    if komut in ("/start", "/yardim", "/help"):
        return (
            "🤖 <b>Akıllı Dip &amp; Hedef Botu Komutları</b>\n\n"
            "🔍 <code>/dip</code> — En güçlü 5 dip/alım fırsatını bulur\n"
            "📊 <code>/tara bist</code> — BIST 30'daki en iyi 5 adayı listeler\n"
            "🪙 <code>/tara kripto</code> — Kripto piyasasındaki en iyi 5 adayı listeler\n"
            "🇺🇸 <code>/tara abd</code> — ABD hisselerindeki en iyi 5 adayı listeler\n"
            "🧭 <code>/piyasa</code> — BIST 100, BTC ve Korku &amp; Açgözlülük özeti\n"
            "🔔 <code>/alarm THYAO.IS 320</code> — Özel fiyat alarmı kurar\n"
            "🎯 <code>/portfoy</code> — Aldıklarının canlı kâr/zarar ve iz süren stop durumu\n"
            "📜 <code>/gecmis</code> — Kaydedilen sinyallerin gerçek başarı karnesi\n"
            "➕ <code>/ekle THYAO.IS</code> veya <code>/ekle XRP</code> — Takip listesine ekler\n"
            "ℹ️ <code>/durum</code> — Sunucu ve veritabanı bilgisi"
        )

    if komut == "/alarm":
        if len(parcalar) < 3:
            return "Kullanım: <code>/alarm THYAO.IS 320</code> veya <code>/alarm BTC 85000</code>"
        sembol = parcalar[1].strip().upper()
        try:
            hedef = float(parcalar[2].replace(",", "."))
        except ValueError:
            return "Geçerli bir hedef fiyat yazın (ör. <code>/alarm THYAO.IS 320</code>)."

        if sembol.endswith(".IS") or sembol in FIRSAT_EVRENI["ABD"]:
            piyasa = "Hisse"
        else:
            piyasa = "Kripto"
            if "/" not in sembol:
                sembol = f"{sembol}/USDT"

        analiz = await asyncio.to_thread(tek_sembol_analiz, sembol, piyasa, "1h")
        guncel = analiz.get("fiyat") if "hata" not in analiz else None
        yon = "USTUNDE" if (guncel is None or hedef >= guncel) else "ALTINDA"

        veritabani_baslat()
        with db_baglan() as db:
            db.execute(
                "INSERT INTO fiyat_alarmlari (sembol, piyasa, hedef_fiyat, yon, aktif, olusturma_zamani) VALUES (?, ?, ?, ?, 1, ?)",
                (sembol, piyasa, hedef, yon, simdi_tr().strftime("%Y-%m-%d %H:%M")),
            )
        para = "₺" if sembol.endswith(".IS") else "$"
        yon_txt = "üzerine çıkınca" if yon == "USTUNDE" else "altına düşünce"
        return f"🔔 <b>Alarm Kuruldu:</b> {sembol} {hedef} {para} {yon_txt} bildirim alacaksın."

    if komut == "/piyasa":
        oz = await asyncio.to_thread(piyasa_rejimini_getir, False)
        b = oz["bist100"]
        c = oz["btc"]
        f = oz["korku_acgozluluk"]
        satirlar = [
            "🧭 <b>Genel Piyasa Rejimi</b>",
            f"🇹🇷 <b>BIST 100:</b> {b['fiyat']} ({'+' if (b['degisim'] or 0) >= 0 else ''}%{b['degisim']}) • {b['trend']}",
            f"₿ <b>Bitcoin:</b> {c['fiyat']} $ ({'+' if (c['degisim'] or 0) >= 0 else ''}%{c['degisim']}) • {c['trend']}",
            f"😱 <b>Korku &amp; Açgözlülük:</b> {f['skor']}/100 ({f['etiket']})",
        ]
        if oz.get("uyari"):
            satirlar.append(f"\n{oz['uyari']}")
        return "\n".join(satirlar)

    if komut == "/durum":
        liste = sembolleri_yukle()
        poz_sayisi = len(pozisyonlari_yukle())
        alarm_sayisi = len(alarmlari_yukle(sadece_aktif=True))
        gecmis = sinyal_gecmisi_ozeti(limit=5)["ozet"]
        db_modu = "PostgreSQL (Bulut)" if postgres_aktif_mi() else "SQLite (Yerel)"
        return (
            f"✅ <b>Sinyal Motoru Aktif ({db_modu})</b>\n"
            f"📋 Takip: {len(liste.get('Kripto', []))} Kripto, {len(liste.get('Hisse', []))} Hisse\n"
            f"🎯 Pozisyon: {poz_sayisi} | 🔔 Aktif Alarm: {alarm_sayisi} | 📜 Sinyal: {gecmis['toplam']}\n"
            f"⏱️ Tarama: Her {TARAMA_ARALIGI_DAKIKA} dk ({TARAMA_ZAMAN_DILIMI}) | 🕒 TR: {simdi_tr().strftime('%H:%M')}"
        )

    if komut == "/gecmis":
        veri = sinyal_gecmisi_ozeti(limit=5)
        oz = veri["ozet"]
        if oz["toplam"] == 0:
            return "📜 Henüz kaydedilmiş güçlü sinyal yok. Sistem <code>GÜÇLÜ AL</code> veya <code>GÜÇLÜ SAT</code> yakaladığında otomatik kaydeder."
        basari_txt = f"%{oz['basari_orani']}" if oz["basari_orani"] is not None else "Henüz kapanan yok"
        ort_txt = f"{'+' if (oz['ort_getiri'] or 0) >= 0 else ''}%{oz['ort_getiri']}" if oz["ort_getiri"] is not None else "-"
        satirlar = [
            "📜 <b>Sinyal Performans Karnesi</b>",
            f"Toplam: <b>{oz['toplam']}</b> | Başarı: <b>{basari_txt}</b> | Ort. Getiri: <b>{ort_txt}</b>",
            "",
        ]
        for s in veri["veriler"]:
            getiri_ek = f" ({'+' if s['getiri_yuzde'] >= 0 else ''}%{s['getiri_yuzde']})" if s["getiri_yuzde"] is not None else ""
            satirlar.append(f"• <b>{s['sembol']}</b> {s['sinyal']} @ {s['giris_fiyati']} → <b>{s['durum']}</b>{getiri_ek}")
        return "\n".join(satirlar)

    if komut == "/dip":
        sonuclar = await asyncio.to_thread(firsat_evrenini_tara, "TUMU", TARAMA_ZAMAN_DILIMI, False)
        return firsat_listesi_mesaji("🔍 En Güçlü 5 Dip & Alım Fırsatı (BIST + Kripto + ABD)", sonuclar, 5)

    if komut == "/tara":
        hedef = parcalar[1].upper() if len(parcalar) > 1 else "TUMU"
        eslesme = {"BIST": "BIST", "KRIPTO": "Kripto", "KRİPTO": "Kripto", "ABD": "ABD", "TUMU": "TUMU"}
        kategori = eslesme.get(hedef, "TUMU")
        sonuclar = await asyncio.to_thread(firsat_evrenini_tara, kategori, TARAMA_ZAMAN_DILIMI, False)
        return firsat_listesi_mesaji(f"📊 {kategori} Piyasası En İyi 5 Fırsat", sonuclar, 5)

    if komut == "/portfoy":
        pozlar = pozisyonlari_yukle()
        if not pozlar:
            return "🎯 Şu an açık pozisyonun yok. Arayüzden herhangi bir kartta <b>Aldım</b> diyerek ekleyebilirsin."

        satirlar = ["🎯 <b>Aldıklarım &amp; Canlı Durum</b>", ""]
        for poz in pozlar:
            analiz = await asyncio.to_thread(tek_sembol_analiz, poz["sembol"], poz["piyasa"], TARAMA_ZAMAN_DILIMI)
            guncel = analiz.get("fiyat") if "hata" not in analiz else None
            zengin, degisti = pozisyon_durumu_degerlendir(poz, guncel, analiz)
            if degisti:
                pozisyon_zirve_guncelle(poz["sembol"], zengin["en_yuksek_fiyat"])
            para = "₺" if poz["sembol"].endswith(".IS") else "$"
            kar_y = zengin["kar_yuzde"]
            kar_t = zengin["kar_tutari"]
            tutar_ek = f" ({'+' if kar_t >= 0 else ''}{kar_t} {para})" if kar_t is not None else ""
            satirlar.append(
                f"• <b>{poz['sembol']}</b>: {guncel} {para} ({'+' if (kar_y or 0) >= 0 else ''}%{kar_y}{tutar_ek})\n"
                f"  Durum: <b>{zengin['durum']}</b> | İz Süren: {zengin['iz_suren_stop']} {para}"
            )
        return "\n".join(satirlar)

    if komut == "/ekle":
        if len(parcalar) < 2:
            return "Kullanım: <code>/ekle GARAN.IS</code> veya <code>/ekle XRP</code>"
        sembol = parcalar[1].strip().upper()
        if sembol.endswith(".IS") or sembol in FIRSAT_EVRENI["ABD"]:
            piyasa = "Hisse"
        else:
            piyasa = "Kripto"
            if "/" not in sembol:
                sembol = f"{sembol}/USDT"

        veritabani_baslat()
        with db_baglan() as db:
            var_mi = db.fetchone(
                "SELECT 1 AS x FROM semboller WHERE sembol = ? AND piyasa = ?", (sembol, piyasa)
            )
            if var_mi:
                return f"ℹ️ <b>{sembol}</b> zaten takip listende var."
            db.execute(
                "INSERT INTO semboller (sembol, piyasa, eklenme_zamani) VALUES (?, ?, ?)",
                (sembol, piyasa, simdi_tr().strftime("%Y-%m-%d %H:%M:%S")),
            )
        return f"✅ <b>{sembol}</b> ({piyasa}) takip listene eklendi."

    return None


async def telegram_komut_dinleyici():
    """Telegram Bot API getUpdates ile gelen komutları arka planda dinler."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return

    logger.info("İki yönlü Telegram komut dinleyicisi başlatıldı (/dip, /tara, /piyasa, /alarm, /portfoy, /gecmis, /ekle).")
    offset = 0
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"

    while True:
        try:
            async with httpx.AsyncClient(timeout=35.0) as client:
                yanit = await client.get(url, params={"offset": offset, "timeout": 25})
                if yanit.status_code == 200:
                    veri = yanit.json()
                    for guncelleme in veri.get("result", []):
                        offset = guncelleme["update_id"] + 1
                        mesaj = guncelleme.get("message") or {}
                        metin = mesaj.get("text", "")
                        chat_id = str((mesaj.get("chat") or {}).get("id", ""))
                        if metin.startswith("/"):
                            cevap = await telegram_komut_isle(metin, chat_id)
                            if cevap:
                                await telegram_direkt_mesaj_gonder(cevap, chat_id=chat_id)
                elif yanit.status_code == 409:
                    await asyncio.sleep(10)
                else:
                    await asyncio.sleep(5)
        except asyncio.CancelledError:
            logger.info("Telegram komut dinleyicisi durduruldu.")
            break
        except Exception as e:
            logger.warning("Telegram dinleyici geçici hata: %s", e)
            await asyncio.sleep(5)


async def sabah_ozeti_gonder():
    """Hafta içi her sabah 09:45 (Türkiye saati) BIST ve Kripto günün en iyi 3 fırsatını Telegram'a gönderir."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return
    try:
        sonuclar = await asyncio.to_thread(firsat_evrenini_tara, "TUMU", TARAMA_ZAMAN_DILIMI, True)
        mesaj = firsat_listesi_mesaji("☀️ Günaydın! BIST & Kripto Sabah Fırsat Özeti", sonuclar, 3)
        await telegram_direkt_mesaj_gonder(mesaj)
        logger.info("Sabah fırsat özeti Telegram'a gönderildi.")
    except Exception as e:
        logger.error("Sabah özeti gönderilirken hata: %s", e)


async def pozisyon_alarmlarini_kontrol_et(zaman_dilimi: str):
    """Kullanıcının aldığı pozisyonları kontrol eder; hedef, iz süren stop veya stop-loss'ta Telegram atar."""
    pozisyonlar = pozisyonlari_yukle()
    if not pozisyonlar:
        return

    for poz in pozisyonlar:
        analiz = await asyncio.to_thread(tek_sembol_analiz, poz["sembol"], poz["piyasa"], zaman_dilimi)
        if "hata" in analiz:
            continue

        fiyat = analiz["fiyat"]
        zengin, degisti = pozisyon_durumu_degerlendir(poz, fiyat, analiz)
        if degisti:
            pozisyon_zirve_guncelle(poz["sembol"], zengin["en_yuksek_fiyat"])

        para = "₺" if poz["sembol"].endswith(".IS") else "$"
        kar_yuzde = zengin["kar_yuzde"]
        kar_t = zengin["kar_tutari"]
        tutar_str = f" / {'+' if kar_t >= 0 else ''}{kar_t} {para}" if kar_t is not None else ""
        durum = zengin["durum"]

        if durum == "İZ SÜREN STOP (KÂRI KİLİTLE / SAT)":
            mesaj = (
                f"🔒 <b>İZ SÜREN STOP TETİKLENDİ (KÂRI KİLİTLE)!</b>\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"📈 <b>Görülen Zirve:</b> {zengin['en_yuksek_fiyat']} {para}\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Kâr: +%{kar_yuzde}{tutar_str})\n"
                f"🛑 <b>İz Süren Seviye (-%{zengin['iz_suren_yuzde']}):</b> {zengin['iz_suren_stop']} {para}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_TRAILING", mesaj)
        elif durum == "2. HEDEF GELDİ (SAT)":
            mesaj = (
                f"🚀 <b>2. HEDEF GELDİ (SATIŞ ZAMANI)!</b>\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Kâr: +%{kar_yuzde}{tutar_str})\n"
                f"🎯 <b>2. Hedef:</b> {poz['hedef_2']} {para}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_HEDEF_2", mesaj)
        elif durum == "1. HEDEF GELDİ (KÂR AL)":
            mesaj = (
                f"🎯 <b>1. HEDEF GELDİ (KÂR AL)!</b>\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Kâr: +%{kar_yuzde}{tutar_str})\n"
                f"🎯 <b>1. Hedef:</b> {poz['hedef_1']} {para}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_HEDEF_1", mesaj)
        elif durum == "STOP-LOSS TETİKLENDİ":
            mesaj = (
                f"🛑 <b>STOP-LOSS SEVİYESİNE DÜŞTÜ!</b>\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Durum: %{kar_yuzde}{tutar_str})\n"
                f"🛑 <b>Stop-Loss:</b> {poz['stop_loss']} {para}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_STOP", mesaj)


async def arka_plan_taramasi():
    """Her 5 dakikada bir takip listesini, açık pozisyonları ve özel fiyat alarmlarını tarar."""
    logger.info("Otomatik arka plan taraması başlatıldı (zaman dilimi: %s)...", TARAMA_ZAMAN_DILIMI)
    try:
        sonuclar = await asyncio.to_thread(tum_sembolleri_tara, TARAMA_ZAMAN_DILIMI)

        guclu_sinyal_sayisi = 0
        for item in sonuclar:
            if "hata" in item:
                continue
            if item.get("sinyal") in BILDIRIM_SINYALLERI:
                guclu_sinyal_sayisi += 1
                await telegram_bildirim_gonder(item)

        await pozisyon_alarmlarini_kontrol_et(TARAMA_ZAMAN_DILIMI)
        await fiyat_alarmlarini_kontrol_et(TARAMA_ZAMAN_DILIMI)

        logger.info(
            "Arka plan taraması tamamlandı. Toplam: %d sembol, Güçlü sinyal: %d",
            len(sonuclar),
            guclu_sinyal_sayisi,
        )
    except Exception as e:
        logger.error("Arka plan taraması sırasında beklenmeyen hata: %s", e)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Uygulama açılışında veritabanını (Supabase/SQLite), tarayıcıyı ve Telegram dinleyicisini başlatır."""
    global telegram_dinleyici_gorevi
    veritabani_baslat()

    scheduler.add_job(
        arka_plan_taramasi,
        trigger=IntervalTrigger(minutes=TARAMA_ARALIGI_DAKIKA),
        id="otomatik_sinyal_tarayici",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    scheduler.add_job(
        sabah_ozeti_gonder,
        trigger=CronTrigger(day_of_week="mon-fri", hour=9, minute=45, timezone=TR_TZ),
        id="sabah_firsat_ozeti",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    scheduler.start()

    if TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID:
        telegram_dinleyici_gorevi = asyncio.create_task(telegram_komut_dinleyici())

    db_etiket = "PostgreSQL (Supabase)" if postgres_aktif_mi() else f"SQLite ({DB_PATH})"
    logger.info(
        "Arka plan tarayıcısı başlatıldı (Veritabanı: %s, her %d dk, sabah özeti: 09:45 TR).",
        db_etiket,
        TARAMA_ARALIGI_DAKIKA,
    )
    try:
        yield
    finally:
        if telegram_dinleyici_gorevi and not telegram_dinleyici_gorevi.done():
            telegram_dinleyici_gorevi.cancel()
            try:
                await telegram_dinleyici_gorevi
            except asyncio.CancelledError:
                pass
        if scheduler.running:
            scheduler.shutdown(wait=False)
            logger.info("Arka plan tarayıcısı durduruldu.")


app = FastAPI(title="Borsa & Kripto Sinyal Motoru", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/saglik")
def saglik_kontrolu():
    """Sunucu, veritabanı modu, zamanlayıcı ve Telegram bot durumunu döndürür."""
    return {
        "durum": "aktif",
        "veritabani": "PostgreSQL (Bulut)" if postgres_aktif_mi() else f"SQLite ({DB_PATH})",
        "tarayici_aktif": scheduler.running,
        "tarama_araligi_dakika": TARAMA_ARALIGI_DAKIKA,
        "telegram_yapilandirildi": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
        "telegram_komut_dinleyici": bool(telegram_dinleyici_gorevi and not telegram_dinleyici_gorevi.done()),
        "zaman": simdi_tr().strftime("%Y-%m-%d %H:%M:%S"),
    }


@app.get("/piyasa-ozeti")
def piyasa_ozeti(zorla: bool = False):
    """BIST 100 (XU100.IS), Bitcoin ve Kripto Korku & Açgözlülük endeksini döndürür."""
    return piyasa_rejimini_getir(zorla=zorla)


@app.post("/sembol-ekle")
def sembol_ekle(istek: SembolIstek):
    veritabani_baslat()
    sembol = istek.sembol.strip().upper()

    if istek.piyasa not in ["Kripto", "Hisse"]:
        raise HTTPException(status_code=400, detail="Piyasa 'Kripto' veya 'Hisse' olmalıdır.")

    if istek.piyasa == "Kripto" and "/" not in sembol:
        sembol = f"{sembol}/USDT"

    with db_baglan() as db:
        var_mi = db.fetchone(
            "SELECT 1 AS x FROM semboller WHERE sembol = ? AND piyasa = ?", (sembol, istek.piyasa)
        )
        if var_mi:
            raise HTTPException(status_code=400, detail="Bu sembol zaten listede var.")
        db.execute(
            "INSERT INTO semboller (sembol, piyasa, eklenme_zamani) VALUES (?, ?, ?)",
            (sembol, istek.piyasa, simdi_tr().strftime("%Y-%m-%d %H:%M:%S")),
        )
    return {"mesaj": f"{sembol} eklendi.", "sembol": sembol}


@app.delete("/sembol-sil")
def sembol_sil(sembol: str, piyasa: str):
    veritabani_baslat()
    with db_baglan() as db:
        cur = db.execute("DELETE FROM semboller WHERE sembol = ? AND piyasa = ?", (sembol, piyasa))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Sembol bulunamadı.")
    return {"mesaj": f"{sembol} silindi."}


@app.get("/sinyaller")
def tum_sinyalleri_getir(zaman_dilimi: str = "1h"):
    sonuclar = tum_sembolleri_tara(zaman_dilimi=zaman_dilimi)
    return {"toplam": len(sonuclar), "veriler": sonuclar}


@app.get("/firsat-tara")
def firsatlari_tara(kategori: str = "TUMU", zaman_dilimi: str = "1h", zorla: bool = False):
    """Geniş BIST, ABD ve Kripto evrenini tarayarak potansiyel dip/yükseliş adaylarını listeler."""
    sonuclar = firsat_evrenini_tara(kategori=kategori, zaman_dilimi=zaman_dilimi, zorla=zorla)
    return {"toplam": len(sonuclar), "veriler": sonuclar}


@app.get("/sinyal-gecmisi")
def sinyal_gecmisini_getir(limit: int = 50):
    """Sistemin ürettiği geçmiş GÜÇLÜ AL / SAT sinyallerini ve gerçek başarı karnesini döndürür."""
    return sinyal_gecmisi_ozeti(limit=limit)


@app.get("/alarmlar")
def alarmlari_getir():
    """Aktif özel fiyat alarmlarını döndürür."""
    veriler = alarmlari_yukle(sadece_aktif=True)
    return {"toplam": len(veriler), "veriler": veriler}


@app.post("/alarm-ekle")
def alarm_ekle(istek: FiyatAlarmIstek):
    veritabani_baslat()
    sembol = istek.sembol.strip().upper()
    yon = istek.yon.strip().upper()
    if yon not in ("USTUNDE", "ALTINDA"):
        raise HTTPException(status_code=400, detail="Yön 'USTUNDE' veya 'ALTINDA' olmalıdır.")
    if istek.hedef_fiyat <= 0:
        raise HTTPException(status_code=400, detail="Hedef fiyat pozitif olmalıdır.")

    with db_baglan() as db:
        if db.pg:
            row = db.fetchone(
                "INSERT INTO fiyat_alarmlari (sembol, piyasa, hedef_fiyat, yon, aktif, olusturma_zamani) VALUES (?, ?, ?, ?, 1, ?) RETURNING id",
                (sembol, istek.piyasa, istek.hedef_fiyat, yon, simdi_tr().strftime("%Y-%m-%d %H:%M")),
            )
            alarm_id = row["id"] if row else None
        else:
            cur = db.execute(
                "INSERT INTO fiyat_alarmlari (sembol, piyasa, hedef_fiyat, yon, aktif, olusturma_zamani) VALUES (?, ?, ?, ?, 1, ?)",
                (sembol, istek.piyasa, istek.hedef_fiyat, yon, simdi_tr().strftime("%Y-%m-%d %H:%M")),
            )
            alarm_id = cur.lastrowid
    return {"mesaj": f"{sembol} için fiyat alarmı kuruldu.", "id": alarm_id}


@app.delete("/alarm-sil")
def alarm_sil(alarm_id: int):
    veritabani_baslat()
    with db_baglan() as db:
        cur = db.execute("DELETE FROM fiyat_alarmlari WHERE id = ?", (alarm_id,))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Alarm bulunamadı.")
    return {"mesaj": "Alarm silindi."}


@app.get("/pozisyonlar")
def pozisyonlari_getir(zaman_dilimi: str = "1h"):
    """Aldığım pozisyonların canlı fiyat, kâr/zarar, zirve ve iz süren stop durumlarını döndürür."""
    pozisyonlar = pozisyonlari_yukle()
    sonuclar = []

    for poz in pozisyonlar:
        analiz = tek_sembol_analiz(poz["sembol"], poz["piyasa"], zaman_dilimi)
        guncel = analiz.get("fiyat") if "hata" not in analiz else None
        zengin, degisti = pozisyon_durumu_degerlendir(poz, guncel, analiz)
        if degisti:
            pozisyon_zirve_guncelle(poz["sembol"], zengin["en_yuksek_fiyat"])
        sonuclar.append(zengin)

    return {"toplam": len(sonuclar), "veriler": sonuclar}


@app.post("/pozisyon-ekle")
def pozisyon_ekle(istek: PozisyonIstek):
    veritabani_baslat()
    sembol = istek.sembol.strip().upper()
    eklenme = simdi_tr().strftime("%Y-%m-%d %H:%M")

    with db_baglan() as db:
        var_mi = db.fetchone("SELECT 1 AS x FROM pozisyonlar WHERE sembol = ?", (sembol,))
        if var_mi:
            raise HTTPException(status_code=400, detail="Bu sembol zaten aldıklarım listesinde.")
        db.execute(
            """
            INSERT INTO pozisyonlar
            (sembol, piyasa, alis_fiyati, en_yuksek_fiyat, hedef_1, hedef_2, stop_loss, iz_suren_yuzde, yatirim_tutari, eklenme_zamani)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                sembol,
                istek.piyasa,
                istek.alis_fiyati,
                istek.alis_fiyati,
                istek.hedef_1,
                istek.hedef_2,
                istek.stop_loss,
                istek.iz_suren_yuzde,
                istek.yatirim_tutari,
                eklenme,
            ),
        )

    return {"mesaj": f"{sembol} takibe alındı.", "sembol": sembol}


@app.delete("/pozisyon-sil")
def pozisyon_sil(sembol: str):
    veritabani_baslat()
    with db_baglan() as db:
        cur = db.execute("DELETE FROM pozisyonlar WHERE sembol = ?", (sembol,))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Pozisyon bulunamadı.")
    return {"mesaj": f"{sembol} pozisyonu kapatıldı."}
