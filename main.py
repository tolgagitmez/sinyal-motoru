from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import asynccontextmanager, contextmanager
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
import asyncio
import csv
import io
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
from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import Response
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

VARSAYILAN_PROFIL = "genel"
BILDIRIM_SINYALLERI = {"GÜÇLÜ AL (DİP)", "GÜÇLÜ SAT (TEPE)"}
SINYAL_ZAMAN_ASIMI_SAAT = 72
SINYAL_TEKRAR_ENGEL_SAAT = 24
SANAL_KASA_BASLANGIC_TRY = 100000.0
SANAL_KASA_BASLANGIC_USD = 10000.0
SANAL_KASA_MAKS_POZISYON = 5
SANAL_KASA_KOMISYON_TEK_YON = 0.002  # %0.2 alış + %0.2 satış = %0.4 gidiş-dönüş
HABER_CACHE: dict[tuple[str, str], tuple[float, dict]] = {}
RISKLI_HABER_KELIMELERI = (
    "bedelli", "zarar", "soruşturma", "sorusturma", "brüt takas", "brut takas",
    "tedbir", "dava", "iflas", "konkordato", "haciz", "hack", "exploit",
    "delist", "bankruptcy", "lawsuit", "fraud", "sec charges", "insolvency",
)


def haber_risk_kontrol(sembol: str, piyasa: str) -> dict:
    """Son 48 saatlik haber başlıklarında yüksek riskli temel/KAP uyarısı tarar (30 dk önbellekli)."""
    anahtar = (piyasa, sembol)
    simdi_ts = time.time()
    cached = HABER_CACHE.get(anahtar)
    if cached and (simdi_ts - cached[0]) < 1800:
        return cached[1]
    sonuc = {"riskli": False, "baslik": None, "kelime": None}
    try:
        yf_sembol = sembol.replace("/USDT", "-USD") if piyasa == "Kripto" else sembol
        haberler = yf.Ticker(yf_sembol).news or []
        sinir_ts = simdi_ts - 48 * 3600
        for h in haberler[:10]:
            icerik = h.get("content") if isinstance(h, dict) and isinstance(h.get("content"), dict) else h
            if not isinstance(icerik, dict):
                continue
            baslik = str(icerik.get("title") or h.get("title") or "").strip()
            if not baslik:
                continue
            yayin_ts = h.get("providerPublishTime")
            if isinstance(yayin_ts, (int, float)) and yayin_ts < sinir_ts:
                continue
            kucuk = baslik.lower()
            for kw in RISKLI_HABER_KELIMELERI:
                if kw in kucuk:
                    sonuc = {"riskli": True, "baslik": baslik[:110], "kelime": kw}
                    break
            if sonuc["riskli"]:
                break
    except Exception:
        pass
    HABER_CACHE[anahtar] = (simdi_ts, sonuc)
    return sonuc

# Spam engellemek için (hedef_chat, sembol, olay) -> son bildirim zamanı kaydı
telegram_gonderim_gecmisi: dict[tuple[str, str, str], datetime] = {}

# Telegram butonlarıyla adım adım "Alarm Kur" / "Sembol Ekle" akışı için bekleyen durum
telegram_bekleyen_islem: dict[str, str] = {}

# Tavan gören pozisyonları takip ederek tavan bozulduğunda acil uyarı atmak için: (profil, sembol) -> tavan_fiyati
tavan_gordu_kayit: dict[tuple[str, str], float] = {}


def bist_seans_acik_mi(simdi: datetime | None = None) -> bool:
    """BIST seans saatlerini kontrol eder (Hafta içi 09:55 - 18:15 TR)."""
    simdi = simdi or simdi_tr()
    if simdi.weekday() >= 5:  # Cumartesi / Pazar
        return False
    dakika = simdi.hour * 60 + simdi.minute
    return (9 * 60 + 55) <= dakika <= (18 * 60 + 15)


def bist_acilis_gurultusu_mu(simdi: datetime | None = None) -> bool:
    """BIST açılışındaki ilk 25 dakikalık (09:55 - 10:20 TR) yüksek spread/gap gürültüsünü tespit eder."""
    simdi = simdi or simdi_tr()
    if simdi.weekday() >= 5:
        return False
    dakika = simdi.hour * 60 + simdi.minute
    return (9 * 60 + 55) <= dakika < (10 * 60 + 20)

# Mesaj altında doğrudan görünen tıklanabilir inline butonlar
TELEGRAM_INLINE_BUTONLAR = {
    "inline_keyboard": [
        [
            {"text": "🔍 En İyi Dipler", "callback_data": "CMD:/dip"},
            {"text": "🧭 Piyasa Özeti", "callback_data": "CMD:/piyasa"},
        ],
        [
            {"text": "📊 BIST 100 Tara", "callback_data": "CMD:/tara bist"},
            {"text": "🪙 Kripto Tara", "callback_data": "CMD:/tara kripto"},
        ],
        [
            {"text": "🎯 Aldıklarım", "callback_data": "CMD:/portfoy"},
            {"text": "📜 Sinyal Geçmişi", "callback_data": "CMD:/gecmis"},
        ],
        [
            {"text": "🔔 Alarm Kur", "callback_data": "ACT:ALARM"},
            {"text": "➕ Sembol Ekle", "callback_data": "ACT:EKLE"},
        ],
        [
            {"text": "💰 Kâr Karnem", "callback_data": "CMD:/kar"},
            {"text": "ℹ️ Durum", "callback_data": "CMD:/durum"},
        ],
        [
            {"text": "🌐 Canlı Paneli Aç", "url": "https://tolgagitmez.github.io/sinyal-motoru/"},
        ],
    ]
}

TELEGRAM_BOT_KOMUTLARI = [
    {"command": "dip", "description": "En güçlü 5 dip ve alım fırsatını bul"},
    {"command": "piyasa", "description": "BIST 100, BTC ve Korku/Açgözlülük özeti"},
    {"command": "tara", "description": "Piyasa tara (/tara bist, kripto, abd)"},
    {"command": "portfoy", "description": "Aldıklarım ve iz süren stop durumu"},
    {"command": "alarm", "description": "Özel fiyat alarmı kur (Örn: /alarm THYAO.IS 320)"},
    {"command": "ekle", "description": "Takip listene sembol ekle (Örn: /ekle XRP)"},
    {"command": "ekle_alim", "description": "Açık pozisyona kademeli alım (DCA) ekle"},
    {"command": "gecmis", "description": "Sinyal performans karnesi"},
    {"command": "kar", "description": "Kapanan işlemler ve gerçekleşen kâr defteri"},
    {"command": "haftalik", "description": "Son 7 günlük haftalık kâr ve strateji raporu"},
    {"command": "durum", "description": "Sunucu ve profil durumu"},
    {"command": "yardim", "description": "Menü ve butonları aç"},
]

# Bellek içi önbellekler
FIRSAT_CACHE: dict[tuple[str, str], tuple[float, list[dict]]] = {}
FIRSAT_CACHE_SANIYE = 120
PIYASA_CACHE: tuple[float, dict] | None = None
PIYASA_CACHE_SANIYE = 300
BENCHMARK_CACHE: dict[tuple[str, str], tuple[float, float]] = {}
GUNLUK_DIP_CACHE: dict[tuple[str, str], tuple[float, dict]] = {}
CANLI_KARNE_CACHE: dict[str, tuple[float, dict]] = {}


def sembol_canli_karne_etkisi(sembol: str) -> dict:
    """Veritabanındaki gerçek kapanmış sinyal geçmişinden sembol bazlı öz-öğrenen başarı puanı üretir (10 dk önbellekli)."""
    simdi_ts = time.time()
    cached = CANLI_KARNE_CACHE.get(sembol)
    if cached and (simdi_ts - cached[0]) < 600:
        return cached[1]
    sonuc = {"puan": 0, "engel": False, "neden": None}
    try:
        with db_baglan() as db:
            satirlar = db.fetchall(
                "SELECT durum FROM sinyal_gecmisi WHERE sembol = ? AND durum != 'ACIK' ORDER BY id DESC LIMIT 20",
                (sembol,),
            )
        if len(satirlar) >= 3:
            basarili = sum(1 for r in satirlar if "TUTTU" in str(r.get("durum", "")))
            oran = round((basarili / len(satirlar)) * 100)
            if oran < 35:
                sonuc = {
                    "puan": -12,
                    "engel": True,
                    "neden": f"🧊 Canlı geçmiş başarısı düşük (%{oran}, {basarili}/{len(satirlar)}) — otomatik soğutma",
                }
            elif oran >= 70:
                sonuc = {
                    "puan": 6,
                    "engel": False,
                    "neden": f"🌟 Canlı geçmiş başarısı güçlü (%{oran}, {basarili}/{len(satirlar)})",
                }
    except Exception:
        pass
    CANLI_KARNE_CACHE[sembol] = (simdi_ts, sonuc)
    return sonuc

# BIST 100 Sektör Haritası (Portföy yoğunlaşma ve risk kalkanı için)
SEKTOR_HARITASI: dict[str, str] = {
    # Banka
    "GARAN.IS": "Banka", "AKBNK.IS": "Banka", "YKBNK.IS": "Banka", "ISCTR.IS": "Banka",
    "TSKB.IS": "Banka", "VAKBN.IS": "Banka", "HALKB.IS": "Banka",
    # Holding
    "SAHOL.IS": "Holding", "KCHOL.IS": "Holding", "DOHOL.IS": "Holding", "ALARK.IS": "Holding",
    "AGHOL.IS": "Holding", "TKFEN.IS": "Holding", "BRYAT.IS": "Holding",
    # Havacılık
    "THYAO.IS": "Havacılık", "PGSUS.IS": "Havacılık", "TAVHL.IS": "Havacılık",
    # Enerji & Yenilenebilir
    "TUPRS.IS": "Enerji", "ASTOR.IS": "Enerji", "KONTR.IS": "Enerji", "ODAS.IS": "Enerji",
    "AKSEN.IS": "Enerji", "ZOREN.IS": "Enerji", "ENERY.IS": "Enerji", "GESAN.IS": "Enerji",
    "YEOTK.IS": "Enerji", "EUPWR.IS": "Enerji", "SMRTG.IS": "Enerji", "ALFAS.IS": "Enerji",
    "CWENE.IS": "Enerji",
    # Sanayi, Metal & Madencilik
    "EREGL.IS": "Sanayi & Metal", "KRDMD.IS": "Sanayi & Metal", "KOZAL.IS": "Sanayi & Metal",
    "KOZAA.IS": "Sanayi & Metal", "BRSAN.IS": "Sanayi & Metal", "KCAER.IS": "Sanayi & Metal",
    "EGEEN.IS": "Sanayi & Metal", "ARCLK.IS": "Sanayi & Metal", "VESTL.IS": "Sanayi & Metal",
    "VESBE.IS": "Sanayi & Metal",
    # Otomotiv & Lastik
    "FROTO.IS": "Otomotiv", "TOASO.IS": "Otomotiv", "DOAS.IS": "Otomotiv",
    "OTKAR.IS": "Otomotiv", "TTRAK.IS": "Otomotiv", "BRISA.IS": "Otomotiv", "GOODY.IS": "Otomotiv",
    # Perakende & Gıda
    "BIMAS.IS": "Perakende & Gıda", "MGROS.IS": "Perakende & Gıda", "SOKM.IS": "Perakende & Gıda",
    "MAVI.IS": "Perakende & Gıda", "ULKER.IS": "Perakende & Gıda", "CCOLA.IS": "Perakende & Gıda",
    "AEFES.IS": "Perakende & Gıda",
    # Teknoloji, Savunma & İletişim
    "ASELS.IS": "Teknoloji & Savunma", "TCELL.IS": "Teknoloji & Savunma", "TTKOM.IS": "Teknoloji & Savunma",
    "MIATK.IS": "Teknoloji & Savunma", "REEDR.IS": "Teknoloji & Savunma", "LOGO.IS": "Teknoloji & Savunma",
    # İnşaat, Çimento & GYO
    "ENKAI.IS": "İnşaat & GYO", "EKGYO.IS": "İnşaat & GYO", "ISGYO.IS": "İnşaat & GYO",
    "OYAKC.IS": "İnşaat & GYO", "CIMSA.IS": "İnşaat & GYO", "KONYA.IS": "İnşaat & GYO",
    # Kimya, Cam & Gübre
    "SISE.IS": "Kimya & Cam", "PETKM.IS": "Kimya & Cam", "SASA.IS": "Kimya & Cam",
    "HEKTS.IS": "Kimya & Cam", "GUBRF.IS": "Kimya & Cam", "AKSA.IS": "Kimya & Cam",
    # Sigorta & Sağlık
    "ANHYT.IS": "Sigorta & Sağlık", "TURSG.IS": "Sigorta & Sağlık", "MPARK.IS": "Sigorta & Sağlık",
}


def sektor_bul(sembol: str, piyasa: str = "Hisse") -> str:
    s = sembol.strip().upper()
    if piyasa == "Kripto" or "/" in s:
        return "Kripto"
    if s in SEKTOR_HARITASI:
        return SEKTOR_HARITASI[s]
    if s.endswith(".IS"):
        return "BIST Diğer"
    return "ABD Hisse"


def sektor_dagilimi_hesapla(pozisyonlar: list[dict]) -> dict:
    """Açık pozisyonların sektör dağılımını ve 3+ yoğunlaşma uyarılarını hesaplar."""
    dagilim: dict[str, int] = {}
    for p in pozisyonlar:
        sek = sektor_bul(p["sembol"], p.get("piyasa", "Hisse"))
        dagilim[sek] = dagilim.get(sek, 0) + 1
    uyarilar = [
        f"⚠️ {sek} sektöründe {adet} açık pozisyonun var (tek sektör yoğunlaşma riski)."
        for sek, adet in sorted(dagilim.items(), key=lambda x: -x[1])
        if adet >= 3
    ]
    return {"dagilim": dagilim, "uyarilar": uyarilar}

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
        "DOAS.IS", "BRSAN.IS", "ULKER.IS", "CCOLA.IS", "OYAKC.IS",
        "CIMSA.IS", "ALARK.IS", "GUBRF.IS", "ODAS.IS", "VESTL.IS",
        "VESBE.IS", "OTKAR.IS", "MAVI.IS", "SOKM.IS", "TKFEN.IS",
        "DOHOL.IS", "TSKB.IS", "VAKBN.IS", "HALKB.IS", "ISGYO.IS",
        "AKSEN.IS", "ZOREN.IS", "ENERY.IS", "GESAN.IS", "YEOTK.IS",
        "EUPWR.IS", "SMRTG.IS", "ALFAS.IS", "MIATK.IS", "REEDR.IS",
        "CWENE.IS", "KCAER.IS", "BRYAT.IS", "EGEEN.IS", "KONYA.IS",
        "AGHOL.IS", "ANHYT.IS", "TURSG.IS", "MPARK.IS", "LOGO.IS",
        "AKSA.IS", "BRISA.IS", "GOODY.IS", "TTRAK.IS", "KOZAA.IS",
    ],
    "ABD": [
        "AAPL", "MSFT", "NVDA", "TSLA", "AMZN",
        "GOOGL", "META", "AMD", "NFLX", "PLTR",
    ],
}

kucoin_exchange = ccxt.kucoin()
scheduler = AsyncIOScheduler()
telegram_dinleyici_gorevi: asyncio.Task | None = None


def profil_adi_temizle(profil: str | None) -> str:
    """Profil adını normalize eder."""
    temiz = (profil or VARSAYILAN_PROFIL).strip().lower()
    temiz = "".join(ch for ch in temiz if ch.isalnum() or ch in ("_", "-"))
    return temiz or VARSAYILAN_PROFIL


def kripto_verisi_cek(sembol: str, zaman_dilimi: str = "1h", limit: int = 180) -> pd.DataFrame:
    """ABD sunucu (Render) 451 engeline takılmadan 3 katmanlı kripto mum verisi çeker."""
    temiz = sembol.replace("/", "").upper()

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

    try:
        ohlcv = kucoin_exchange.fetch_ohlcv(sembol, timeframe=zaman_dilimi, limit=limit)
        if ohlcv and len(ohlcv) >= 20:
            return pd.DataFrame(ohlcv, columns=["time", "open", "high", "low", "close", "volume"])
    except Exception as e:
        logger.debug("KuCoin geçici hata (%s): %s", sembol, e)

    baz = sembol.split("/")[0].upper()
    yf_sembol = f"{baz}-USD"
    yf_interval = "1h" if zaman_dilimi == "4h" else zaman_dilimi
    yf_period = "6mo" if yf_interval == "1d" else "2mo"
    df_yf = yf.Ticker(yf_sembol).history(period=yf_period, interval=yf_interval)
    if not df_yf.empty:
        df_yf = df_yf.rename(columns={"Open": "open", "High": "high", "Low": "low", "Close": "close", "Volume": "volume"})
        if zaman_dilimi == "4h" and isinstance(df_yf.index, pd.DatetimeIndex):
            df_yf = (
                df_yf.resample("4h")
                .agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"})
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
        df = df.rename(columns={"Open": "open", "High": "high", "Low": "low", "Close": "close", "Volume": "volume"})
        if isinstance(df.index, pd.DatetimeIndex):
            df = (
                df.resample("4h")
                .agg({"open": "first", "high": "max", "low": "min", "close": "last", "volume": "sum"})
                .dropna(subset=["close"])
            )
        return df

    period = "6mo" if zaman_dilimi == "1d" else "2mo"
    df = ticker.history(period=period, interval=zaman_dilimi)
    if df.empty:
        return df
    return df.rename(columns={"Open": "open", "High": "high", "Low": "low", "Close": "close", "Volume": "volume"})


# --- ÇİFT MODLU VERİTABANI KATMANI (SUPABASE POSTGRESQL + YEREL SQLITE) ---
def postgres_aktif_mi() -> bool:
    return bool(DATABASE_URL and psycopg is not None)


def _sql_uyarla(sql: str, pg: bool) -> str:
    return sql.replace("?", "%s") if pg else sql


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


def _insert_ignore_sql(tablo: str, sutunlar: str, yer_tutucular: str, pg: bool) -> str:
    if pg:
        return f"INSERT INTO {tablo} ({sutunlar}) VALUES ({yer_tutucular}) ON CONFLICT DO NOTHING"
    return f"INSERT OR IGNORE INTO {tablo} ({sutunlar}) VALUES ({yer_tutucular})"


def veritabani_baslat():
    """Çoklu profil destekli tabloları oluşturur ve eski verileri 'genel' profiline aktarır."""
    pg = postgres_aktif_mi()
    id_tipi = "SERIAL PRIMARY KEY" if pg else "INTEGER PRIMARY KEY AUTOINCREMENT"

    ddl_ifadeleri = [
        """
        CREATE TABLE IF NOT EXISTS profiller (
            ad TEXT PRIMARY KEY,
            gorunen_ad TEXT NOT NULL,
            telegram_chat_id TEXT,
            pin TEXT,
            olusturma_zamani TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS profil_semboller (
            profil TEXT NOT NULL,
            sembol TEXT NOT NULL,
            piyasa TEXT NOT NULL,
            eklenme_zamani TEXT NOT NULL,
            PRIMARY KEY (profil, sembol, piyasa)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS profil_pozisyonlar (
            profil TEXT NOT NULL,
            sembol TEXT NOT NULL,
            piyasa TEXT NOT NULL,
            alis_fiyati REAL NOT NULL,
            en_yuksek_fiyat REAL NOT NULL,
            hedef_1 REAL NOT NULL,
            hedef_2 REAL,
            stop_loss REAL NOT NULL,
            iz_suren_yuzde REAL NOT NULL DEFAULT 3.0,
            yatirim_tutari REAL,
            eklenme_zamani TEXT NOT NULL,
            PRIMARY KEY (profil, sembol)
        )
        """,
        f"""
        CREATE TABLE IF NOT EXISTS profil_alarmlari (
            id {id_tipi},
            profil TEXT NOT NULL,
            sembol TEXT NOT NULL,
            piyasa TEXT NOT NULL,
            hedef_fiyat REAL NOT NULL,
            yon TEXT NOT NULL,
            aktif INTEGER NOT NULL DEFAULT 1,
            olusturma_zamani TEXT NOT NULL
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
        CREATE TABLE IF NOT EXISTS kapanan_islemler (
            id {id_tipi},
            profil TEXT NOT NULL,
            sembol TEXT NOT NULL,
            piyasa TEXT NOT NULL,
            alis_fiyati REAL NOT NULL,
            satis_fiyati REAL NOT NULL,
            getiri_yuzde REAL NOT NULL,
            kar_tutari REAL,
            not_metni TEXT,
            kapanis_zamani TEXT NOT NULL
        )
        """,
        f"""
        CREATE TABLE IF NOT EXISTS sanal_islemler (
            id {id_tipi},
            sembol TEXT NOT NULL,
            piyasa TEXT NOT NULL,
            para_birimi TEXT NOT NULL,
            strateji_etiketi TEXT NOT NULL,
            skor INTEGER,
            giris_fiyati REAL NOT NULL,
            adet REAL NOT NULL,
            tutar REAL NOT NULL,
            hedef_1 REAL,
            stop_loss REAL,
            zirve_fiyat REAL NOT NULL,
            durum TEXT NOT NULL DEFAULT 'ACIK',
            cikis_fiyati REAL,
            brut_kar_yuzde REAL,
            net_kar_yuzde REAL,
            net_kar_tutar REAL,
            acilis_zamani TEXT NOT NULL,
            kapanis_zamani TEXT
        )
        """,
    ]

    with db_baglan() as db:
        for ddl in ddl_ifadeleri:
            db.execute(ddl)

        simdi = simdi_tr().strftime("%Y-%m-%d %H:%M:%S")
        db.execute(
            _insert_ignore_sql("profiller", "ad, gorunen_ad, telegram_chat_id, pin, olusturma_zamani", "?, ?, ?, ?, ?", pg),
            (VARSAYILAN_PROFIL, "Genel", TELEGRAM_CHAT_ID or None, None, simdi),
        )

        # profil_semboller boşsa eski semboller tablosundan veya semboller.json'dan aktar
        sayim = (db.fetchone("SELECT COUNT(*) AS adet FROM profil_semboller") or {}).get("adet", 0)
        if sayim == 0:
            kaynak = VARSAYILAN_SEMBOLLER
            if os.path.exists(DOSYA_ADI):
                try:
                    with open(DOSYA_ADI, "r", encoding="utf-8") as f:
                        kaynak = json.load(f)
                except Exception:
                    pass
            sql = _insert_ignore_sql("profil_semboller", "profil, sembol, piyasa, eklenme_zamani", "?, ?, ?, ?", pg)
            for piyasa in ("Kripto", "Hisse"):
                for sembol in kaynak.get(piyasa, []):
                    db.execute(sql, (VARSAYILAN_PROFIL, sembol, piyasa, simdi))


def profil_pin_dogrula(profil: str, gelen_pin: str | None):
    """Profil PIN korumalıysa gelen PIN'i doğrular."""
    p_ad = profil_adi_temizle(profil)
    veritabani_baslat()
    with db_baglan() as db:
        row = db.fetchone("SELECT pin FROM profiller WHERE ad = ?", (p_ad,))
        if row and row.get("pin"):
            if (gelen_pin or "").strip() != str(row["pin"]).strip():
                raise HTTPException(status_code=403, detail="Bu profil PIN korumalı. Lütfen doğru PIN girin.")


def profil_chat_id_bul(profil: str) -> str:
    """Profilin kendi Telegram Chat ID'si varsa onu, yoksa varsayılan TELEGRAM_CHAT_ID'yi döndürür."""
    p_ad = profil_adi_temizle(profil)
    with db_baglan() as db:
        row = db.fetchone("SELECT telegram_chat_id FROM profiller WHERE ad = ?", (p_ad,))
        if row and row.get("telegram_chat_id"):
            return str(row["telegram_chat_id"]).strip()
    return TELEGRAM_CHAT_ID


def chat_id_icin_profil_bul(chat_id: str) -> str | None:
    """Telegram'dan mesaj atan chat_id'ye ait profili bulur (yetkisizse None döner)."""
    veritabani_baslat()
    with db_baglan() as db:
        row = db.fetchone("SELECT ad FROM profiller WHERE telegram_chat_id = ?", (str(chat_id),))
        if row:
            return row["ad"]
    if TELEGRAM_CHAT_ID and str(chat_id) == str(TELEGRAM_CHAT_ID):
        return VARSAYILAN_PROFIL
    return None


def sembolleri_yukle(profil: str = VARSAYILAN_PROFIL) -> dict:
    """Seçili profilin takip listesini döndürür."""
    p_ad = profil_adi_temizle(profil)
    veritabani_baslat()
    sonuc = {"Kripto": [], "Hisse": []}
    with db_baglan() as db:
        for row in db.fetchall(
            "SELECT sembol, piyasa FROM profil_semboller WHERE profil = ? ORDER BY eklenme_zamani ASC, sembol ASC",
            (p_ad,),
        ):
            if row["piyasa"] in sonuc:
                sonuc[row["piyasa"]].append(row["sembol"])
    return sonuc


def pozisyonlari_yukle(profil: str | None = VARSAYILAN_PROFIL) -> list[dict]:
    """Seçili profilin (veya profil=None ise tüm profillerin) pozisyonlarını döndürür."""
    veritabani_baslat()
    with db_baglan() as db:
        if profil is None:
            return db.fetchall("SELECT * FROM profil_pozisyonlar ORDER BY eklenme_zamani DESC")
        p_ad = profil_adi_temizle(profil)
        return db.fetchall(
            "SELECT * FROM profil_pozisyonlar WHERE profil = ? ORDER BY eklenme_zamani DESC", (p_ad,)
        )


def pozisyon_zirve_guncelle(profil: str, sembol: str, yeni_zirve: float):
    """Pozisyonun görülen en yüksek fiyatını veritabanında günceller."""
    p_ad = profil_adi_temizle(profil)
    with db_baglan() as db:
        db.execute(
            "UPDATE profil_pozisyonlar SET en_yuksek_fiyat = ? WHERE profil = ? AND sembol = ?",
            (yeni_zirve, p_ad, sembol),
        )


def alarmlari_yukle(profil: str | None = VARSAYILAN_PROFIL, sadece_aktif: bool = True) -> list[dict]:
    """Seçili profilin (veya tüm profillerin) fiyat alarmlarını döndürür."""
    veritabani_baslat()
    with db_baglan() as db:
        if profil is None:
            sql = "SELECT * FROM profil_alarmlari WHERE aktif = 1 ORDER BY id DESC" if sadece_aktif else "SELECT * FROM profil_alarmlari ORDER BY id DESC LIMIT 50"
            return db.fetchall(sql)
        p_ad = profil_adi_temizle(profil)
        if sadece_aktif:
            return db.fetchall("SELECT * FROM profil_alarmlari WHERE profil = ? AND aktif = 1 ORDER BY id DESC", (p_ad,))
        return db.fetchall("SELECT * FROM profil_alarmlari WHERE profil = ? ORDER BY id DESC LIMIT 50", (p_ad,))


def sinyal_gecmisine_kaydet(veri: dict):
    """GÜÇLÜ AL / GÜÇLÜ SAT sinyallerini aktif kayıt ve 24 saatlik tekilleştirme kilidiyle kaydeder."""
    if veri.get("sinyal") not in BILDIRIM_SINYALLERI:
        return

    veritabani_baslat()
    esik = (simdi_tr() - timedelta(hours=SINYAL_TEKRAR_ENGEL_SAAT)).strftime("%Y-%m-%d %H:%M:%S")
    with db_baglan() as db:
        var_mi = db.fetchone(
            """
            SELECT id FROM sinyal_gecmisi
            WHERE sembol = ? AND sinyal = ? AND (durum = 'ACIK' OR zaman >= ?)
            LIMIT 1
            """,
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

    if veri.get("sinyal") == "GÜÇLÜ AL (DİP)":
        try:
            sanal_kasa_islem_ac(veri)
        except Exception as e:
            logger.warning("Sanal kasa işlem açma hatası (%s): %s", veri.get("sembol"), e)


def acik_sinyalleri_degerlendir(fiyat_haritasi: dict[str, float]):
    """Veritabanındaki ACIK sinyalleri hedef, stop (ATR dahil) ve 72 saatlik zaman kilidiyle günceller."""
    if not fiyat_haritasi:
        return
    veritabani_baslat()
    simdi_dt = simdi_tr()
    simdi = simdi_dt.strftime("%Y-%m-%d %H:%M:%S")

    with db_baglan() as db:
        aciklar = db.fetchall("SELECT * FROM sinyal_gecmisi WHERE durum = 'ACIK'")
        for row in aciklar:
            guncel = fiyat_haritasi.get(row["sembol"])
            if guncel is None or row["giris_fiyati"] <= 0:
                continue

            giris = float(row["giris_fiyati"])
            ham_degisim = round(((guncel - giris) / giris) * 100, 2)
            degisim = ham_degisim
            yeni_durum = None

            if "AL" in row["sinyal"]:
                if row["hedef_1"] and guncel >= float(row["hedef_1"]):
                    yeni_durum = "HEDEF TUTTU"
                elif row["stop_loss"] and guncel <= float(row["stop_loss"]):
                    yeni_durum = "STOP OLDU"
            elif "SAT" in row["sinyal"]:
                # Yeni ATR hedefli SAT kayıtları hedef_1 (aşağı) / stop_loss (yukarı) üzerinden değerlendirilir
                if row["hedef_1"] and row["stop_loss"]:
                    if guncel <= float(row["hedef_1"]):
                        yeni_durum = "DÜŞÜŞ TUTTU"
                        degisim = abs(ham_degisim)
                    elif guncel >= float(row["stop_loss"]):
                        yeni_durum = "TERSTE KALDI"
                        degisim = -abs(ham_degisim)
                else:
                    # Eski NULL SAT kayıtları için dengeli 1:1.25 yedek kuralı
                    if ham_degisim <= -2.5:
                        yeni_durum = "DÜŞÜŞ TUTTU"
                        degisim = abs(ham_degisim)
                    elif ham_degisim >= 2.0:
                        yeni_durum = "TERSTE KALDI"
                        degisim = -abs(ham_degisim)

            # 72 saatlik Zaman Kilidi (Time-Stop): hedef/stop görmeden bekleyen sinyalleri kapat
            if not yeni_durum and row.get("zaman"):
                try:
                    kayit_dt = datetime.strptime(str(row["zaman"])[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TR_TZ)
                    if (simdi_dt - kayit_dt).total_seconds() >= SINYAL_ZAMAN_ASIMI_SAAT * 3600:
                        yeni_durum = "ZAMAN AŞIMI"
                        degisim = -ham_degisim if "SAT" in row["sinyal"] else ham_degisim
                except Exception:
                    pass

            if yeni_durum:
                db.execute(
                    """
                    UPDATE sinyal_gecmisi
                    SET durum = ?, cikis_fiyati = ?, getiri_yuzde = ?, kapanis_zamani = ?
                    WHERE id = ?
                    """,
                    (yeni_durum, guncel, degisim, simdi, row["id"]),
                )

    try:
        sanal_kasa_guncelle(fiyat_haritasi)
    except Exception as e:
        logger.warning("Sanal kasa güncelleme hatası: %s", e)


def _strateji_etiketi_sec(veri: dict) -> str:
    if veri.get("altin_dip"):
        return "🏆 Altın Dip"
    if veri.get("connors_dip"):
        return "⚡ Connors Dip"
    if veri.get("squeeze_durum") == "PATLAMA":
        return "🔥 Sıkışma Patlaması"
    if veri.get("uyumsuzluk") == "POZİTİF":
        return "📈 Pozitif Uyumsuzluk"
    return "📊 Standart Dip"


def _sanal_kasa_bakiye_hesapla(db, para_birimi: str) -> tuple[float, float, int]:
    """İlgili kasa (TRY/USD) için güncel toplam özsermaye, kullanılabilir nakit ve açık pozisyon sayısını döndürür."""
    baslangic = SANAL_KASA_BASLANGIC_TRY if para_birimi == "TRY" else SANAL_KASA_BASLANGIC_USD
    tum = db.fetchall("SELECT durum, tutar, net_kar_tutar FROM sanal_islemler WHERE para_birimi = ?", (para_birimi,))
    gerceklesen_kar = sum(float(r["net_kar_tutar"] or 0.0) for r in tum if r["durum"] != "ACIK")
    aciklar = [r for r in tum if r["durum"] == "ACIK"]
    bagli_tutar = sum(float(r["tutar"] or 0.0) for r in aciklar)
    ozsermaye = max(0.0, baslangic + gerceklesen_kar)
    nakit = max(0.0, ozsermaye - bagli_tutar)
    return ozsermaye, nakit, len(aciklar)


def sanal_kasa_islem_ac(veri: dict):
    """Onaylanan her GÜÇLÜ AL (DİP) sinyalinde komisyonlu otomatik sanal pozisyon açar."""
    if veri.get("sinyal") != "GÜÇLÜ AL (DİP)" or veri.get("haber_uyarisi"):
        return
    fiyat = float(veri.get("fiyat") or 0)
    if fiyat <= 0:
        return

    veritabani_baslat()
    sembol = veri["sembol"]
    para_birimi = "TRY" if sembol.endswith(".IS") else "USD"
    etiket = _strateji_etiketi_sec(veri)
    simdi = veri.get("zaman") or simdi_tr().strftime("%Y-%m-%d %H:%M:%S")

    with db_baglan() as db:
        acik_var = db.fetchone(
            "SELECT id FROM sanal_islemler WHERE sembol = ? AND durum = 'ACIK' LIMIT 1",
            (sembol,),
        )
        if acik_var:
            return

        ozsermaye, nakit, acik_sayi = _sanal_kasa_bakiye_hesapla(db, para_birimi)
        if acik_sayi >= SANAL_KASA_MAKS_POZISYON:
            return

        islem_tutari = round(min(nakit, ozsermaye / SANAL_KASA_MAKS_POZISYON), 2)
        if islem_tutari <= 0:
            return
        net_alis_tutari = islem_tutari * (1.0 - SANAL_KASA_KOMISYON_TEK_YON)
        adet = round(net_alis_tutari / fiyat, 6)

        db.execute(
            """
            INSERT INTO sanal_islemler
            (sembol, piyasa, para_birimi, strateji_etiketi, skor, giris_fiyati, adet, tutar,
             hedef_1, stop_loss, zirve_fiyat, durum, acilis_zamani)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ACIK', ?)
            """,
            (
                sembol,
                veri.get("piyasa", "Hisse"),
                para_birimi,
                etiket,
                veri.get("skor"),
                fiyat,
                adet,
                islem_tutari,
                veri.get("hedef_fiyat"),
                veri.get("stop_loss"),
                fiyat,
                simdi,
            ),
        )


def sanal_kasa_guncelle(fiyat_haritasi: dict[str, float]):
    """Açık sanal işlemleri hedef, stop, iz süren stop (%3.5 kâr sonrası %2 geri çekilme) ve 72s zaman kilidiyle günceller."""
    if not fiyat_haritasi:
        return
    veritabani_baslat()
    simdi_dt = simdi_tr()
    simdi = simdi_dt.strftime("%Y-%m-%d %H:%M:%S")

    with db_baglan() as db:
        aciklar = db.fetchall("SELECT * FROM sanal_islemler WHERE durum = 'ACIK'")
        for row in aciklar:
            guncel = fiyat_haritasi.get(row["sembol"])
            if guncel is None or float(row["giris_fiyati"] or 0) <= 0:
                continue

            giris = float(row["giris_fiyati"])
            zirve = max(float(row["zirve_fiyat"] or giris), float(guncel))
            if zirve > float(row["zirve_fiyat"] or 0):
                db.execute("UPDATE sanal_islemler SET zirve_fiyat = ? WHERE id = ?", (zirve, row["id"]))

            zirve_kar_yuzde = ((zirve - giris) / giris) * 100.0
            iz_suren_seviye = max(giris * 1.005, zirve * 0.98) if zirve_kar_yuzde >= 3.5 else None

            yeni_durum = None
            if row["hedef_1"] and guncel >= float(row["hedef_1"]):
                yeni_durum = "HEDEF TUTTU"
            elif iz_suren_seviye is not None and guncel <= iz_suren_seviye:
                yeni_durum = "İZ SÜREN STOP"
            elif row["stop_loss"] and guncel <= float(row["stop_loss"]):
                yeni_durum = "STOP OLDU"
            elif row.get("acilis_zamani"):
                try:
                    acilis_dt = datetime.strptime(str(row["acilis_zamani"])[:19], "%Y-%m-%d %H:%M:%S").replace(tzinfo=TR_TZ)
                    if (simdi_dt - acilis_dt).total_seconds() >= SINYAL_ZAMAN_ASIMI_SAAT * 3600:
                        yeni_durum = "ZAMAN AŞIMI"
                except Exception:
                    pass

            if yeni_durum:
                tutar = float(row["tutar"])
                adet = float(row["adet"])
                brut_yuzde = round(((guncel - giris) / giris) * 100.0, 2)
                cikis_net_tutar = (adet * guncel) * (1.0 - SANAL_KASA_KOMISYON_TEK_YON)
                net_kar_tutar = round(cikis_net_tutar - tutar, 2)
                net_kar_yuzde = round((net_kar_tutar / tutar) * 100.0, 2) if tutar > 0 else 0.0
                db.execute(
                    """
                    UPDATE sanal_islemler
                    SET durum = ?, cikis_fiyati = ?, brut_kar_yuzde = ?, net_kar_yuzde = ?,
                        net_kar_tutar = ?, kapanis_zamani = ?
                    WHERE id = ?
                    """,
                    (yeni_durum, guncel, brut_yuzde, net_kar_yuzde, net_kar_tutar, simdi, row["id"]),
                )


def sanal_kasa_ozeti(limit: int = 50) -> dict:
    """BIST (TRY) ve Kripto/ABD (USD) sanal kasalarının komisyon sonrası özetini ve strateji kırılımını döndürür."""
    veritabani_baslat()
    with db_baglan() as db:
        tum = db.fetchall("SELECT * FROM sanal_islemler ORDER BY id DESC")

    def kasa_hesapla(para_birimi: str, baslangic: float) -> dict:
        alt = [r for r in tum if r["para_birimi"] == para_birimi]
        acik = [r for r in alt if r["durum"] == "ACIK"]
        kapali = [r for r in alt if r["durum"] != "ACIK"]
        kazanan = [r for r in kapali if float(r["net_kar_tutar"] or 0) > 0]
        toplam_kar = round(sum(float(r["net_kar_tutar"] or 0) for r in kapali), 2)
        brut_kazanc = sum(float(r["net_kar_tutar"] or 0) for r in kapali if float(r["net_kar_tutar"] or 0) > 0)
        brut_kayip = abs(sum(float(r["net_kar_tutar"] or 0) for r in kapali if float(r["net_kar_tutar"] or 0) < 0))
        net_kf = round(brut_kazanc / brut_kayip, 2) if brut_kayip > 0 else (None if brut_kazanc == 0 else 9.99)
        bakiye = round(baslangic + toplam_kar, 2)
        return {
            "para_birimi": "₺" if para_birimi == "TRY" else "$",
            "baslangic": baslangic,
            "guncel_bakiye": bakiye,
            "net_kar_tutar": toplam_kar,
            "net_kar_yuzde": round((toplam_kar / baslangic) * 100.0, 2) if baslangic > 0 else 0.0,
            "acik_adet": len(acik),
            "kapali_adet": len(kapali),
            "basari_orani": round((len(kazanan) / len(kapali)) * 100) if kapali else None,
            "net_kar_faktoru": net_kf,
        }

    # Strateji etiketi bazlı karne
    gruplar: dict[str, list[dict]] = {}
    for r in tum:
        if r["durum"] != "ACIK":
            gruplar.setdefault(r["strateji_etiketi"], []).append(r)
    strateji_kirilimi = []
    for etiket, liste in gruplar.items():
        w = sum(1 for x in liste if float(x["net_kar_yuzde"] or 0) > 0)
        ort = round(sum(float(x["net_kar_yuzde"] or 0) for x in liste) / len(liste), 2)
        strateji_kirilimi.append({
            "etiket": etiket,
            "adet": len(liste),
            "basari_orani": round((w / len(liste)) * 100),
            "ort_net_getiri": ort,
        })
    strateji_kirilimi.sort(key=lambda x: x["ort_net_getiri"], reverse=True)

    return {
        "komisyon_gidis_donus_yuzde": round(SANAL_KASA_KOMISYON_TEK_YON * 200, 2),
        "bist": kasa_hesapla("TRY", SANAL_KASA_BASLANGIC_TRY),
        "usd": kasa_hesapla("USD", SANAL_KASA_BASLANGIC_USD),
        "strateji_kirilimi": strateji_kirilimi,
        "veriler": tum[:limit],
    }


def sinyal_gecmisi_ozeti(limit: int = 50) -> dict:
    """Kayıtlı sinyal geçmişini ve genel performans özetini döndürür."""
    veritabani_baslat()
    with db_baglan() as db:
        veriler = db.fetchall("SELECT * FROM sinyal_gecmisi ORDER BY id DESC LIMIT ?", (limit,))
        tum = db.fetchall("SELECT durum, getiri_yuzde FROM sinyal_gecmisi")

        toplam = len(tum)
        basarili = sum(1 for r in tum if r["durum"] in ("HEDEF TUTTU", "DÜŞÜŞ TUTTU"))
        basarisiz = sum(1 for r in tum if r["durum"] in ("STOP OLDU", "TERSTE KALDI"))
        zaman_asimi = sum(1 for r in tum if r["durum"] == "ZAMAN AŞIMI")
        acik = sum(1 for r in tum if r["durum"] == "ACIK")
        kapali = basarili + basarisiz
        getiriler = [float(r["getiri_yuzde"]) for r in tum if r["getiri_yuzde"] is not None]

    return {
        "ozet": {
            "toplam": toplam,
            "basarili": basarili,
            "basarisiz": basarisiz,
            "zaman_asimi": zaman_asimi,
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


# --- PYDANTIC MODELLERİ ---
class ProfilIstek(BaseModel):
    ad: str
    telegram_chat_id: str | None = None
    pin: str | None = None


class SembolIstek(BaseModel):
    sembol: str
    piyasa: str  # "Kripto" veya "Hisse"
    profil: str = VARSAYILAN_PROFIL


class PozisyonIstek(BaseModel):
    sembol: str
    piyasa: str
    alis_fiyati: float
    hedef_1: float
    hedef_2: float | None = None
    stop_loss: float
    iz_suren_yuzde: float = 3.0
    yatirim_tutari: float | None = None
    profil: str = VARSAYILAN_PROFIL


class PozisyonEkAlimIstek(BaseModel):
    sembol: str
    ek_fiyat: float
    ek_tutar: float | None = None
    hedef_1: float | None = None
    hedef_2: float | None = None
    stop_loss: float | None = None
    profil: str = VARSAYILAN_PROFIL


class FiyatAlarmIstek(BaseModel):
    sembol: str
    piyasa: str
    hedef_fiyat: float
    yon: str  # "USTUNDE" veya "ALTINDA"
    profil: str = VARSAYILAN_PROFIL


# --- TEKNİK ANALİZ VE SİNYAL MOTORU ---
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

    # Connors RSI(2) — Ana yükseliş trendinde hızlı panik dip tespiti
    gain2 = delta.clip(lower=0).ewm(alpha=1 / 2, adjust=False).mean()
    loss2 = (-delta.clip(upper=0)).ewm(alpha=1 / 2, adjust=False).mean()
    rs2 = gain2 / loss2.replace(0, float("nan"))
    df["rsi2"] = (100 - (100 / (1 + rs2))).where(loss2 != 0, 100.0)

    # TTM Squeeze (Bollinger 20,2 vs Keltner 20, 1.5*ATR) + Momentum
    df["kc_mid"] = df["close"].ewm(span=20, adjust=False).mean()
    df["kc_upper"] = df["kc_mid"] + (df["atr"] * 1.5)
    df["kc_lower"] = df["kc_mid"] - (df["atr"] * 1.5)
    df["squeeze_on"] = (df["bb_upper"] < df["kc_upper"]) & (df["bb_lower"] > df["kc_lower"])
    donchian_mid = (high.rolling(window=20).max() + low.rolling(window=20).min()) / 2.0
    df["sqz_mom"] = df["close"] - ((donchian_mid + df["sma20"]) / 2.0)

    # Hacim oranı, 20-mumluk VWAP (Kurumsal Adil Değer) ve MFI(14) (Para Akışı)
    tp = (high + low + df["close"]) / 3.0
    if "volume" in df.columns and df["volume"].notna().any() and (df["volume"].fillna(0) > 0).any():
        vol = df["volume"].fillna(0.0)
        vol_sma = vol.rolling(window=20).mean().replace(0, float("nan"))
        df["vol_ratio"] = vol / vol_sma
        df["vwap20"] = (tp * vol).rolling(window=20).sum() / vol.rolling(window=20).sum().replace(0, float("nan"))
        raw_mf = tp * vol
        pos_mf = raw_mf.where(tp > tp.shift(1), 0.0).rolling(window=14).sum()
        neg_mf = raw_mf.where(tp < tp.shift(1), 0.0).rolling(window=14).sum()
        mfi_ratio = pos_mf / neg_mf.replace(0, float("nan"))
        df["mfi"] = (100 - (100 / (1 + mfi_ratio))).where(neg_mf != 0, 100.0)
    else:
        df["vol_ratio"] = 1.0
        df["vwap20"] = df["sma20"]
        df["mfi"] = 50.0

    return df


def uyumsuzluk_tespit_et(df: pd.DataFrame) -> str | None:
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
    if len(df) < 45:
        return {"sinyal_sayisi": 0, "basarili": 0, "basari_orani": None, "ort_getiri": None}
    high_col = df["high"] if "high" in df.columns else df["close"]
    low_col = df["low"] if "low" in df.columns else df["close"]
    sinyal_sayisi, basarili, getiriler, son_giris_idx = 0, 0, [], -10
    for i in range(20, len(df) - 12):
        if i - son_giris_idx < 8:
            continue
        rsi_val, atr_val = df["rsi"].iloc[i], df["atr"].iloc[i]
        giris = float(df["close"].iloc[i])
        if pd.isna(rsi_val) or pd.isna(atr_val) or giris <= 0:
            continue
        acilis = float(df["open"].iloc[i]) if "open" in df.columns else giris
        yesil_donus = giris > acilis
        if rsi_val <= 38 and yesil_donus:
            sinyal_sayisi += 1
            son_giris_idx = i
            son_10_dip = float(low_col.iloc[max(0, i - 9):i + 1].min())
            atr_stop = giris - max(giris * 0.025, min(float(atr_val) * 2.0, giris * 0.10))
            stop = max(giris * 0.88, min(atr_stop, son_10_dip * 0.992))
            hedef = max(giris + max(giris * 0.03, float(atr_val) * 2.2), giris + (giris - stop) * 1.5)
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


def adx_ve_supertrend_hesapla(df: pd.DataFrame) -> dict:
    """ADX (14) ile piyasa rejimini (TREND/YATAY) ve SuperTrend (10, 3) yönünü hesaplar."""
    high = df["high"] if "high" in df.columns else df["close"]
    low = df["low"] if "low" in df.columns else df["close"]
    close = df["close"]

    # ADX (14)
    up_move = high.diff()
    down_move = -low.diff()
    plus_dm = up_move.where((up_move > down_move) & (up_move > 0), 0.0)
    minus_dm = down_move.where((down_move > up_move) & (down_move > 0), 0.0)

    atr = df["atr"].replace(0, float("nan"))
    plus_di = 100 * (plus_dm.ewm(alpha=1 / 14, adjust=False).mean() / atr)
    minus_di = 100 * (minus_dm.ewm(alpha=1 / 14, adjust=False).mean() / atr)
    dx = (100 * (plus_di - minus_di).abs() / (plus_di + minus_di).replace(0, float("nan"))).fillna(0.0)
    adx_serisi = dx.ewm(alpha=1 / 14, adjust=False).mean()
    adx = round(float(adx_serisi.iloc[-1]), 1) if not pd.isna(adx_serisi.iloc[-1]) else 20.0

    # SuperTrend (10, 3)
    hl2 = (high + low) / 2.0
    atr10 = df["atr"].fillna(close * 0.02)
    upper_basic = hl2 + 3.0 * atr10
    lower_basic = hl2 - 3.0 * atr10

    n = len(df)
    upper = upper_basic.to_list()
    lower = lower_basic.to_list()
    closes = close.to_list()
    yonler = [1] * n  # 1 = AL, -1 = SAT

    for i in range(1, n):
        if upper[i] < upper[i - 1] or closes[i - 1] > upper[i - 1]:
            pass
        else:
            upper[i] = upper[i - 1]

        if lower[i] > lower[i - 1] or closes[i - 1] < lower[i - 1]:
            pass
        else:
            lower[i] = lower[i - 1]

        if yonler[i - 1] == 1:
            yonler[i] = -1 if closes[i] < lower[i] else 1
        else:
            yonler[i] = 1 if closes[i] > upper[i] else -1

    supertrend_yon = "AL" if yonler[-1] == 1 else "SAT"
    yeni_donus = (len(yonler) >= 3) and (yonler[-1] != yonler[-2] or yonler[-1] != yonler[-3])

    return {
        "adx": adx,
        "rejim": "TREND" if adx >= 25 else "YATAY",
        "supertrend_yon": supertrend_yon,
        "supertrend_donus": yeni_donus,
    }


def destek_direnc_bul(df: pd.DataFrame, ham_fiyat: float, basamak: int) -> dict:
    """Son 80 mumdaki yerel dip/tepe (pivot) noktalarından en yakın destek ve direnci bulur."""
    pencere = df.tail(80)
    highs = (pencere["high"] if "high" in pencere.columns else pencere["close"]).to_list()
    lows = (pencere["low"] if "low" in pencere.columns else pencere["close"]).to_list()

    destekler, direncler = [], []
    for i in range(3, len(lows) - 3):
        if lows[i] == min(lows[i - 3 : i + 4]) and lows[i] <= ham_fiyat * 1.005:
            destekler.append(float(lows[i]))
        if highs[i] == max(highs[i - 3 : i + 4]) and highs[i] >= ham_fiyat * 0.995:
            direncler.append(float(highs[i]))

    en_yakin_destek = round(max(destekler), basamak) if destekler else None
    en_yakin_direnc = round(min(direncler), basamak) if direncler else None
    destege_yakin = bool(en_yakin_destek and ((ham_fiyat - en_yakin_destek) / ham_fiyat) <= 0.025)
    dirence_yakin = bool(en_yakin_direnc and ((en_yakin_direnc - ham_fiyat) / ham_fiyat) <= 0.02)

    return {
        "destek": en_yakin_destek,
        "direnc": en_yakin_direnc,
        "destege_yakin": destege_yakin,
        "dirence_yakin": dirence_yakin,
    }


def mum_formasyonu_bul(df: pd.DataFrame, rsi: float) -> str | None:
    """Son 2 mumda Çekiç, Yutan Boğa, Kayan Yıldız veya Yutan Ayı formasyonu arar."""
    if len(df) < 3 or "open" not in df.columns:
        return None
    onceki = df.iloc[-2]
    son = df.iloc[-1]

    o1, c1 = float(onceki["open"]), float(onceki["close"])
    o2, c2 = float(son["open"]), float(son["close"])
    h2 = float(son["high"]) if "high" in df.columns else max(o2, c2)
    l2 = float(son["low"]) if "low" in df.columns else min(o2, c2)

    govde = abs(c2 - o2)
    toplam_aralik = h2 - l2
    if toplam_aralik <= 0:
        return None

    ust_fitil = h2 - max(o2, c2)
    alt_fitil = min(o2, c2) - l2
    min_govde = max(govde, toplam_aralik * 0.1)

    # Yutan Boğa (Bullish Engulfing)
    if c1 < o1 and c2 > o2 and o2 <= c1 * 1.002 and c2 >= o1 * 0.998 and rsi <= 52:
        return "YUTAN BOĞA"
    # Çekiç (Hammer)
    if alt_fitil >= 2.0 * min_govde and ust_fitil <= 0.7 * min_govde and rsi <= 48:
        return "ÇEKİÇ (DİP)"
    # Yutan Ayı (Bearish Engulfing)
    if c1 > o1 and c2 < o2 and o2 >= c1 * 0.998 and c2 <= o1 * 1.002 and rsi >= 55:
        return "YUTAN AYI"
    # Kayan Yıldız (Shooting Star)
    if ust_fitil >= 2.0 * min_govde and alt_fitil <= 0.7 * min_govde and rsi >= 58:
        return "KAYAN YILDIZ"

    return None


def gercek_gunluk_degisim_hesapla(df: pd.DataFrame) -> float:
    """1h/15m mumlarda bile bir önceki günün gerçek kapanışına göre günlük % değişimi hesaplar."""
    if df is None or len(df) < 2:
        return 0.0
    son_fiyat = float(df["close"].iloc[-1])
    try:
        if isinstance(df.index, pd.DatetimeIndex):
            tarihler = df.index.date
            son_gun = tarihler[-1]
            onceki_gunler = df[tarihler < son_gun]
            if not onceki_gunler.empty:
                onceki_kapanis = float(onceki_gunler["close"].iloc[-1])
                if onceki_kapanis > 0:
                    return round(((son_fiyat - onceki_kapanis) / onceki_kapanis) * 100, 2)
        elif "time" in df.columns:
            zamanlar = pd.to_datetime(df["time"], unit="ms", utc=True).dt.date
            son_gun = zamanlar.iloc[-1]
            onceki_gunler = df[zamanlar < son_gun]
            if not onceki_gunler.empty:
                onceki_kapanis = float(onceki_gunler["close"].iloc[-1])
                if onceki_kapanis > 0:
                    return round(((son_fiyat - onceki_kapanis) / onceki_kapanis) * 100, 2)
    except Exception:
        pass
    onceki = float(df["close"].iloc[-2])
    return round(((son_fiyat - onceki) / onceki) * 100, 2) if onceki > 0 else 0.0


def benchmark_10_mum_getiri(piyasa: str, sembol: str, zaman_dilimi: str = "1h") -> float | None:
    """BIST hisseleri için XU100.IS, altcoinler için BTC/USDT son 10 mum getirisini 5 dk önbellekli döndürür."""
    if piyasa == "Kripto":
        if sembol == "BTC/USDT":
            return None
        hedef_bm = "BTC/USDT"
    elif sembol.endswith(".IS"):
        hedef_bm = "XU100.IS"
    else:
        return None

    key = (hedef_bm, zaman_dilimi)
    simdi_ts = time.time()
    if key in BENCHMARK_CACHE and (simdi_ts - BENCHMARK_CACHE[key][0]) < 300:
        return BENCHMARK_CACHE[key][1]

    try:
        df_bm = kripto_verisi_cek("BTC/USDT", zaman_dilimi=zaman_dilimi, limit=25) if hedef_bm == "BTC/USDT" else hisse_verisi_cek("XU100.IS", zaman_dilimi=zaman_dilimi)
        if df_bm is not None and len(df_bm) >= 11:
            son_c = float(df_bm["close"].iloc[-1])
            on_once = float(df_bm["close"].iloc[-11])
            if on_once > 0:
                deg = round(((son_c - on_once) / on_once) * 100, 2)
                BENCHMARK_CACHE[key] = (simdi_ts, deg)
                return deg
    except Exception:
        pass
    return None


def sinyal_uret(sembol: str, piyasa: str, df: pd.DataFrame, benchmark_degisim: float | None = None) -> dict:
    if df is None or len(df) < 20:
        raise ValueError("İndikatör hesaplamak için yeterli mum verisi yok (en az 20 mum gerekli).")
    df = indikatorleri_hesapla(df.copy())
    son, onceki = df.iloc[-1], df.iloc[-2]
    if pd.isna(son["rsi"]) or pd.isna(son["bb_lower"]) or pd.isna(son["bb_upper"]):
        raise ValueError("İndikatör değerleri hesaplanamadı (eksik veri).")

    ham_fiyat = float(son["close"])
    basamak = 4 if ham_fiyat < 10 else 2
    fiyat = round(ham_fiyat, basamak)
    rsi = round(float(son["rsi"]), 2)
    bb_alt, bb_orta, bb_ust = float(son["bb_lower"]), float(son["sma20"]), float(son["bb_upper"])
    atr = float(son["atr"]) if not pd.isna(son["atr"]) and float(son["atr"]) > 0 else ham_fiyat * 0.02
    macd_hist = float(son["macd_hist"])
    onceki_hist = float(onceki["macd_hist"]) if not pd.isna(onceki["macd_hist"]) else macd_hist
    vol_ratio = float(son["vol_ratio"]) if not pd.isna(son["vol_ratio"]) else 1.0

    uyumsuzluk = uyumsuzluk_tespit_et(df)
    mtf = ust_zaman_dilimi_analizi(df)
    backtest = mini_backtest_hesapla(df)
    trend_motor = adx_ve_supertrend_hesapla(df)
    sr = destek_direnc_bul(df, ham_fiyat, basamak)
    mum_formasyon = mum_formasyonu_bul(df, rsi)

    skor, nedenler = 50, []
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
    elif vol_ratio < 0.65 and rsi <= 45:
        skor -= 8
        nedenler.append(f"⚠️ Düşük hacimli zayıf tepki ({vol_ratio:.2f}x)")

    # Üst fitil satış baskısı (sahte yükseliş / boğa tuzağı engeli)
    son_open_f = float(son["open"]) if "open" in df.columns and pd.notna(son["open"]) else ham_fiyat
    son_high_f = float(son["high"]) if "high" in df.columns and pd.notna(son["high"]) else ham_fiyat
    son_low_f = float(son["low"]) if "low" in df.columns and pd.notna(son["low"]) else ham_fiyat
    mum_aralik = son_high_f - son_low_f
    ust_fitil_orani = (son_high_f - max(son_open_f, ham_fiyat)) / mum_aralik if mum_aralik > 0 else 0.0
    ust_fitil_baskisi = ust_fitil_orani > 0.55
    if ust_fitil_baskisi and rsi <= 50:
        skor -= 7
        nedenler.append("⚠️ Üst fitilde sert satış baskısı (boğa tuzağı riski)")

    # Destek / Direnç katkısı
    if sr["destege_yakin"] and rsi <= 50:
        skor += 10
        nedenler.append(f"Güçlü destek bölgesinde ({sr['destek']})")
    elif sr["dirence_yakin"] and rsi >= 55:
        skor -= 8
        nedenler.append(f"Direnç seviyesine yakın ({sr['direnc']})")

    # Direnç tavanı (yükseliş alanı) kontrolü: direnç %2'den yakınsa alım kâr alanı daralır
    direnc_duvari = False
    if sr["direnc"] and sr["direnc"] > ham_fiyat and ham_fiyat > 0:
        direnc_bosluk = round(((sr["direnc"] - ham_fiyat) / ham_fiyat) * 100, 2)
        if direnc_bosluk < 2.0:
            direnc_duvari = True
            skor -= 8
            nedenler.append(f"🧱 Direnç çok yakın (+%{direnc_bosluk}) — kâr alanı dar")

    # ADX + SuperTrend rejime uyarlanan katkı
    if trend_motor["supertrend_yon"] == "AL" and trend_motor["supertrend_donus"]:
        skor += 12
        nedenler.append(f"SuperTrend AL dönüşü (ADX {trend_motor['adx']})")
    elif trend_motor["supertrend_yon"] == "AL" and trend_motor["rejim"] == "TREND":
        skor += 6
        nedenler.append(f"Güçlü yükseliş trendi (SuperTrend AL, ADX {trend_motor['adx']})")
    elif trend_motor["supertrend_yon"] == "SAT" and trend_motor["adx"] >= 30:
        skor -= 8
        nedenler.append(f"Güçlü düşüş trendi baskısı (SuperTrend SAT, ADX {trend_motor['adx']})")
    elif trend_motor["supertrend_yon"] == "SAT":
        skor -= 5
        nedenler.append("SuperTrend SAT bölgesinde (temkinli)")

    ema200_val = son.get("ema200")
    if ema200_val is not None and not pd.isna(ema200_val) and ham_fiyat < float(ema200_val):
        skor -= 4

    # Mum formasyonu (Price Action) onayı
    if mum_formasyon in ("YUTAN BOĞA", "ÇEKİÇ (DİP)"):
        skor += 10
        nedenler.append(f"Mum onayı: {mum_formasyon}")
    elif mum_formasyon in ("YUTAN AYI", "KAYAN YILDIZ"):
        skor -= 10
        nedenler.append(f"Tepe mum uyarısı: {mum_formasyon}")

    # Göreceli Güç (Lider Kâğıt Avcısı: Hisse/XU100 veya Altcoin/BTC)
    goreceli_guc = None
    lider_kagit = False
    if benchmark_degisim is not None and len(df) >= 11:
        on_once = float(df["close"].iloc[-11])
        if on_once > 0:
            kagit_10 = ((ham_fiyat - on_once) / on_once) * 100
            goreceli_guc = round(kagit_10 - benchmark_degisim, 2)
            if goreceli_guc >= 3.0:
                lider_kagit = True
                skor += 8
                nedenler.append(f"🚀 Endeksten +%{goreceli_guc} daha güçlü (Lider)")

    # Connors RSI(2) Panik Dibi (EMA200 üstü ana trendde sert kısa vadeli geri çekilme)
    rsi2 = round(float(son["rsi2"]), 1) if "rsi2" in df.columns and pd.notna(son["rsi2"]) else 50.0
    ema200_ustu = bool(ema200_val is not None and not pd.isna(ema200_val) and ham_fiyat >= float(ema200_val))
    connors_dip = bool(ema200_ustu and rsi2 <= 10.0)
    if connors_dip:
        skor += 10
        nedenler.append(f"⚡ Connors RSI(2)={rsi2} Panik Dibi (EMA200 üstü)")

    # TTM Squeeze (Bollinger + Keltner Sıkışma Patlaması)
    son_squeeze = bool(son["squeeze_on"]) if "squeeze_on" in df.columns and pd.notna(son["squeeze_on"]) else False
    onceki_squeeze = bool(df["squeeze_on"].iloc[-4:-1].any()) if "squeeze_on" in df.columns and len(df) >= 5 else False
    sqz_mom = float(son["sqz_mom"]) if "sqz_mom" in df.columns and pd.notna(son["sqz_mom"]) else 0.0
    onceki_sqz_mom = float(onceki["sqz_mom"]) if "sqz_mom" in df.columns and pd.notna(onceki["sqz_mom"]) else 0.0
    squeeze_patlama = bool((not son_squeeze) and onceki_squeeze and sqz_mom > 0 and sqz_mom > onceki_sqz_mom)
    squeeze_durum = "PATLAMA" if squeeze_patlama else ("SIKIŞMA" if son_squeeze else None)
    if squeeze_patlama:
        skor += 12
        nedenler.append("🔥 TTM Squeeze Yukarı Patlama (Sıkışma Kırıldı)")
    elif son_squeeze and sqz_mom > onceki_sqz_mom:
        skor += 4
        nedenler.append("⏳ Bollinger-Keltner Sıkışması (Patlama Hazırlığı)")

    # VWAP (20) Kurumsal Maliyet + MFI (14) Para Akışı
    vwap20 = round(float(son["vwap20"]), basamak) if "vwap20" in df.columns and pd.notna(son["vwap20"]) else None
    mfi = round(float(son["mfi"]), 1) if "mfi" in df.columns and pd.notna(son["mfi"]) else 50.0
    vwap_fark = round(((ham_fiyat - vwap20) / vwap20) * 100, 2) if vwap20 and vwap20 > 0 else None
    if vwap20 and ham_fiyat <= vwap20 * 0.985 and mfi <= 35:
        skor += 8
        nedenler.append(f"💧 VWAP altı ucuz (%{vwap_fark}) & MFI {mfi} (Para Akışı Dip)")
    elif mfi <= 25:
        skor += 5
        nedenler.append(f"💧 MFI {mfi} (Aşırı satım para akışı)")
    elif mfi >= 80:
        skor -= 6
        nedenler.append(f"💧 MFI {mfi} (Aşırı alım / kâr realizasyonu riski)")

    # Öz-öğrenen canlı veritabanı karnesi (kapanan gerçek sinyallerden otomatik geri besleme)
    canli_etki = sembol_canli_karne_etkisi(sembol)
    skor += canli_etki["puan"]
    if canli_etki["neden"]:
        nedenler.append(canli_etki["neden"])

    skor = max(0, min(100, int(round(skor))))

    # Akıllı Stop-Loss: Son 10 mum dip fitili (Swing Low) + 2.0 ATR nefes payı
    low_serisi = df["low"] if "low" in df.columns else df["close"]
    son_10_dip = float(low_serisi.tail(10).min())
    atr_stop = ham_fiyat - max(ham_fiyat * 0.025, min(atr * 2.0, ham_fiyat * 0.12))
    swing_stop = son_10_dip * 0.992
    dinamik_stop = max(ham_fiyat * 0.88, min(atr_stop, swing_stop))
    if sr["destek"] and sr["destek"] < ham_fiyat and (ham_fiyat - sr["destek"]) / ham_fiyat <= 0.08:
        dinamik_stop = max(ham_fiyat * 0.88, min(dinamik_stop, sr["destek"] * 0.988))

    min_rr_hedef = ham_fiyat + (ham_fiyat - dinamik_stop) * 1.5
    dinamik_hedef_1 = max(ham_fiyat + max(ham_fiyat * 0.03, atr * 2.2), bb_orta, min_rr_hedef)
    if sr["direnc"] and sr["direnc"] >= min_rr_hedef:
        dinamik_hedef_1 = sr["direnc"]
    dinamik_hedef_2 = max(dinamik_hedef_1 + max(ham_fiyat * 0.025, atr * 1.8), bb_ust)

    # Dönüş Onayı ("Düşerken değil, dönünce al") ve Düşük Karne (<%40) filtresi
    son_acilis = float(son["open"]) if "open" in df.columns and pd.notna(son["open"]) else ham_fiyat
    onceki_kapanis = float(onceki["close"]) if pd.notna(onceki["close"]) else ham_fiyat
    son_yesil_mum = (ham_fiyat > son_acilis) and (not ust_fitil_baskisi) and (ham_fiyat >= onceki_kapanis or macd_hist > onceki_hist)
    donus_onayi = bool(
        son_yesil_mum
        or uyumsuzluk == "POZİTİF"
        or mum_formasyon in ("YUTAN BOĞA", "ÇEKİÇ (DİP)")
        or trend_motor["supertrend_yon"] == "AL"
        or squeeze_patlama
    )
    zayif_karne = bool((backtest.get("sinyal_sayisi", 0) >= 5 and (backtest.get("basari_orani") or 0) < 40) or canli_etki["engel"])

    # SAT (Tepe) için ATR + Swing High tabanlı 1:1.5 R/R hedef ve stop
    high_serisi = df["high"] if "high" in df.columns else df["close"]
    son_10_tepe = float(high_serisi.tail(10).max())
    sat_atr_stop = ham_fiyat + max(ham_fiyat * 0.02, min(atr * 1.8, ham_fiyat * 0.08))
    sat_swing_stop = son_10_tepe * 1.008
    sat_dinamik_stop = min(ham_fiyat * 1.08, max(sat_atr_stop, sat_swing_stop))
    sat_risk = max(sat_dinamik_stop - ham_fiyat, ham_fiyat * 0.02)
    sat_dinamik_hedef_1 = max(ham_fiyat * 0.70, ham_fiyat - max(sat_risk * 1.5, atr * 2.5))
    sat_dinamik_hedef_2 = max(ham_fiyat * 0.65, sat_dinamik_hedef_1 - max(ham_fiyat * 0.02, atr * 1.5))

    # GÜÇLÜ AL için canlı veri kalibrasyonu: Skor >= 90 ve sert RSI <= 38 sınırı
    if (rsi <= 28 and ham_fiyat <= bb_alt * 1.01 and skor >= 82) or (skor >= 90 and rsi <= 38):
        if mtf["dusen_bicak"] and uyumsuzluk != "POZİTİF":
            sinyal = "AL BÖLGESİ"
        elif zayif_karne:
            sinyal = "AL BÖLGESİ"
            nedenler.append(f"⚠️ Geçmiş karne zayıf (%{backtest['basari_orani']}) — izleme modunda")
        elif direnc_duvari:
            sinyal = "AL BÖLGESİ"
        elif not donus_onayi:
            sinyal = "AL BÖLGESİ"
            nedenler.append("⏳ Yeşil dönüş mumu bekleniyor (erken giriş engeli)")
        else:
            sinyal = "GÜÇLÜ AL (DİP)"
        hedef, hedef_2, stop_loss = round(dinamik_hedef_1, basamak), round(dinamik_hedef_2, basamak), round(dinamik_stop, basamak)
    elif rsi <= 35 or (skor >= 75 and rsi <= 45):
        sinyal = "AL BÖLGESİ"
        hedef, hedef_2, stop_loss = round(dinamik_hedef_1, basamak), round(dinamik_hedef_2, basamak), round(dinamik_stop, basamak)
    elif rsi >= 70 and ham_fiyat >= bb_ust * 0.99:
        sinyal = "GÜÇLÜ SAT (TEPE)"
        hedef, hedef_2, stop_loss = round(sat_dinamik_hedef_1, basamak), round(sat_dinamik_hedef_2, basamak), round(sat_dinamik_stop, basamak)
    elif rsi >= 65 or (uyumsuzluk == "NEGATİF" and rsi >= 58):
        sinyal = "SAT BÖLGESİ"
        hedef, hedef_2, stop_loss = round(sat_dinamik_hedef_1, basamak), round(sat_dinamik_hedef_2, basamak), round(sat_dinamik_stop, basamak)
    else:
        sinyal = "NÖTR"
        hedef, hedef_2, stop_loss = round(dinamik_hedef_1, basamak), round(dinamik_hedef_2, basamak), round(dinamik_stop, basamak)

    if "SAT" in sinyal and hedef and stop_loss and ham_fiyat > 0:
        potansiyel_yuzde = round(((ham_fiyat - hedef) / ham_fiyat) * 100, 1)
        risk = stop_loss - ham_fiyat
        odul = ham_fiyat - hedef
    else:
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
        "gunluk_degisim": gercek_gunluk_degisim_hesapla(df),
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
        "adx": trend_motor["adx"],
        "piyasa_rejimi": trend_motor["rejim"],
        "supertrend_yon": trend_motor["supertrend_yon"],
        "supertrend_donus": trend_motor["supertrend_donus"],
        "destek": sr["destek"],
        "direnc": sr["direnc"],
        "mum_formasyon": mum_formasyon,
        "goreceli_guc": goreceli_guc,
        "lider_kagit": lider_kagit,
        "sektor": sektor_bul(sembol, piyasa),
        "altin_dip": False,
        "donus_onayi": donus_onayi,
        "zayif_karne": zayif_karne,
        "direnc_duvari": direnc_duvari,
        "haber_uyarisi": None,
        "rsi2": rsi2,
        "connors_dip": connors_dip,
        "squeeze_durum": squeeze_durum,
        "vwap20": vwap20,
        "mfi": mfi,
        "gunluk_rsi": None,
        "backtest": backtest,
        "hacim_orani": round(vol_ratio, 2),
        "nedenler": nedenler,
        "zaman": simdi_tr().strftime("%Y-%m-%d %H:%M:%S"),
    }


def gunluk_dip_onayi_getir(sembol: str, piyasa: str) -> dict:
    """Saatlik dip adaylarını Günlük (1d) RSI ve alt Bollinger uyumuyla doğrular (30 dk önbellekli)."""
    anahtar = (piyasa, sembol)
    simdi_ts = time.time()
    cached = GUNLUK_DIP_CACHE.get(anahtar)
    if cached and (simdi_ts - cached[0]) < 1800:
        return cached[1]
    try:
        df_1d = kripto_verisi_cek(sembol, zaman_dilimi="1d", limit=60) if piyasa == "Kripto" else hisse_verisi_cek(sembol, zaman_dilimi="1d")
        if df_1d is None or len(df_1d) < 20:
            sonuc = {"onay": False, "gunluk_rsi": None}
        else:
            df_1d = indikatorleri_hesapla(df_1d)
            son = df_1d.iloc[-1]
            g_rsi = float(son["rsi"]) if pd.notna(son["rsi"]) else 50.0
            g_close = float(son["close"])
            g_bb_low = float(son["bb_low"]) if pd.notna(son["bb_low"]) else 0.0
            onay = (g_rsi <= 42.0) or (g_bb_low > 0 and g_close <= g_bb_low * 1.03)
            sonuc = {"onay": onay, "gunluk_rsi": round(g_rsi, 1)}
    except Exception:
        sonuc = {"onay": False, "gunluk_rsi": None}
    GUNLUK_DIP_CACHE[anahtar] = (simdi_ts, sonuc)
    return sonuc


def tek_sembol_analiz(sembol: str, piyasa: str, zaman_dilimi: str = "1h") -> dict:
    try:
        bm = benchmark_10_mum_getiri(piyasa, sembol, zaman_dilimi)
        if piyasa == "Kripto":
            df = kripto_verisi_cek(sembol, zaman_dilimi=zaman_dilimi, limit=180)
            sonuc = sinyal_uret(sembol, "Kripto", df, benchmark_degisim=bm)
        else:
            df = hisse_verisi_cek(sembol, zaman_dilimi=zaman_dilimi)
            if df.empty:
                return {"sembol": sembol, "piyasa": piyasa, "hata": "Veri bulunamadı"}
            sonuc = sinyal_uret(sembol, piyasa, df, benchmark_degisim=bm)

        # Çoklu Zaman Dilimi "Altın Dip" Onayı (1s/4s + Günlük RSI/Destek uyumu)
        if zaman_dilimi != "1d" and "AL" in sonuc.get("sinyal", "") and (sonuc.get("skor") or 0) >= 75:
            g_onay = gunluk_dip_onayi_getir(sembol, piyasa)
            sonuc["gunluk_rsi"] = g_onay.get("gunluk_rsi")
            if g_onay.get("onay"):
                sonuc["altin_dip"] = True
                sonuc["skor"] = min(100, int(sonuc["skor"]) + 6)
                sonuc["nedenler"] = [f"🏆 Altın Dip (Günlük RSI: {g_onay['gunluk_rsi']})"] + list(sonuc.get("nedenler") or [])
                if (
                    sonuc["skor"] >= 90
                    and (sonuc.get("rsi") or 50) <= 38
                    and not sonuc.get("dusen_bicak")
                    and not sonuc.get("direnc_duvari")
                    and sonuc.get("donus_onayi")
                    and not sonuc.get("zayif_karne")
                ):
                    sonuc["sinyal"] = "GÜÇLÜ AL (DİP)"

        # Haber & KAP Risk Kalkanı (sadece güçlü dip adaylarında son 48s riskli başlık taraması)
        if sonuc.get("sinyal") == "GÜÇLÜ AL (DİP)":
            haber = haber_risk_kontrol(sembol, piyasa)
            if haber.get("riskli"):
                sonuc["haber_uyarisi"] = haber["baslik"]
                sonuc["skor"] = max(0, int(sonuc["skor"]) - 10)
                sonuc["sinyal"] = "AL BÖLGESİ"
                sonuc["nedenler"] = [f"⚠️ 📰 Riskli Haber ({haber['kelime']}): {haber['baslik']}"] + list(sonuc.get("nedenler") or [])
        return sonuc
    except Exception as e:
        logger.warning("%s tarama hatası (%s): %s", piyasa, sembol, e)
        return {"sembol": sembol, "piyasa": piyasa, "hata": str(e)}


def tum_sembolleri_tara(zaman_dilimi: str = "1h", profil: str = VARSAYILAN_PROFIL) -> list[dict]:
    veri = sembolleri_yukle(profil)
    gorevler = [(s, "Kripto") for s in veri.get("Kripto", [])] + [(s, "Hisse") for s in veri.get("Hisse", [])]
    sonuclar = []
    with ThreadPoolExecutor(max_workers=8) as havuz:
        future_map = {havuz.submit(tek_sembol_analiz, s, p, zaman_dilimi): (s, p) for s, p in gorevler}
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

    sonuclar, fiyat_haritasi = [], {}
    with ThreadPoolExecutor(max_workers=10) as havuz:
        future_map = {havuz.submit(tek_sembol_analiz, s, p, zaman_dilimi): (s, p) for s, p in gorevler}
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


def cooldown_aktif_mi(
    chat_id: str,
    sembol: str,
    olay: str,
    simdi: datetime | None = None,
    cooldown_saniye: int | None = None,
) -> bool:
    simdi = simdi or simdi_tr()
    son_gonderim = telegram_gonderim_gecmisi.get((chat_id, sembol, olay))
    if son_gonderim is None:
        return False
    sure = cooldown_saniye if cooldown_saniye is not None else TELEGRAM_COOLDOWN_SANIYE
    return (simdi - son_gonderim) < timedelta(seconds=sure)


def telegram_mesaji_hazirla(veri: dict) -> str:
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
        satirlar.append(f"📈 <b>Geçmiş Karne:</b> %{bt['basari_orani']} başarı ({bt['basarili']}/{bt['sinyal_sayisi']})")
    if veri.get("supertrend_yon"):
        satirlar.append(f"📐 <b>SuperTrend:</b> {veri['supertrend_yon']} | <b>ADX:</b> {veri.get('adx', '-')} ({veri.get('piyasa_rejimi', '-')})")
    if veri.get("destek") or veri.get("direnc"):
        satirlar.append(f"🧱 <b>Destek / Direnç:</b> {veri.get('destek') or '-'} / {veri.get('direnc') or '-'} {para_birimi}")
    if veri.get("mum_formasyon"):
        satirlar.append(f"🕯️ <b>Mum Formasyonu:</b> {veri['mum_formasyon']}")
    if veri.get("altin_dip"):
        satirlar.append(f"🏆 <b>ALTIN DİP (MTF Onaylı):</b> Günlük RSI {veri.get('gunluk_rsi', '-')}")
    if veri.get("connors_dip"):
        satirlar.append(f"⚡ <b>Connors Panik Dibi:</b> RSI(2) = {veri.get('rsi2')} (EMA200 üstü)")
    if veri.get("squeeze_durum") == "PATLAMA":
        satirlar.append("🔥 <b>TTM Squeeze:</b> Sıkışma Yukarı Patladı!")
    if veri.get("vwap20") is not None:
        satirlar.append(f"💧 <b>VWAP:</b> {veri['vwap20']} {para_birimi} | <b>MFI (Para Akışı):</b> {veri.get('mfi', '-')}")
    if veri.get("haber_uyarisi"):
        satirlar.append(f"⚠️ <b>📰 Riskli Haber:</b> {veri['haber_uyarisi']}")
    if veri.get("nedenler"):
        satirlar.append(f"💡 <b>Neden:</b> {', '.join(veri['nedenler'][:2])}")
    satirlar.append(f"🕒 <b>Zaman:</b> {veri['zaman']}")
    return "\n".join(satirlar)


async def telegram_direkt_mesaj_gonder(
    html_metin: str,
    chat_id: str | None = None,
    klavye_goster: bool = False,
    ozel_butonlar: dict | None = None,
) -> bool:
    hedef_chat = chat_id or TELEGRAM_CHAT_ID
    if not TELEGRAM_BOT_TOKEN or not hedef_chat:
        return False
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": hedef_chat, "text": html_metin, "parse_mode": "HTML"}
    if ozel_butonlar is not None:
        payload["reply_markup"] = ozel_butonlar
    elif klavye_goster:
        payload["reply_markup"] = TELEGRAM_INLINE_BUTONLAR
    try:
        async with httpx.AsyncClient(timeout=15.0) as client:
            yanit = await client.post(url, json=payload)
            yanit.raise_for_status()
        return True
    except Exception as e:
        logger.error("Telegram mesajı gönderilemedi: %s", e)
        return False


async def telegram_komut_menusunu_kaydet():
    """Telegram sohbetindeki sol alt 'Menü' butonuna tüm komutları otomatik kaydeder."""
    if not TELEGRAM_BOT_TOKEN:
        return
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/setMyCommands"
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            yanit = await client.post(url, json={"commands": TELEGRAM_BOT_KOMUTLARI})
            if yanit.status_code == 200:
                logger.info("Telegram bot komut menüsü (setMyCommands) kaydedildi.")
    except Exception as e:
        logger.warning("Telegram komut menüsü kaydedilemedi: %s", e)


async def telegram_ham_mesaj_gonder(
    sembol: str,
    olay: str,
    html_metin: str,
    chat_id: str | None = None,
    ozel_butonlar: dict | None = None,
    cooldown_saniye: int | None = None,
) -> bool:
    hedef_chat = chat_id or TELEGRAM_CHAT_ID
    if not TELEGRAM_BOT_TOKEN or not hedef_chat:
        return False
    if cooldown_aktif_mi(hedef_chat, sembol, olay, cooldown_saniye=cooldown_saniye):
        return False
    basarili = await telegram_direkt_mesaj_gonder(
        html_metin, chat_id=hedef_chat, ozel_butonlar=ozel_butonlar
    )
    if basarili:
        telegram_gonderim_gecmisi[(hedef_chat, sembol, olay)] = simdi_tr()
        logger.info("Telegram bildirimi gönderildi: %s (%s) -> %s", sembol, olay, hedef_chat)
    return basarili


async def telegram_bildirim_gonder(veri: dict, chat_id: str | None = None) -> bool:
    butonlar = None
    if "AL" in veri.get("sinyal", ""):
        butonlar = {
            "inline_keyboard": [
                [
                    {
                        "text": f"🎯 {veri['sembol']} Aldım (Satış Alarmı Kur)",
                        "callback_data": f"BUY:{veri['piyasa']}:{veri['sembol']}",
                    }
                ]
            ]
        }
    return await telegram_ham_mesaj_gonder(
        veri["sembol"],
        veri["sinyal"],
        telegram_mesaji_hazirla(veri),
        chat_id=chat_id,
        ozel_butonlar=butonlar,
    )


def pozisyon_durumu_degerlendir(poz: dict, guncel: float | None, analiz: dict) -> tuple[dict, bool]:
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
    kar_yuzde = round(((guncel - poz["alis_fiyati"]) / poz["alis_fiyati"]) * 100, 2) if guncel is not None and poz["alis_fiyati"] > 0 else None
    kar_tutari = round(float(yatirim_tutari) * (kar_yuzde / 100.0), 2) if yatirim_tutari and kar_yuzde is not None else None
    karda_zirve = en_yuksek >= poz["alis_fiyati"] * 1.03

    gunluk = float(analiz.get("gunluk_degisim") or 0.0)
    bist_tavan = poz["sembol"].endswith(".IS") and gunluk >= 9.0
    kripto_tavan = (not poz["sembol"].endswith(".IS")) and gunluk >= 12.0

    durum = "BEKLEMEDE"
    if guncel is not None:
        if bist_tavan or kripto_tavan:
            durum = "TAVAN / ZİRVE (SATIŞ DEĞERLENDİR)"
        elif karda_zirve and guncel <= iz_suren_stop and guncel > poz["alis_fiyati"]:
            durum = "İZ SÜREN STOP (KÂRI KİLİTLE / SAT)"
        elif poz.get("hedef_2") and guncel >= poz["hedef_2"]:
            durum = "2. HEDEF GELDİ (SAT)"
        elif guncel >= poz["hedef_1"]:
            durum = "1. HEDEF GELDİ (KÂR AL)"
        elif guncel <= poz["stop_loss"]:
            durum = "STOP-LOSS TETİKLENDİ"
        elif analiz.get("sinyal") in ("GÜÇLÜ SAT (TEPE)", "SAT BÖLGESİ") and (kar_yuzde or 0) >= 2.0:
            durum = "TEPE UYARISI (SAT)"

    # Pozisyon bekleme süresi ve 5+ gün yatay kalan "Ölü Sermaye" tespiti
    bekleme_gunu = 0
    eklenme_str = str(poz.get("eklenme_zamani") or "").strip()
    if eklenme_str:
        for fmt in ("%Y-%m-%d %H:%M", "%Y-%m-%d %H:%M:%S"):
            try:
                eklenme_dt = datetime.strptime(eklenme_str, fmt).replace(tzinfo=TR_TZ)
                bekleme_gunu = max(0, int((simdi_tr() - eklenme_dt).total_seconds() // 86400))
                break
            except ValueError:
                continue

    olu_sermaye = (
        bekleme_gunu >= 5
        and kar_yuzde is not None
        and (-2.0 <= kar_yuzde <= 2.0)
        and durum == "BEKLEMEDE"
    )
    if olu_sermaye:
        durum = f"ÖLÜ SERMAYE ({bekleme_gunu} GÜNDÜR YATAY)"

    return {
        **poz,
        "en_yuksek_fiyat": en_yuksek,
        "iz_suren_yuzde": iz_yuzde,
        "iz_suren_stop": iz_suren_stop,
        "guncel_fiyat": guncel,
        "kar_yuzde": kar_yuzde,
        "kar_tutari": kar_tutari,
        "durum": durum,
        "bekleme_gunu": bekleme_gunu,
        "olu_sermaye": olu_sermaye,
        "sektor": sektor_bul(poz["sembol"], poz.get("piyasa", "Hisse")),
        "rsi": analiz.get("rsi"),
    }, degisti


def pozisyon_kademeli_ekle(
    profil: str,
    sembol: str,
    ek_fiyat: float,
    ek_tutar: float | None = None,
    hedef_1: float | None = None,
    hedef_2: float | None = None,
    stop_loss: float | None = None,
) -> dict:
    """Mevcut açık pozisyona kademeli alım (DCA) ekler ve ağırlıklı ortalama maliyeti günceller."""
    if ek_fiyat <= 0:
        raise ValueError("Ek alım fiyatı sıfırdan büyük olmalıdır.")
    if ek_tutar is not None and ek_tutar <= 0:
        raise ValueError("Ek yatırım tutarı sıfırdan büyük olmalıdır.")

    with db_baglan() as db:
        poz = db.fetchone(
            "SELECT * FROM profil_pozisyonlar WHERE profil = ? AND sembol = ?",
            (profil, sembol),
        )
        if not poz:
            raise KeyError(f"{sembol} açık pozisyonlarda bulunamadı.")

        eski_fiyat = float(poz["alis_fiyati"])
        eski_tutar = float(poz["yatirim_tutari"]) if poz.get("yatirim_tutari") else None
        basamak = 4 if min(eski_fiyat, ek_fiyat) < 10 else 2

        if eski_tutar and ek_tutar:
            eski_adet = eski_tutar / eski_fiyat
            ek_adet = ek_tutar / ek_fiyat
            toplam_tutar = round(eski_tutar + ek_tutar, 2)
            yeni_ort = round(toplam_tutar / (eski_adet + ek_adet), basamak)
        elif ek_tutar and not eski_tutar:
            # Eski tutar girilmemişse eşit kademe varsayılır
            eski_adet = ek_tutar / eski_fiyat
            ek_adet = ek_tutar / ek_fiyat
            toplam_tutar = round(ek_tutar * 2, 2)
            yeni_ort = round(toplam_tutar / (eski_adet + ek_adet), basamak)
        elif eski_tutar and not ek_tutar:
            # Yeni tutar girilmemişse mevcut bütçe kadar eşit ek alım varsayılır
            eski_adet = eski_tutar / eski_fiyat
            ek_adet = eski_tutar / ek_fiyat
            toplam_tutar = round(eski_tutar * 2, 2)
            yeni_ort = round(toplam_tutar / (eski_adet + ek_adet), basamak)
        else:
            toplam_tutar = None
            yeni_ort = round((eski_fiyat + ek_fiyat) / 2.0, basamak)

        oran = yeni_ort / eski_fiyat if eski_fiyat > 0 else 1.0
        yeni_h1 = hedef_1 if hedef_1 is not None else round(float(poz["hedef_1"]) * oran, basamak)
        yeni_h2 = (
            hedef_2
            if hedef_2 is not None
            else (round(float(poz["hedef_2"]) * oran, basamak) if poz.get("hedef_2") else None)
        )
        yeni_sl = stop_loss if stop_loss is not None else round(float(poz["stop_loss"]) * oran, basamak)
        yeni_zirve = max(float(poz.get("en_yuksek_fiyat") or yeni_ort), ek_fiyat, yeni_ort)

        db.execute(
            """
            UPDATE profil_pozisyonlar
            SET alis_fiyati = ?, en_yuksek_fiyat = ?, hedef_1 = ?, hedef_2 = ?, stop_loss = ?, yatirim_tutari = ?
            WHERE profil = ? AND sembol = ?
            """,
            (yeni_ort, yeni_zirve, yeni_h1, yeni_h2, yeni_sl, toplam_tutar, profil, sembol),
        )

    return {
        "sembol": sembol,
        "eski_ortalama": eski_fiyat,
        "yeni_ortalama": yeni_ort,
        "toplam_tutar": toplam_tutar,
        "hedef_1": yeni_h1,
        "hedef_2": yeni_h2,
        "stop_loss": yeni_sl,
    }


async def fiyat_alarmlarini_kontrol_et(zaman_dilimi: str):
    """Tüm profillerin aktif özel fiyat alarmlarını kontrol eder ve ilgili profilin Telegram'ına atar."""
    alarmlar = alarmlari_yukle(profil=None, sadece_aktif=True)
    for al in alarmlar:
        analiz = await asyncio.to_thread(tek_sembol_analiz, al["sembol"], al["piyasa"], zaman_dilimi)
        if "hata" in analiz:
            continue
        fiyat, hedef = float(analiz["fiyat"]), float(al["hedef_fiyat"])
        tetiklendi = (al["yon"] == "USTUNDE" and fiyat >= hedef) or (al["yon"] == "ALTINDA" and fiyat <= hedef)
        if tetiklendi:
            para = "₺" if al["sembol"].endswith(".IS") else "$"
            yon_txt = "üzerine çıktı" if al["yon"] == "USTUNDE" else "altına düştü"
            hedef_chat = profil_chat_id_bul(al["profil"])
            mesaj = (
                f"🔔 <b>ÖZEL FİYAT ALARMI TETİKLENDİ!</b> ({al['profil']})\n"
                f"📌 <b>Sembol:</b> {al['sembol']} ({al['piyasa']})\n"
                f"🎯 <b>Hedef Seviye:</b> {hedef} {para} ({yon_txt})\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para}"
            )
            await telegram_direkt_mesaj_gonder(mesaj, chat_id=hedef_chat)
            with db_baglan() as db:
                db.execute("UPDATE profil_alarmlari SET aktif = 0 WHERE id = ?", (al["id"],))


def firsat_listesi_mesaji(baslik: str, veriler: list[dict], adet: int = 5) -> str:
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
    """Gelen Telegram komutunu veya hızlı erişim butonunu ilgili profil üzerinde işler."""
    profil = chat_id_icin_profil_bul(gonderen_chat_id)
    if profil is None:
        logger.warning("Yetkisiz chat_id komutu engellendi: %s", gonderen_chat_id)
        return None

    ham = metin.strip()
    if not ham:
        return None

    cid = str(gonderen_chat_id)

    # Hızlı klavye butonlarını karşılık gelen komutlara çevir
    buton_eslesme = {
        "🔍 En İyi Dipler": "/dip",
        "🧭 Piyasa Özeti": "/piyasa",
        "📊 BIST 100 Tara": "/tara bist",
        "🪙 Kripto Tara": "/tara kripto",
        "🎯 Aldıklarım": "/portfoy",
        "📜 Sinyal Geçmişi": "/gecmis",
        "ℹ️ Durum": "/durum",
    }
    if ham in buton_eslesme:
        telegram_bekleyen_islem.pop(cid, None)
        ham = buton_eslesme[ham]
    elif ham == "🔔 Alarm Kur":
        telegram_bekleyen_islem[cid] = "ALARM"
        return (
            "🔔 <b>Özel Fiyat Alarmı</b>\n"
            "Sembol ve hedef fiyatı aralarında boşluk bırakarak yaz:\n"
            "• Örnek: <code>THYAO.IS 320</code>\n"
            "• Örnek: <code>BTC 85000</code>\n\n"
            "<i>İptal etmek için <code>iptal</code> yazabilirsin.</i>"
        )
    elif ham == "➕ Sembol Ekle":
        telegram_bekleyen_islem[cid] = "EKLE"
        return (
            "➕ <b>Takip Listesine Sembol Ekle</b>\n"
            "Eklemek istediğin sembolü yaz:\n"
            "• Hisse: <code>GARAN.IS</code> veya <code>NVDA</code>\n"
            "• Kripto: <code>XRP</code> veya <code>DOGE</code>\n\n"
            "<i>İptal etmek için <code>iptal</code> yazabilirsin.</i>"
        )
    elif cid in telegram_bekleyen_islem and not ham.startswith("/"):
        bekleyen = telegram_bekleyen_islem.pop(cid)
        if ham.lower() in ("iptal", "vazgeç", "vazgec"):
            return "❌ İşlem iptal edildi."
        if bekleyen == "ALARM":
            ham = f"/alarm {ham}"
        elif bekleyen == "EKLE":
            ham = f"/ekle {ham}"

    parcalar = ham.split()
    if not parcalar:
        return None
    komut = parcalar[0].lower().split("@")[0]

    if komut in ("/start", "/yardim", "/help"):
        return (
            f"🤖 <b>Akıllı Dip &amp; Hedef Botu</b> (Profil: <code>{profil}</code>)\n\n"
            "🔍 <code>/dip</code> — En güçlü 5 dip/alım fırsatını bulur\n"
            "📊 <code>/tara bist</code> / <code>kripto</code> / <code>abd</code>\n"
            "🧭 <code>/piyasa</code> — BIST 100, BTC ve Korku &amp; Açgözlülük özeti\n"
            "🔔 <code>/alarm THYAO.IS 320</code> — Profiline özel fiyat alarmı kurar\n"
            "🎯 <code>/portfoy</code> — Kendi aldıklarının canlı kâr/zarar durumu\n"
            "📜 <code>/gecmis</code> — Kaydedilen sinyallerin gerçek başarı karnesi\n"
            "➕ <code>/ekle THYAO.IS</code> veya <code>/ekle XRP</code> — Takip listene ekler\n"
            "ℹ️ <code>/durum</code> — Sunucu ve profil özeti"
        )

    if komut == "/alarm":
        if len(parcalar) < 3:
            return "Kullanım: <code>/alarm THYAO.IS 320</code> veya <code>/alarm BTC 85000</code>"
        sembol = parcalar[1].strip().upper()
        try:
            hedef = float(parcalar[2].replace(",", "."))
        except ValueError:
            return "Geçerli bir hedef fiyat yazın."
        piyasa = "Hisse" if (sembol.endswith(".IS") or sembol in FIRSAT_EVRENI["ABD"]) else "Kripto"
        if piyasa == "Kripto" and "/" not in sembol:
            sembol = f"{sembol}/USDT"
        analiz = await asyncio.to_thread(tek_sembol_analiz, sembol, piyasa, "1h")
        guncel = analiz.get("fiyat") if "hata" not in analiz else None
        yon = "USTUNDE" if (guncel is None or hedef >= guncel) else "ALTINDA"
        with db_baglan() as db:
            db.execute(
                "INSERT INTO profil_alarmlari (profil, sembol, piyasa, hedef_fiyat, yon, aktif, olusturma_zamani) VALUES (?, ?, ?, ?, ?, 1, ?)",
                (profil, sembol, piyasa, hedef, yon, simdi_tr().strftime("%Y-%m-%d %H:%M")),
            )
        para = "₺" if sembol.endswith(".IS") else "$"
        yon_txt = "üzerine çıkınca" if yon == "USTUNDE" else "altına düşünce"
        return f"🔔 <b>Alarm Kuruldu ({profil}):</b> {sembol} {hedef} {para} {yon_txt} bildirim alacaksın."

    if komut == "/piyasa":
        oz = await asyncio.to_thread(piyasa_rejimini_getir, False)
        b, c, f = oz["bist100"], oz["btc"], oz["korku_acgozluluk"]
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
        liste = sembolleri_yukle(profil)
        poz_sayisi = len(pozisyonlari_yukle(profil))
        alarm_sayisi = len(alarmlari_yukle(profil, sadece_aktif=True))
        db_modu = "PostgreSQL (Bulut)" if postgres_aktif_mi() else "SQLite (Yerel)"
        return (
            f"✅ <b>Sinyal Motoru Aktif ({db_modu})</b>\n"
            f"👤 Profil: <b>{profil}</b> | 📋 Takip: {len(liste['Kripto'])} Kripto, {len(liste['Hisse'])} Hisse\n"
            f"🎯 Pozisyon: {poz_sayisi} | 🔔 Aktif Alarm: {alarm_sayisi} | 🕒 TR: {simdi_tr().strftime('%H:%M')}"
        )

    if komut == "/haftalik":
        return haftalik_rapor_olustur(profil)

    if komut == "/kar":
        with db_baglan() as db:
            kayitlar = db.fetchall(
                "SELECT * FROM kapanan_islemler WHERE profil = ? ORDER BY id DESC LIMIT 10",
                (profil,),
            )
            tum = db.fetchall(
                "SELECT getiri_yuzde, kar_tutari, sembol FROM kapanan_islemler WHERE profil = ?",
                (profil,),
            )
        if not tum:
            return f"💰 <b>Kâr Karnem ({profil})</b>\nHenüz kapanmış işlemin yok. Satış yaptığında <b>Sattım</b> butonuna basarak buraya kaydedebilirsin."
        toplam = len(tum)
        karli = sum(1 for r in tum if float(r["getiri_yuzde"]) > 0)
        ort = round(sum(float(r["getiri_yuzde"]) for r in tum) / toplam, 2)
        basari = round((karli / toplam) * 100)
        satirlar = [
            f"💰 <b>Gerçekleşen Kâr Karnem ({profil})</b>",
            f"Kapanan: <b>{toplam}</b> | Kârlı: <b>{karli} (%{basari})</b> | Ort. Getiri: <b>{'+' if ort >= 0 else ''}%{ort}</b>",
            "",
        ]
        for k in kayitlar[:5]:
            para = "₺" if k["sembol"].endswith(".IS") else "$"
            t_ek = f" / {'+' if k['kar_tutari'] >= 0 else ''}{k['kar_tutari']} {para}" if k.get("kar_tutari") is not None else ""
            satirlar.append(
                f"• <b>{k['sembol']}</b> ({k.get('not_metni') or 'Tam Satış'}): "
                f"{'+' if k['getiri_yuzde'] >= 0 else ''}%{k['getiri_yuzde']}{t_ek}"
            )
        return "\n".join(satirlar)

    if komut == "/gecmis":
        veri = sinyal_gecmisi_ozeti(limit=5)
        oz = veri["ozet"]
        if oz["toplam"] == 0:
            return "📜 Henüz kaydedilmiş güçlü sinyal yok."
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

    if komut == "/duyuru":
        yonetici_idler = set()
        if TELEGRAM_CHAT_ID:
            yonetici_idler.add(str(TELEGRAM_CHAT_ID).strip())
        with db_baglan() as db:
            tolga_row = db.fetchone("SELECT telegram_chat_id FROM profiller WHERE ad = 'tolga' LIMIT 1")
            if tolga_row and tolga_row.get("telegram_chat_id"):
                yonetici_idler.add(str(tolga_row["telegram_chat_id"]).strip())
        if str(gonderen_chat_id).strip() not in yonetici_idler:
            return "⛔ Bu komutu yalnızca sistem yöneticisi kullanabilir."

        icerik = metin[len(parcalar[0]):].strip()
        if not icerik:
            return (
                "📢 <b>Duyuru Kullanımı:</b>\n"
                "• Hazır güncelleme duyurusu için: <code>/duyuru guncelleme</code>\n"
                "• Özel mesaj için: <code>/duyuru Mesajınız buraya</code>"
            )

        if icerik.lower() in ("guncelleme", "güncelleme", "v3"):
            duyuru_metni = (
                "🚀 <b>Akıllı Dip &amp; Hedef Motoru Güncellendi!</b>\n\n"
                "Son günlerdeki canlı verilere göre sistemi daha seçici ve güvenilir hale getirdik:\n\n"
                "🎯 <b>Daha İsabetli Alım Sinyalleri:</b> Yalnızca gerçekten dip seviyesine inmiş ve en güçlü onayı almış fırsatlar bildiriliyor; erken ve zayıf uyarılar filtrelendi.\n"
                "🔕 <b>Tekrar Mesaj Koruması:</b> Aynı hisse veya coin için 24 saat içinde üst üste aynı bildirim gelmeyecek.\n"
                "📰 <b>Haber Risk Kalkanı:</b> Bedelli, zarar, dava veya hack gibi olumsuz haber akışı olan kâğıtlarda sistem otomatik fren yapıp uyarı verecek.\n"
                "⏱️ <b>72 Saat Zaman Kilidi &amp; Akıllı SAT:</b> Yatayda bekleyen açık sinyaller 72 saatte otomatik kapanacak; SAT sinyalleri de oynaklığa göre gerçekçi hedef/stop ile izlenecek.\n"
                "🧪 <b>Yeni — Otomatik Sanal Kasa:</b> Onaylanan dip fırsatları komisyon dahil sanal kasada otomatik test ediliyor. Web paneldeki <b>🧪 Sanal Kasa</b> sekmesinden veya buradan <code>/sanal</code> yazarak canlı görebilirsin."
            )
        else:
            duyuru_metni = f"📢 <b>Sistem Duyurusu</b>\n\n{icerik}"

        hedefler = set()
        if TELEGRAM_CHAT_ID:
            hedefler.add(str(TELEGRAM_CHAT_ID).strip())
        with db_baglan() as db:
            for row in db.fetchall("SELECT telegram_chat_id FROM profiller WHERE telegram_chat_id IS NOT NULL"):
                cid = str(row["telegram_chat_id"] or "").strip()
                if cid:
                    hedefler.add(cid)

        gonderilen = 0
        for cid in hedefler:
            ok = await telegram_direkt_mesaj_gonder(duyuru_metni, chat_id=cid)
            if ok:
                gonderilen += 1
        return f"✅ Duyuru <b>{gonderilen}/{len(hedefler)}</b> kullanıcıya başarıyla gönderildi."

    if komut == "/sanal":
        sk = sanal_kasa_ozeti(limit=8)
        b, u = sk["bist"], sk["usd"]
        satirlar = [
            f"🧪 <b>Otomatik Sanal Kasa</b> (Komisyon: %{sk['komisyon_gidis_donus_yuzde']} dahil)",
            f"🇹🇷 <b>BIST:</b> {b['guncel_bakiye']:,.0f} ₺ ({'+' if b['net_kar_yuzde'] >= 0 else ''}%{b['net_kar_yuzde']}) | Açık: {b['acik_adet']} | Kapalı: {b['kapali_adet']} | Net KF: {b['net_kar_faktoru'] or '-'}",
            f"🌐 <b>Kripto/ABD:</b> {u['guncel_bakiye']:,.0f} $ ({'+' if u['net_kar_yuzde'] >= 0 else ''}%{u['net_kar_yuzde']}) | Açık: {u['acik_adet']} | Kapalı: {u['kapali_adet']} | Net KF: {u['net_kar_faktoru'] or '-'}",
        ]
        if sk["strateji_kirilimi"]:
            satirlar.append("")
            satirlar.append("<b>Strateji Etiket Karnesi:</b>")
            for st in sk["strateji_kirilimi"][:4]:
                satirlar.append(f"• {st['etiket']}: %{st['basari_orani']} ({st['adet']} işlem) | Ort. {'+' if st['ort_net_getiri'] >= 0 else ''}%{st['ort_net_getiri']}")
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
        pozlar = pozisyonlari_yukle(profil)
        if not pozlar:
            return f"🎯 <b>{profil}</b> profilinde açık pozisyon yok."
        satirlar = [f"🎯 <b>Aldıklarım ({profil})</b>", ""]
        for poz in pozlar:
            analiz = await asyncio.to_thread(tek_sembol_analiz, poz["sembol"], poz["piyasa"], TARAMA_ZAMAN_DILIMI)
            guncel = analiz.get("fiyat") if "hata" not in analiz else None
            zengin, degisti = pozisyon_durumu_degerlendir(poz, guncel, analiz)
            if degisti:
                pozisyon_zirve_guncelle(profil, poz["sembol"], zengin["en_yuksek_fiyat"])
            para = "₺" if poz["sembol"].endswith(".IS") else "$"
            kar_y, kar_t = zengin["kar_yuzde"], zengin["kar_tutari"]
            tutar_ek = f" ({'+' if kar_t >= 0 else ''}{kar_t} {para})" if kar_t is not None else ""
            gun_ek = f" • {zengin['bekleme_gunu']}g" if zengin.get("bekleme_gunu") else ""
            satirlar.append(
                f"• <b>{poz['sembol']}</b>{gun_ek}: {guncel} {para} ({'+' if (kar_y or 0) >= 0 else ''}%{kar_y}{tutar_ek})\n"
                f"  Alış: {poz['alis_fiyati']} {para} | Durum: <b>{zengin['durum']}</b> | İz Süren: {zengin['iz_suren_stop']} {para}"
            )
        return "\n".join(satirlar)

    if komut == "/ekle":
        if len(parcalar) < 2:
            return "Kullanım: <code>/ekle GARAN.IS</code> veya <code>/ekle XRP</code>"
        sembol = parcalar[1].strip().upper()
        piyasa = "Hisse" if (sembol.endswith(".IS") or sembol in FIRSAT_EVRENI["ABD"]) else "Kripto"
        if piyasa == "Kripto" and "/" not in sembol:
            sembol = f"{sembol}/USDT"
        with db_baglan() as db:
            var_mi = db.fetchone(
                "SELECT 1 AS x FROM profil_semboller WHERE profil = ? AND sembol = ? AND piyasa = ?",
                (profil, sembol, piyasa),
            )
            if var_mi:
                return f"ℹ️ <b>{sembol}</b> zaten takip listende var."
            db.execute(
                "INSERT INTO profil_semboller (profil, sembol, piyasa, eklenme_zamani) VALUES (?, ?, ?, ?)",
                (profil, sembol, piyasa, simdi_tr().strftime("%Y-%m-%d %H:%M:%S")),
            )
        return f"✅ <b>{sembol}</b> ({piyasa}) <b>{profil}</b> takip listene eklendi."

    if komut == "/ekle_alim":
        if len(parcalar) < 3:
            return "Kullanım: <code>/ekle_alim THYAO.IS 295 10000</code> (Sembol, Yeni Alış Fiyatı, [Opsiyonel Ek Tutar])"
        sembol = parcalar[1].strip().upper()
        if not sembol.endswith(".IS") and sembol not in FIRSAT_EVRENI["ABD"] and "/" not in sembol:
            sembol = f"{sembol}/USDT"
        try:
            ek_fiyat = float(parcalar[2].replace(",", "."))
            ek_tutar = float(parcalar[3].replace(",", ".")) if len(parcalar) > 3 else None
        except ValueError:
            return "⚠️ Fiyat ve tutar sayı olmalıdır. Örn: <code>/ekle_alim THYAO.IS 295 10000</code>"
        try:
            sonuc = pozisyon_kademeli_ekle(profil, sembol, ek_fiyat, ek_tutar)
        except KeyError:
            return f"⚠️ <b>{sembol}</b> açık pozisyonlarında bulunamadı. Önce alım yapıp takibe almalısın."
        except ValueError as e:
            return f"⚠️ {e}"
        para = "₺" if sembol.endswith(".IS") else "$"
        tutar_satir = f"💼 <b>Toplam Bütçe:</b> {sonuc['toplam_tutar']} {para}\n" if sonuc["toplam_tutar"] else ""
        return (
            f"➕ <b>{sembol} Kademeli Alım (DCA) Eklendi!</b>\n"
            f"📉 <b>Ortalama Maliyet:</b> {sonuc['eski_ortalama']} → <b>{sonuc['yeni_ortalama']} {para}</b>\n"
            f"{tutar_satir}"
            f"🎯 <b>Yeni 1. Hedef:</b> {sonuc['hedef_1']} {para} | 🛑 <b>Stop:</b> {sonuc['stop_loss']} {para}"
        )

    return None


async def telegram_callback_isle(callback: dict):
    """Mesaj altındaki inline butonlara tıklandığında ilgili işlemi çalıştırır."""
    cb_id = callback.get("id")
    veri = callback.get("data", "")
    chat_id = str(((callback.get("message") or {}).get("chat") or {}).get("id", ""))

    # Telegram'daki yükleniyor ikonunu anında kapat
    if cb_id and TELEGRAM_BOT_TOKEN:
        try:
            async with httpx.AsyncClient(timeout=10.0) as client:
                await client.post(
                    f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/answerCallbackQuery",
                    json={"callback_query_id": cb_id},
                )
        except Exception:
            pass

    if not chat_id:
        return

    if veri.startswith("CMD:"):
        komut_metni = veri[4:]
        cevap = await telegram_komut_isle(komut_metni, chat_id)
        if cevap:
            await telegram_direkt_mesaj_gonder(cevap, chat_id=chat_id, klavye_goster=True)
    elif veri == "ACT:ALARM":
        cevap = await telegram_komut_isle("🔔 Alarm Kur", chat_id)
        if cevap:
            await telegram_direkt_mesaj_gonder(cevap, chat_id=chat_id, klavye_goster=False)
    elif veri == "ACT:EKLE":
        cevap = await telegram_komut_isle("➕ Sembol Ekle", chat_id)
        if cevap:
            await telegram_direkt_mesaj_gonder(cevap, chat_id=chat_id, klavye_goster=False)
    elif veri.startswith("BUY:"):
        profil = chat_id_icin_profil_bul(chat_id)
        if not profil:
            return
        _, piyasa, sembol = veri.split(":", 2)
        analiz = await asyncio.to_thread(tek_sembol_analiz, sembol, piyasa, TARAMA_ZAMAN_DILIMI)
        if "hata" in analiz:
            await telegram_direkt_mesaj_gonder(f"⚠️ {sembol} güncel fiyatı alınamadı.", chat_id=chat_id)
            return
        fiyat = analiz["fiyat"]
        h1 = analiz.get("hedef_fiyat") or round(fiyat * 1.05, 2)
        h2 = analiz.get("hedef_2") or round(fiyat * 1.09, 2)
        sl = analiz.get("stop_loss") or round(fiyat * 0.96, 2)
        para = "₺" if sembol.endswith(".IS") else "$"
        with db_baglan() as db:
            var = db.fetchone("SELECT 1 AS x FROM profil_pozisyonlar WHERE profil = ? AND sembol = ?", (profil, sembol))
            if var:
                dca_butonu = {
                    "inline_keyboard": [
                        [{"text": f"➕ Kademeli Alım Ekle ({fiyat} {para})", "callback_data": f"DCA:{piyasa}:{sembol}"}]
                    ]
                }
                await telegram_direkt_mesaj_gonder(
                    f"ℹ️ <b>{sembol}</b> zaten Aldıklarım listende.\n"
                    f"Güncel fiyattan (<b>{fiyat} {para}</b>) ek alım yapıp maliyet ortalamanı güncellemek ister misin?",
                    chat_id=chat_id,
                    ozel_butonlar=dca_butonu,
                )
                return
            db.execute(
                """
                INSERT INTO profil_pozisyonlar
                (profil, sembol, piyasa, alis_fiyati, en_yuksek_fiyat, hedef_1, hedef_2, stop_loss, iz_suren_yuzde, yatirim_tutari, eklenme_zamani)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 3.0, NULL, ?)
                """,
                (profil, sembol, piyasa, fiyat, fiyat, h1, h2, sl, simdi_tr().strftime("%Y-%m-%d %H:%M")),
            )
        sek_ozet = sektor_dagilimi_hesapla(pozisyonlari_yukle(profil))
        sek_uyari_txt = ("\n\n" + "\n".join(sek_ozet["uyarilar"])) if sek_ozet["uyarilar"] else ""
        await telegram_direkt_mesaj_gonder(
            f"✅ <b>{sembol} Takibe Alındı!</b> ({sektor_bul(sembol, piyasa)})\n"
            f"💰 Alış: {fiyat} {para}\n"
            f"🎯 1. Hedef: {h1} {para} | 🚀 2. Hedef: {h2} {para}\n"
            f"🛑 Stop: {sl} {para} | 🔒 İz Süren Stop: -%3{sek_uyari_txt}\n\n"
            f"<i>Tavan, tepe veya hedefe ulaştığında sana anında SAT bildirimi göndereceğim.</i>",
            chat_id=chat_id,
            klavye_goster=True,
        )
    elif veri.startswith("DCA:"):
        profil = chat_id_icin_profil_bul(chat_id)
        if not profil:
            return
        _, piyasa, sembol = veri.split(":", 2)
        analiz = await asyncio.to_thread(tek_sembol_analiz, sembol, piyasa, TARAMA_ZAMAN_DILIMI)
        if "hata" in analiz:
            await telegram_direkt_mesaj_gonder(f"⚠️ {sembol} güncel fiyatı alınamadı.", chat_id=chat_id)
            return
        fiyat = analiz["fiyat"]
        try:
            sonuc = pozisyon_kademeli_ekle(profil, sembol, fiyat)
        except Exception as e:
            await telegram_direkt_mesaj_gonder(f"⚠️ Kademeli alım eklenemedi: {e}", chat_id=chat_id)
            return
        para = "₺" if sembol.endswith(".IS") else "$"
        tutar_satir = f"💼 <b>Toplam Bütçe:</b> {sonuc['toplam_tutar']} {para}\n" if sonuc["toplam_tutar"] else ""
        await telegram_direkt_mesaj_gonder(
            f"➕ <b>{sembol} Kademeli Alım (DCA) Güncellendi!</b>\n"
            f"📉 <b>Ortalama Maliyet:</b> {sonuc['eski_ortalama']} → <b>{sonuc['yeni_ortalama']} {para}</b>\n"
            f"{tutar_satir}"
            f"🎯 <b>Yeni 1. Hedef:</b> {sonuc['hedef_1']} {para} | 🛑 <b>Stop:</b> {sonuc['stop_loss']} {para}",
            chat_id=chat_id,
            klavye_goster=True,
        )
    elif veri.startswith("HALF:"):
        profil = chat_id_icin_profil_bul(chat_id)
        if not profil:
            return
        sembol = veri[5:]
        with db_baglan() as db:
            poz = db.fetchone("SELECT * FROM profil_pozisyonlar WHERE profil = ? AND sembol = ?", (profil, sembol))
            if not poz:
                await telegram_direkt_mesaj_gonder(f"ℹ️ <b>{sembol}</b> açık pozisyonlarında bulunamadı.", chat_id=chat_id, klavye_goster=True)
                return
            analiz = await asyncio.to_thread(tek_sembol_analiz, sembol, poz["piyasa"], TARAMA_ZAMAN_DILIMI)
            satis_f = analiz.get("fiyat") if "hata" not in analiz else poz["hedef_1"]
            getiri = round(((satis_f - poz["alis_fiyati"]) / poz["alis_fiyati"]) * 100, 2) if poz["alis_fiyati"] > 0 else 0.0
            yarim_tutar = round(float(poz["yatirim_tutari"]) / 2.0, 2) if poz.get("yatirim_tutari") else None
            kar_t = round(yarim_tutar * (getiri / 100.0), 2) if yarim_tutar else None

            # Kalan yarının stop-loss'unu alış fiyatına (Break-Even / 0 zarar) çek
            db.execute(
                "UPDATE profil_pozisyonlar SET stop_loss = ?, yatirim_tutari = ? WHERE profil = ? AND sembol = ?",
                (poz["alis_fiyati"], yarim_tutar, profil, sembol),
            )
            db.execute(
                """
                INSERT INTO kapanan_islemler
                (profil, sembol, piyasa, alis_fiyati, satis_fiyati, getiri_yuzde, kar_tutari, not_metni, kapanis_zamani)
                VALUES (?, ?, ?, ?, ?, ?, ?, 'Yarım Satış (Kâr Al)', ?)
                """,
                (profil, sembol, poz["piyasa"], poz["alis_fiyati"], satis_f, getiri, kar_t, simdi_tr().strftime("%Y-%m-%d %H:%M")),
            )
        para = "₺" if sembol.endswith(".IS") else "$"
        await telegram_direkt_mesaj_gonder(
            f"✅ <b>{sembol} Yarısı Satıldı (+%{getiri})!</b>\n"
            f"🛡️ Kalan yarının Stop-Loss seviyesi alış fiyatına (<b>{poz['alis_fiyati']} {para}</b>) çekildi — artık <b>sıfır zarar riskiyle</b> 2. hedefi / tavanı bekleyebilirsin!",
            chat_id=chat_id,
            klavye_goster=True,
        )
    elif veri.startswith("SELL:"):
        profil = chat_id_icin_profil_bul(chat_id)
        if not profil:
            return
        sembol = veri[5:]
        tavan_gordu_kayit.pop((profil, sembol), None)
        with db_baglan() as db:
            poz = db.fetchone("SELECT * FROM profil_pozisyonlar WHERE profil = ? AND sembol = ?", (profil, sembol))
            if poz:
                analiz = await asyncio.to_thread(tek_sembol_analiz, sembol, poz["piyasa"], TARAMA_ZAMAN_DILIMI)
                satis_f = analiz.get("fiyat") if "hata" not in analiz else poz["alis_fiyati"]
                getiri = round(((satis_f - poz["alis_fiyati"]) / poz["alis_fiyati"]) * 100, 2) if poz["alis_fiyati"] > 0 else 0.0
                kar_t = round(float(poz["yatirim_tutari"]) * (getiri / 100.0), 2) if poz.get("yatirim_tutari") else None
                db.execute(
                    """
                    INSERT INTO kapanan_islemler
                    (profil, sembol, piyasa, alis_fiyati, satis_fiyati, getiri_yuzde, kar_tutari, not_metni, kapanis_zamani)
                    VALUES (?, ?, ?, ?, ?, ?, ?, 'Tam Satış', ?)
                    """,
                    (profil, sembol, poz["piyasa"], poz["alis_fiyati"], satis_f, getiri, kar_t, simdi_tr().strftime("%Y-%m-%d %H:%M")),
                )
            db.execute("DELETE FROM profil_pozisyonlar WHERE profil = ? AND sembol = ?", (profil, sembol))
        await telegram_direkt_mesaj_gonder(
            f"✅ <b>{sembol}</b> satıldı olarak <b>Kâr Karnene</b> kaydedildi ve takipten çıkarıldı.",
            chat_id=chat_id,
            klavye_goster=True,
        )


async def telegram_komut_dinleyici():
    if not TELEGRAM_BOT_TOKEN:
        return
    await telegram_komut_menusunu_kaydet()
    logger.info("İki yönlü Telegram dinleyicisi başlatıldı (mesaj altı inline butonlar + menü aktif).")
    offset = 0
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/getUpdates"
    while True:
        try:
            async with httpx.AsyncClient(timeout=35.0) as client:
                yanit = await client.get(url, params={"offset": offset, "timeout": 25})
                if yanit.status_code == 200:
                    for guncelleme in yanit.json().get("result", []):
                        offset = guncelleme["update_id"] + 1
                        if "callback_query" in guncelleme:
                            await telegram_callback_isle(guncelleme["callback_query"])
                            continue
                        mesaj = guncelleme.get("message") or {}
                        metin = (mesaj.get("text") or "").strip()
                        chat_id = str((mesaj.get("chat") or {}).get("id", ""))
                        if metin:
                            cevap = await telegram_komut_isle(metin, chat_id)
                            if cevap:
                                await telegram_direkt_mesaj_gonder(cevap, chat_id=chat_id, klavye_goster=True)
                elif yanit.status_code == 409:
                    await asyncio.sleep(10)
                else:
                    await asyncio.sleep(5)
        except asyncio.CancelledError:
            break
        except Exception as e:
            logger.warning("Telegram dinleyici geçici hata: %s", e)
            await asyncio.sleep(5)


async def sabah_ozeti_gonder():
    if not TELEGRAM_BOT_TOKEN:
        return
    try:
        kategori = "TUMU" if bist_seans_acik_mi() else "Kripto"
        logger.info("Dip Avcısı tarama kapsamı: %s (BIST seansı %s)", kategori, "açık" if kategori == "TUMU" else "kapalı")
        sonuclar = await asyncio.to_thread(firsat_evrenini_tara, kategori, TARAMA_ZAMAN_DILIMI, True)
        mesaj = firsat_listesi_mesaji("☀️ Günaydın! BIST & Kripto Sabah Fırsat Özeti", sonuclar, 3)
        hedefler = set()
        if TELEGRAM_CHAT_ID:
            hedefler.add(TELEGRAM_CHAT_ID)
        with db_baglan() as db:
            for row in db.fetchall("SELECT telegram_chat_id FROM profiller WHERE telegram_chat_id IS NOT NULL"):
                if row["telegram_chat_id"]:
                    hedefler.add(str(row["telegram_chat_id"]).strip())
        for cid in hedefler:
            await telegram_direkt_mesaj_gonder(mesaj, chat_id=cid)
    except Exception as e:
        logger.error("Sabah özeti gönderilirken hata: %s", e)


async def gun_sonu_raporu_gonder():
    """Hafta içi 18:20 (TR) BIST kapanışı sonrası gün sonu portföy + yarının dip adaylarını gönderir."""
    if not TELEGRAM_BOT_TOKEN:
        return
    try:
        bist_sonuclar = await asyncio.to_thread(firsat_evrenini_tara, "BIST", "1h", True)
        yarinin_adaylari = firsat_listesi_mesaji("🌙 BIST Gün Sonu — Yarın İzlenecek En İyi 3 Dip", bist_sonuclar, 3)

        with db_baglan() as db:
            profiller = db.fetchall("SELECT ad, telegram_chat_id FROM profiller")

        gonderilen = set()
        for p in profiller:
            cid = (p.get("telegram_chat_id") or "").strip() or TELEGRAM_CHAT_ID
            if not cid or cid in gonderilen:
                continue
            gonderilen.add(cid)

            pozlar = pozisyonlari_yukle(p["ad"])
            poz_satirlari = []
            for poz in pozlar:
                analiz = await asyncio.to_thread(tek_sembol_analiz, poz["sembol"], poz["piyasa"], "1h")
                guncel = analiz.get("fiyat") if "hata" not in analiz else None
                zengin, _ = pozisyon_durumu_degerlendir(poz, guncel, analiz)
                para = "₺" if poz["sembol"].endswith(".IS") else "$"
                ky = zengin["kar_yuzde"]
                poz_satirlari.append(f"• <b>{poz['sembol']}</b>: {guncel} {para} ({'+' if (ky or 0) >= 0 else ''}%{ky}) — {zengin['durum']}")

            poz_blok = ("🎯 <b>Açık Pozisyonlar Gün Sonu:</b>\n" + "\n".join(poz_satirlari) + "\n\n") if poz_satirlari else ""
            await telegram_direkt_mesaj_gonder(poz_blok + yarinin_adaylari, chat_id=cid, klavye_goster=True)

        logger.info("18:20 BIST Gün Sonu raporu gönderildi.")
    except Exception as e:
        logger.error("Gün sonu raporu gönderilirken hata: %s", e)


def haftalik_rapor_olustur(profil: str) -> str:
    """Son 7 günde kapanan işlemlerin haftalık performans ve strateji özetini hazırlar."""
    sinir = (simdi_tr() - timedelta(days=7)).strftime("%Y-%m-%d %H:%M")
    with db_baglan() as db:
        kayitlar = db.fetchall(
            "SELECT * FROM kapanan_islemler WHERE profil = ? AND kapanis_zamani >= ? ORDER BY id DESC",
            (profil, sinir),
        )
    if not kayitlar:
        return (
            f"📊 <b>Haftalık Performans Raporu ({profil})</b>\n"
            f"Son 7 günde kapanmış işlemin bulunmuyor. Açık pozisyonlarını görmek için /portfoy yazabilirsin."
        )
    toplam = len(kayitlar)
    karli = sum(1 for r in kayitlar if float(r["getiri_yuzde"]) > 0)
    basari = round((karli / toplam) * 100)
    ort = round(sum(float(r["getiri_yuzde"]) for r in kayitlar) / toplam, 2)
    en_iyi = max(kayitlar, key=lambda r: float(r["getiri_yuzde"]))
    en_kotu = min(kayitlar, key=lambda r: float(r["getiri_yuzde"]))
    tl_kar = round(sum(float(r["kar_tutari"]) for r in kayitlar if r.get("kar_tutari") is not None and r["sembol"].endswith(".IS")), 2)
    usd_kar = round(sum(float(r["kar_tutari"]) for r in kayitlar if r.get("kar_tutari") is not None and not r["sembol"].endswith(".IS")), 2)

    satirlar = [
        f"📊 <b>Haftalık Performans Raporu ({profil})</b>",
        f"📅 <b>Son 7 Gün:</b> {toplam} işlem | Başarı: <b>%{basari} ({karli}/{toplam})</b>",
        f"📈 <b>Ortalama Getiri:</b> {'+' if ort >= 0 else ''}%{ort}",
    ]
    if tl_kar != 0:
        satirlar.append(f"🇹🇷 <b>Net BIST Kâr/Zarar:</b> {'+' if tl_kar >= 0 else ''}{tl_kar} ₺")
    if usd_kar != 0:
        satirlar.append(f"💵 <b>Net Kripto/ABD Kâr/Zarar:</b> {'+' if usd_kar >= 0 else ''}{usd_kar} $")
    satirlar.extend([
        f"🏆 <b>En İyi İşlem:</b> {en_iyi['sembol']} ({'+' if en_iyi['getiri_yuzde'] >= 0 else ''}%{en_iyi['getiri_yuzde']})",
        f"⚠️ <b>En Zayıf İşlem:</b> {en_kotu['sembol']} ({'+' if en_kotu['getiri_yuzde'] >= 0 else ''}%{en_kotu['getiri_yuzde']})",
    ])
    return "\n".join(satirlar)


async def haftalik_performans_raporu_gonder():
    """Her Pazar saat 20:00 TR'de haftalık kâr ve strateji raporunu Telegram'a gönderir."""
    try:
        with db_baglan() as db:
            profiller = db.fetchall("SELECT ad, telegram_chat_id FROM profiller")
        gonderilen_chatler: set[str] = set()
        for p in profiller:
            chat_id = (p.get("telegram_chat_id") or "").strip() or (TELEGRAM_CHAT_ID if p["ad"] == VARSAYILAN_PROFIL else "")
            if not chat_id or chat_id in gonderilen_chatler:
                continue
            gonderilen_chatler.add(chat_id)
            rapor = haftalik_rapor_olustur(p["ad"])
            await telegram_direkt_mesaj_gonder(rapor, chat_id=chat_id, klavye_goster=True)
    except Exception as e:
        logger.error("Haftalık performans raporu gönderilirken hata: %s", e)


async def pozisyon_alarmlarini_kontrol_et(zaman_dilimi: str):
    """Tüm profillerin pozisyonlarını kontrol eder ve her kullanıcının kendi Telegram'ına atar."""
    pozisyonlar = pozisyonlari_yukle(profil=None)
    for poz in pozisyonlar:
        analiz = await asyncio.to_thread(tek_sembol_analiz, poz["sembol"], poz["piyasa"], zaman_dilimi)
        if "hata" in analiz:
            continue
        fiyat = analiz["fiyat"]
        zengin, degisti = pozisyon_durumu_degerlendir(poz, fiyat, analiz)
        if degisti:
            pozisyon_zirve_guncelle(poz["profil"], poz["sembol"], zengin["en_yuksek_fiyat"])

        hedef_chat = profil_chat_id_bul(poz["profil"])
        para = "₺" if poz["sembol"].endswith(".IS") else "$"
        kar_yuzde, kar_t = zengin["kar_yuzde"], zengin["kar_tutari"]
        tutar_str = f" / {'+' if kar_t >= 0 else ''}{kar_t} {para}" if kar_t is not None else ""
        durum = zengin["durum"]

        sat_butonu = {
            "inline_keyboard": [
                [
                    {"text": "½ Yarısını Sattım (Stop→Maliyet)", "callback_data": f"HALF:{poz['sembol']}"},
                    {"text": "✅ Tamamını Sattım", "callback_data": f"SELL:{poz['sembol']}"},
                ]
            ]
        }

        anahtar = (poz["profil"], poz["sembol"])
        # Tavan bozulma kontrolü: Daha önce tavan görüp tavandan %2+ geri çekildiyse ACİL SAT!
        if anahtar in tavan_gordu_kayit and fiyat <= tavan_gordu_kayit[anahtar] * 0.98:
            tavan_f = tavan_gordu_kayit.pop(anahtar)
            mesaj = (
                f"🚨 <b>TAVAN BOZULDU — HEMEN SATIŞ DEĞERLENDİR!</b> ({poz['profil']})\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"🔥 <b>Tavan Seviyesi:</b> {tavan_f} {para} → <b>Güncel:</b> {fiyat} {para}\n"
                f"💰 <b>Toplam Kâr:</b> {'+' if (kar_yuzde or 0) >= 0 else ''}%{kar_yuzde}{tutar_str}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_TAVAN_BOZULDU", mesaj, chat_id=hedef_chat, ozel_butonlar=sat_butonu)
            continue

        if durum == "TAVAN / ZİRVE (SATIŞ DEĞERLENDİR)":
            tavan_gordu_kayit[anahtar] = max(tavan_gordu_kayit.get(anahtar, 0.0), float(fiyat))
            mesaj = (
                f"🔥 <b>TAVAN / SERT YÜKSELİŞ YAKALANDI!</b> ({poz['profil']})\n"
                f"📌 <b>Sembol:</b> {poz['sembol']} (Günlük: +%{analiz.get('gunluk_degisim')})\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Toplam Kâr: {'+' if (kar_yuzde or 0) >= 0 else ''}%{kar_yuzde}{tutar_str})\n"
                f"<i>Tavanda kilitli kalırsa taşıyabilirsin; %2 bozulursa anında acil SAT uyarısı atacağım.</i>"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_TAVAN", mesaj, chat_id=hedef_chat, ozel_butonlar=sat_butonu)
        elif durum == "TEPE UYARISI (SAT)":
            mesaj = (
                f"🔴 <b>TEPE SİNYALİ — SATIŞ UYARISI!</b> ({poz['profil']})\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Kâr: +%{kar_yuzde}{tutar_str})\n"
                f"📊 <b>RSI:</b> {analiz.get('rsi')} ({analiz.get('sinyal')})"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_TEPE", mesaj, chat_id=hedef_chat, ozel_butonlar=sat_butonu)
        elif durum == "İZ SÜREN STOP (KÂRI KİLİTLE / SAT)":
            mesaj = (
                f"🔒 <b>İZ SÜREN STOP TETİKLENDİ (SAT)!</b> ({poz['profil']})\n"
                f"📌 <b>Sembol:</b> {poz['sembol']} | 📈 Zirve: {zengin['en_yuksek_fiyat']} {para}\n"
                f"💰 <b>Güncel:</b> {fiyat} {para} (Kâr: +%{kar_yuzde}{tutar_str})\n"
                f"🛑 <b>İz Süren (-%{zengin['iz_suren_yuzde']}):</b> {zengin['iz_suren_stop']} {para}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_TRAILING", mesaj, chat_id=hedef_chat, ozel_butonlar=sat_butonu)
        elif durum == "2. HEDEF GELDİ (SAT)":
            mesaj = f"🚀 <b>2. HEDEF GELDİ (SAT)!</b> ({poz['profil']})\n📌 {poz['sembol']} @ {fiyat} {para} (+%{kar_yuzde}{tutar_str})"
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_HEDEF_2", mesaj, chat_id=hedef_chat, ozel_butonlar=sat_butonu)
        elif durum == "1. HEDEF GELDİ (KÂR AL)":
            mesaj = f"🎯 <b>1. HEDEF GELDİ (KÂR AL)!</b> ({poz['profil']})\n📌 {poz['sembol']} @ {fiyat} {para} (+%{kar_yuzde}{tutar_str})"
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_HEDEF_1", mesaj, chat_id=hedef_chat, ozel_butonlar=sat_butonu)
        elif durum == "STOP-LOSS TETİKLENDİ":
            mesaj = f"🛑 <b>STOP-LOSS TETİKLENDİ!</b> ({poz['profil']})\n📌 {poz['sembol']} @ {fiyat} {para} (%{kar_yuzde}{tutar_str})"
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_STOP", mesaj, chat_id=hedef_chat, ozel_butonlar=sat_butonu)
        elif zengin.get("olu_sermaye"):
            gun = zengin.get("bekleme_gunu", 5)
            olu_buton = {
                "inline_keyboard": [
                    [
                        {"text": "✅ Pozisyonu Kapat", "callback_data": f"SELL:{poz['sembol']}"},
                        {"text": "🔍 Yeni Dip Fırsatları", "callback_data": "CMD:/dip"},
                    ]
                ]
            }
            mesaj = (
                f"💤 <b>ÖLÜ SERMAYE UYARISI!</b> ({poz['profil']})\n"
                f"📌 <b>Sembol:</b> {poz['sembol']} | ⏳ <b>Bekleme:</b> {gun} gün\n"
                f"💰 <b>Güncel:</b> {fiyat} {para} ({'+' if (kar_yuzde or 0) >= 0 else ''}%{kar_yuzde}{tutar_str})\n"
                f"<i>{gun} gündür ±%2 bandında yatay kalıyor. Sermayeyi daha güçlü bir dip fırsatına kaydırmayı değerlendirebilirsin.</i>"
            )
            await telegram_ham_mesaj_gonder(
                poz["sembol"],
                "POZ_OLU_SERMAYE",
                mesaj,
                chat_id=hedef_chat,
                ozel_butonlar=olu_buton,
                cooldown_saniye=86400,
            )


def piyasa_freni_aktif_mi(sembol: str, piyasa: str) -> bool:
    """BIST 100 veya BTC sert düşüş trendindeyken dip bildirim eşiğini sıkılaştırır."""
    try:
        rejim = piyasa_rejimini_getir(zorla=False)
        if sembol.endswith(".IS"):
            b = rejim.get("bist100") or {}
            return b.get("trend") == "DÜŞÜŞ" or float(b.get("degisim") or 0) <= -1.8
        if piyasa == "Kripto":
            c = rejim.get("btc") or {}
            return c.get("trend") == "DÜŞÜŞ" or float(c.get("degisim") or 0) <= -3.0
    except Exception:
        pass
    return False


def alim_bildirimine_uygun_mu(item: dict) -> bool:
    """Sadece Skor 90+, RSI <= 38, dönüş onaylı, habersiz/dirençsiz ve piyasa rejimine uyan sinyallere izin verir."""
    if "hata" in item or item.get("dusen_bicak") or item.get("zayif_karne") or item.get("direnc_duvari") or item.get("haber_uyarisi"):
        return False
    sinyal = item.get("sinyal", "")
    skor = int(item.get("skor") or 0)
    rsi = float(item.get("rsi") if item.get("rsi") is not None else 50.0)
    sembol = item.get("sembol", "")
    piyasa = item.get("piyasa", "Hisse")

    if sinyal == "GÜÇLÜ SAT (TEPE)":
        return True
    if sinyal != "GÜÇLÜ AL (DİP)" or not item.get("donus_onayi", True):
        return False
    if rsi > 38.0:
        return False
    if sembol.endswith(".IS") and bist_acilis_gurultusu_mu():
        return False

    # ABD hisseleri için ekstra sıkı filtre (canlı veride yüksek stop riski)
    if piyasa == "Hisse" and not sembol.endswith(".IS"):
        return skor >= 90 and rsi <= 35.0 and (bool(item.get("altin_dip")) or item.get("uyumsuzluk") == "POZİTİF")

    # Piyasa freni (XU100 veya BTC düşüş trendindeyken)
    if piyasa_freni_aktif_mi(sembol, piyasa):
        if piyasa == "Kripto":
            return skor >= 92 and rsi <= 32.0 and (bool(item.get("altin_dip")) or item.get("uyumsuzluk") == "POZİTİF")
        return skor >= 90 and (bool(item.get("altin_dip")) or item.get("uyumsuzluk") == "POZİTİF")

    return skor >= 90 or (rsi <= 28.0 and skor >= 82)


async def arka_plan_taramasi():
    logger.info("Otomatik arka plan taraması başlatıldı (zaman dilimi: %s)...", TARAMA_ZAMAN_DILIMI)
    try:
        with db_baglan() as db:
            profiller = [r["ad"] for r in db.fetchall("SELECT ad FROM profiller")]

        for p_ad in profiller:
            sonuclar = await asyncio.to_thread(tum_sembolleri_tara, TARAMA_ZAMAN_DILIMI, p_ad)
            hedef_chat = profil_chat_id_bul(p_ad)
            for item in sonuclar:
                if alim_bildirimine_uygun_mu(item):
                    await telegram_bildirim_gonder(item, chat_id=hedef_chat)

        await pozisyon_alarmlarini_kontrol_et(TARAMA_ZAMAN_DILIMI)
        await fiyat_alarmlarini_kontrol_et(TARAMA_ZAMAN_DILIMI)
    except Exception as e:
        logger.error("Arka plan taraması sırasında hata: %s", e)


async def piyasa_dip_avcisi():
    """Her 15 dakikada bir tüm BIST 30 + 20 Kripto + 10 ABD evrenini tarar; güçlü dip bulunca Telegram atar."""
    if not TELEGRAM_BOT_TOKEN:
        return
    kategori = "TUMU" if bist_seans_acik_mi() else "Kripto"
    logger.info("Otomatik Piyasa Dip Avcısı başlatıldı (kapsam: %s)...", kategori)
    try:
        sonuclar = await asyncio.to_thread(firsat_evrenini_tara, kategori, TARAMA_ZAMAN_DILIMI, True)
        dipler = [
            x for x in sonuclar
            if "AL" in x.get("sinyal", "") and alim_bildirimine_uygun_mu(x)
        ]
        if not dipler:
            return

        hedefler = set()
        if TELEGRAM_CHAT_ID:
            hedefler.add(TELEGRAM_CHAT_ID)
        with db_baglan() as db:
            for row in db.fetchall("SELECT telegram_chat_id FROM profiller WHERE telegram_chat_id IS NOT NULL"):
                if row["telegram_chat_id"]:
                    hedefler.add(str(row["telegram_chat_id"]).strip())

        for item in dipler[:5]:  # Tur başına en güçlü en fazla 5 dip fırsatı
            for cid in hedefler:
                await telegram_bildirim_gonder(item, chat_id=cid)
    except Exception as e:
        logger.error("Piyasa Dip Avcısı hatası: %s", e)


@asynccontextmanager
async def lifespan(app: FastAPI):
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
        piyasa_dip_avcisi,
        trigger=IntervalTrigger(minutes=15),
        id="otomatik_piyasa_dip_avcisi",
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
    scheduler.add_job(
        gun_sonu_raporu_gonder,
        trigger=CronTrigger(day_of_week="mon-fri", hour=18, minute=20, timezone=TR_TZ),
        id="gun_sonu_raporu",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    scheduler.add_job(
        haftalik_performans_raporu_gonder,
        trigger=CronTrigger(day_of_week="sun", hour=20, minute=0, timezone=TR_TZ),
        id="haftalik_performans_raporu",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    scheduler.start()

    if TELEGRAM_BOT_TOKEN:
        telegram_dinleyici_gorevi = asyncio.create_task(telegram_komut_dinleyici())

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


app = FastAPI(title="Borsa & Kripto Sinyal Motoru", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/saglik")
def saglik_kontrolu():
    return {
        "durum": "aktif",
        "veritabani": "PostgreSQL (Bulut)" if postgres_aktif_mi() else f"SQLite ({DB_PATH})",
        "tarayici_aktif": scheduler.running,
        "tarama_araligi_dakika": TARAMA_ARALIGI_DAKIKA,
        "telegram_yapilandirildi": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
        "telegram_komut_dinleyici": bool(telegram_dinleyici_gorevi and not telegram_dinleyici_gorevi.done()),
        "zaman": simdi_tr().strftime("%Y-%m-%d %H:%M:%S"),
    }


@app.get("/profiller")
def profilleri_getir():
    """Kayıtlı kullanıcı profillerini döndürür (PIN değerini gizler, sadece korumalı bilgisini verir)."""
    veritabani_baslat()
    with db_baglan() as db:
        rows = db.fetchall("SELECT ad, gorunen_ad, telegram_chat_id, pin FROM profiller ORDER BY olusturma_zamani ASC")
    return {
        "veriler": [
            {
                "ad": r["ad"],
                "gorunen_ad": r["gorunen_ad"],
                "pin_korumali": bool(r["pin"]),
                "telegram_bagli": bool(r["telegram_chat_id"]),
            }
            for r in rows
        ]
    }


@app.post("/profil-ekle")
def profil_ekle(istek: ProfilIstek):
    veritabani_baslat()
    gorunen = istek.ad.strip()
    ad = profil_adi_temizle(gorunen)
    if not gorunen or len(ad) < 2:
        raise HTTPException(status_code=400, detail="Profil adı en az 2 karakter olmalıdır.")

    pg = postgres_aktif_mi()
    simdi = simdi_tr().strftime("%Y-%m-%d %H:%M:%S")
    with db_baglan() as db:
        var_mi = db.fetchone("SELECT 1 AS x FROM profiller WHERE ad = ?", (ad,))
        if var_mi:
            raise HTTPException(status_code=400, detail="Bu isimde bir profil zaten var.")
        db.execute(
            "INSERT INTO profiller (ad, gorunen_ad, telegram_chat_id, pin, olusturma_zamani) VALUES (?, ?, ?, ?, ?)",
            (ad, gorunen, (istek.telegram_chat_id or "").strip() or None, (istek.pin or "").strip() or None, simdi),
        )
        # Yeni profile varsayılan başlangıç sembollerini ekle
        sql = _insert_ignore_sql("profil_semboller", "profil, sembol, piyasa, eklenme_zamani", "?, ?, ?, ?", pg)
        for piyasa in ("Kripto", "Hisse"):
            for sembol in VARSAYILAN_SEMBOLLER[piyasa]:
                db.execute(sql, (ad, sembol, piyasa, simdi))
    return {"mesaj": f"{gorunen} profili oluşturuldu.", "ad": ad}


@app.get("/piyasa-ozeti")
def piyasa_ozeti(zorla: bool = False):
    return piyasa_rejimini_getir(zorla=zorla)


@app.post("/sembol-ekle")
def sembol_ekle(istek: SembolIstek, x_profil_pin: str | None = Header(default=None)):
    p_ad = profil_adi_temizle(istek.profil)
    profil_pin_dogrula(p_ad, x_profil_pin)
    sembol = istek.sembol.strip().upper()
    if istek.piyasa not in ["Kripto", "Hisse"]:
        raise HTTPException(status_code=400, detail="Piyasa 'Kripto' veya 'Hisse' olmalıdır.")
    if istek.piyasa == "Kripto" and "/" not in sembol:
        sembol = f"{sembol}/USDT"

    with db_baglan() as db:
        var_mi = db.fetchone(
            "SELECT 1 AS x FROM profil_semboller WHERE profil = ? AND sembol = ? AND piyasa = ?",
            (p_ad, sembol, istek.piyasa),
        )
        if var_mi:
            raise HTTPException(status_code=400, detail="Bu sembol zaten listede var.")
        db.execute(
            "INSERT INTO profil_semboller (profil, sembol, piyasa, eklenme_zamani) VALUES (?, ?, ?, ?)",
            (p_ad, sembol, istek.piyasa, simdi_tr().strftime("%Y-%m-%d %H:%M:%S")),
        )
    return {"mesaj": f"{sembol} eklendi.", "sembol": sembol}


@app.delete("/sembol-sil")
def sembol_sil(sembol: str, piyasa: str, profil: str = VARSAYILAN_PROFIL, x_profil_pin: str | None = Header(default=None)):
    p_ad = profil_adi_temizle(profil)
    profil_pin_dogrula(p_ad, x_profil_pin)
    with db_baglan() as db:
        cur = db.execute(
            "DELETE FROM profil_semboller WHERE profil = ? AND sembol = ? AND piyasa = ?",
            (p_ad, sembol, piyasa),
        )
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Sembol bulunamadı.")
    return {"mesaj": f"{sembol} silindi."}


@app.get("/sinyaller")
def tum_sinyalleri_getir(zaman_dilimi: str = "1h", profil: str = VARSAYILAN_PROFIL):
    sonuclar = tum_sembolleri_tara(zaman_dilimi=zaman_dilimi, profil=profil)
    return {"toplam": len(sonuclar), "veriler": sonuclar, "sektor_ozeti": sektor_dagilimi_hesapla(sonuclar)}


@app.get("/firsat-tara")
def firsatlari_tara(kategori: str = "TUMU", zaman_dilimi: str = "1h", zorla: bool = False):
    sonuclar = firsat_evrenini_tara(kategori=kategori, zaman_dilimi=zaman_dilimi, zorla=zorla)
    return {"toplam": len(sonuclar), "veriler": sonuclar}


@app.get("/sinyal-gecmisi")
def sinyal_gecmisini_getir(limit: int = 50):
    return sinyal_gecmisi_ozeti(limit=limit)


@app.get("/sanal-kasa")
def sanal_kasa_getir(limit: int = 50):
    return sanal_kasa_ozeti(limit=limit)


@app.get("/alarmlar")
def alarmlari_getir(profil: str = VARSAYILAN_PROFIL):
    veriler = alarmlari_yukle(profil=profil, sadece_aktif=True)
    return {"toplam": len(veriler), "veriler": veriler}


@app.post("/alarm-ekle")
def alarm_ekle(istek: FiyatAlarmIstek, x_profil_pin: str | None = Header(default=None)):
    p_ad = profil_adi_temizle(istek.profil)
    profil_pin_dogrula(p_ad, x_profil_pin)
    sembol = istek.sembol.strip().upper()
    yon = istek.yon.strip().upper()
    if yon not in ("USTUNDE", "ALTINDA"):
        raise HTTPException(status_code=400, detail="Yön 'USTUNDE' veya 'ALTINDA' olmalıdır.")
    if istek.hedef_fiyat <= 0:
        raise HTTPException(status_code=400, detail="Hedef fiyat pozitif olmalıdır.")

    with db_baglan() as db:
        if db.pg:
            row = db.fetchone(
                "INSERT INTO profil_alarmlari (profil, sembol, piyasa, hedef_fiyat, yon, aktif, olusturma_zamani) VALUES (?, ?, ?, ?, ?, 1, ?) RETURNING id",
                (p_ad, sembol, istek.piyasa, istek.hedef_fiyat, yon, simdi_tr().strftime("%Y-%m-%d %H:%M")),
            )
            alarm_id = row["id"] if row else None
        else:
            cur = db.execute(
                "INSERT INTO profil_alarmlari (profil, sembol, piyasa, hedef_fiyat, yon, aktif, olusturma_zamani) VALUES (?, ?, ?, ?, ?, 1, ?)",
                (p_ad, sembol, istek.piyasa, istek.hedef_fiyat, yon, simdi_tr().strftime("%Y-%m-%d %H:%M")),
            )
            alarm_id = cur.lastrowid
    return {"mesaj": f"{sembol} için fiyat alarmı kuruldu.", "id": alarm_id}


@app.delete("/alarm-sil")
def alarm_sil(alarm_id: int, profil: str = VARSAYILAN_PROFIL, x_profil_pin: str | None = Header(default=None)):
    p_ad = profil_adi_temizle(profil)
    profil_pin_dogrula(p_ad, x_profil_pin)
    with db_baglan() as db:
        cur = db.execute("DELETE FROM profil_alarmlari WHERE id = ? AND profil = ?", (alarm_id, p_ad))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Alarm bulunamadı.")
    return {"mesaj": "Alarm silindi."}


@app.get("/pozisyonlar")
def pozisyonlari_getir(zaman_dilimi: str = "1h", profil: str = VARSAYILAN_PROFIL):
    p_ad = profil_adi_temizle(profil)
    pozisyonlar = pozisyonlari_yukle(p_ad)
    sonuclar = []
    for poz in pozisyonlar:
        analiz = tek_sembol_analiz(poz["sembol"], poz["piyasa"], zaman_dilimi)
        guncel = analiz.get("fiyat") if "hata" not in analiz else None
        zengin, degisti = pozisyon_durumu_degerlendir(poz, guncel, analiz)
        if degisti:
            pozisyon_zirve_guncelle(p_ad, poz["sembol"], zengin["en_yuksek_fiyat"])
        sonuclar.append(zengin)
    return {"toplam": len(sonuclar), "veriler": sonuclar}


@app.post("/pozisyon-ekle")
def pozisyon_ekle(istek: PozisyonIstek, x_profil_pin: str | None = Header(default=None)):
    p_ad = profil_adi_temizle(istek.profil)
    profil_pin_dogrula(p_ad, x_profil_pin)
    sembol = istek.sembol.strip().upper()
    eklenme = simdi_tr().strftime("%Y-%m-%d %H:%M")

    with db_baglan() as db:
        var_mi = db.fetchone("SELECT 1 AS x FROM profil_pozisyonlar WHERE profil = ? AND sembol = ?", (p_ad, sembol))
        if var_mi:
            raise HTTPException(status_code=400, detail="Bu sembol zaten aldıklarım listesinde.")
        db.execute(
            """
            INSERT INTO profil_pozisyonlar
            (profil, sembol, piyasa, alis_fiyati, en_yuksek_fiyat, hedef_1, hedef_2, stop_loss, iz_suren_yuzde, yatirim_tutari, eklenme_zamani)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                p_ad,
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
    sek_ozet = sektor_dagilimi_hesapla(pozisyonlari_yukle(p_ad))
    return {"mesaj": f"{sembol} takibe alındı.", "sembol": sembol, "sektor_uyarilari": sek_ozet["uyarilar"]}


@app.post("/pozisyon-ek-alim")
def pozisyon_ek_alim(istek: PozisyonEkAlimIstek, x_profil_pin: str | None = Header(default=None)):
    p_ad = profil_adi_temizle(istek.profil)
    profil_pin_dogrula(p_ad, x_profil_pin)
    sembol = istek.sembol.strip().upper()
    try:
        sonuc = pozisyon_kademeli_ekle(
            profil=p_ad,
            sembol=sembol,
            ek_fiyat=istek.ek_fiyat,
            ek_tutar=istek.ek_tutar,
            hedef_1=istek.hedef_1,
            hedef_2=istek.hedef_2,
            stop_loss=istek.stop_loss,
        )
    except KeyError:
        raise HTTPException(status_code=404, detail="Pozisyon bulunamadı.")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
    return {"mesaj": f"{sembol} maliyet ortalaması güncellendi.", **sonuc}


@app.delete("/pozisyon-sil")
def pozisyon_sil(sembol: str, profil: str = VARSAYILAN_PROFIL, x_profil_pin: str | None = Header(default=None)):
    p_ad = profil_adi_temizle(profil)
    profil_pin_dogrula(p_ad, x_profil_pin)
    with db_baglan() as db:
        cur = db.execute("DELETE FROM profil_pozisyonlar WHERE profil = ? AND sembol = ?", (p_ad, sembol))
        if cur.rowcount == 0:
            raise HTTPException(status_code=404, detail="Pozisyon bulunamadı.")
    return {"mesaj": f"{sembol} pozisyonu kapatıldı."}


@app.get("/disa-aktar/csv")
def disa_aktar_csv(tur: str = "islemler", profil: str = VARSAYILAN_PROFIL):
    """Kapanan işlemleri veya sinyal geçmişini Excel uyumlu UTF-8 BOM CSV olarak indirir."""
    p_ad = profil_adi_temizle(profil)
    buf = io.StringIO()
    buf.write("\ufeff")  # Excel Türkçe karakter desteği için UTF-8 BOM
    yazici = csv.writer(buf, delimiter=";")

    with db_baglan() as db:
        if tur == "sinyaller":
            yazici.writerow(["Sembol", "Piyasa", "Sinyal", "Skor", "Giriş Fiyatı", "1. Hedef", "Stop-Loss", "RSI", "Durum", "Getiri (%)", "Tarih"])
            satirlar = db.fetchall("SELECT * FROM sinyal_gecmisi ORDER BY id DESC LIMIT 500")
            for s in satirlar:
                yazici.writerow([
                    s["sembol"], s["piyasa"], s["sinyal"], s.get("skor"), s["giris_fiyati"],
                    s.get("hedef_1"), s.get("stop_loss"), s.get("rsi"), s["durum"], s.get("getiri_yuzde"), s["zaman"]
                ])
            dosya_adi = f"sinyal-gecmisi-{simdi_tr().strftime('%Y%m%d')}.csv"
        else:
            yazici.writerow(["Profil", "Sembol", "Piyasa", "Sektör", "Alış Fiyatı", "Satış Fiyatı", "Getiri (%)", "Kâr/Zarar Tutarı", "İşlem Notu", "Kapanış Tarihi"])
            satirlar = db.fetchall("SELECT * FROM kapanan_islemler WHERE profil = ? ORDER BY id DESC LIMIT 500", (p_ad,))
            for k in satirlar:
                yazici.writerow([
                    k["profil"], k["sembol"], k["piyasa"], sektor_bul(k["sembol"], k["piyasa"]),
                    k["alis_fiyati"], k["satis_fiyati"], k["getiri_yuzde"], k.get("kar_tutari"),
                    k.get("not_metni") or "Tam Satış", k["kapanis_zamani"]
                ])
            dosya_adi = f"kar-defteri-{p_ad}-{simdi_tr().strftime('%Y%m%d')}.csv"

    return Response(
        content=buf.getvalue().encode("utf-8"),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": f'attachment; filename="{dosya_adi}"'},
    )


@app.post("/test-bildirim")
async def test_bildirimi_gonder(profil: str = VARSAYILAN_PROFIL, x_profil_pin: str | None = Header(default=None)):
    """Seçili profilin Telegram hesabına anlık bağlantı testi mesajı gönderir."""
    p_ad = profil_adi_temizle(profil)
    profil_pin_dogrula(p_ad, x_profil_pin)
    hedef_chat = profil_chat_id_bul(p_ad)
    if not TELEGRAM_BOT_TOKEN or not hedef_chat:
        raise HTTPException(
            status_code=400,
            detail=f"'{p_ad}' profili için Telegram botu veya Chat ID tanımlı değil.",
        )
    mesaj = (
        f"🔔 <b>TEST BİLDİRİMİ BAŞARILI!</b>\n"
        f"👤 <b>Profil:</b> {p_ad}\n"
        f"✅ Telegram bağlantın aktif. Güçlü dip, tavan ve satış alarmları bu sohbete anında düşecek.\n"
        f"🕒 <b>Saat (TR):</b> {simdi_tr().strftime('%H:%M:%S')}"
    )
    ok = await telegram_direkt_mesaj_gonder(mesaj, chat_id=hedef_chat, klavye_goster=True)
    if not ok:
        raise HTTPException(
            status_code=502,
            detail="Telegram mesajı gönderilemedi. Botu /start ile başlattığından ve Chat ID'nin doğru olduğundan emin ol.",
        )
    return {"mesaj": f"'{p_ad}' profiline test bildirimi gönderildi!", "profil": p_ad}
