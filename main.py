from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import asyncio
import json
import logging
import os

from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.interval import IntervalTrigger
import ccxt
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
import httpx
import pandas as pd
from pydantic import BaseModel
import yfinance as yf

# .env dosyasındaki ortam değişkenlerini yükle
load_dotenv()

# Loglama ayarları
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger("sinyal_motoru")

# Telegram ve tarayıcı yapılandırması
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "").strip()
TELEGRAM_COOLDOWN_SANIYE = int(os.getenv("TELEGRAM_COOLDOWN_SANIYE", "3600"))  # Varsayılan: 1 saat
TARAMA_ARALIGI_DAKIKA = int(os.getenv("TARAMA_ARALIGI_DAKIKA", "5"))  # Varsayılan: 5 dakika
TARAMA_ZAMAN_DILIMI = os.getenv("TARAMA_ZAMAN_DILIMI", "1h").strip() or "1h"

BILDIRIM_SINYALLERI = {"GÜÇLÜ AL (DİP)", "GÜÇLÜ SAT (TEPE)"}

# Spam engellemek için (sembol, sinyal) -> son bildirim zamanı kaydı
telegram_gonderim_gecmisi: dict[tuple[str, str], datetime] = {}

DOSYA_ADI = "semboller.json"
VARSAYILAN_SEMBOLLER = {
    "Kripto": ["BTC/USDT", "ETH/USDT", "SOL/USDT", "AVAX/USDT"],
    "Hisse": ["THYAO.IS", "ASELS.IS", "EREGL.IS", "AAPL"],
}

exchange = ccxt.binance()
scheduler = AsyncIOScheduler()


def sembolleri_yukle() -> dict:
    """Takip listesini semboller.json dosyasından yükler, yoksa varsayılanı oluşturur."""
    if not os.path.exists(DOSYA_ADI):
        varsayilan = {k: list(v) for k, v in VARSAYILAN_SEMBOLLER.items()}
        sembolleri_kaydet(varsayilan)
        return varsayilan
    with open(DOSYA_ADI, "r", encoding="utf-8") as f:
        return json.load(f)


def sembolleri_kaydet(veri: dict):
    """Takip listesini semboller.json dosyasına kaydeder."""
    with open(DOSYA_ADI, "w", encoding="utf-8") as f:
        json.dump(veri, f, ensure_ascii=False, indent=2)


class SembolIstek(BaseModel):
    sembol: str
    piyasa: str  # "Kripto" veya "Hisse"


def indikatorleri_hesapla(df: pd.DataFrame) -> pd.DataFrame:
    """RSI (14) ve Bollinger Bantları (20, 2) göstergelerini hesaplar."""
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
    return df


def sinyal_uret(sembol: str, piyasa: str, df: pd.DataFrame) -> dict:
    """Hesaplanan göstergelere göre AL/SAT/NÖTR sinyali üretir."""
    if df is None or len(df) < 20:
        raise ValueError("İndikatör hesaplamak için yeterli mum verisi yok (en az 20 mum gerekli).")

    df = indikatorleri_hesapla(df.copy())
    son = df.iloc[-1]

    if pd.isna(son["rsi"]) or pd.isna(son["bb_lower"]) or pd.isna(son["bb_upper"]):
        raise ValueError("İndikatör değerleri hesaplanamadı (eksik veri).")

    fiyat = round(float(son["close"]), 2)
    rsi = round(float(son["rsi"]), 2)
    bb_alt = float(son["bb_lower"])
    bb_ust = float(son["bb_upper"])

    if rsi <= 30 and fiyat <= bb_alt * 1.01:
        sinyal = "GÜÇLÜ AL (DİP)"
        hedef = round(fiyat * 1.05, 2)
        stop_loss = round(fiyat * 0.97, 2)
    elif rsi <= 35:
        sinyal = "AL BÖLGESİ"
        hedef = round(fiyat * 1.04, 2)
        stop_loss = round(fiyat * 0.98, 2)
    elif rsi >= 70 and fiyat >= bb_ust * 0.99:
        sinyal = "GÜÇLÜ SAT (TEPE)"
        hedef = None
        stop_loss = None
    elif rsi >= 65:
        sinyal = "SAT BÖLGESİ"
        hedef = None
        stop_loss = None
    else:
        sinyal = "NÖTR"
        hedef = None
        stop_loss = None

    return {
        "sembol": sembol,
        "piyasa": piyasa,
        "fiyat": fiyat,
        "rsi": rsi,
        "sinyal": sinyal,
        "hedef_fiyat": hedef,
        "stop_loss": stop_loss,
        "zaman": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def tum_sembolleri_tara(zaman_dilimi: str = "1h") -> list[dict]:
    """Kripto ve Hisse takip listesindeki tüm sembolleri tek tek tarar."""
    veri = sembolleri_yukle()
    sonuclar = []

    for sembol in veri.get("Kripto", []):
        try:
            ohlcv = exchange.fetch_ohlcv(sembol, timeframe=zaman_dilimi, limit=100)
            if not ohlcv:
                raise ValueError("Borsadan veri alınamadı.")
            df = pd.DataFrame(ohlcv, columns=["time", "open", "high", "low", "close", "volume"])
            sonuclar.append(sinyal_uret(sembol, "Kripto", df))
        except Exception as e:
            logger.warning("Kripto tarama hatası (%s): %s", sembol, e)
            sonuclar.append({"sembol": sembol, "piyasa": "Kripto", "hata": str(e)})

    for sembol in veri.get("Hisse", []):
        try:
            ticker = yf.Ticker(sembol)
            df = ticker.history(period="1mo", interval=zaman_dilimi)
            if not df.empty:
                df = df.rename(columns={"Close": "close"})
                sonuclar.append(sinyal_uret(sembol, "Hisse", df))
            else:
                sonuclar.append({"sembol": sembol, "piyasa": "Hisse", "hata": "Veri bulunamadı"})
        except Exception as e:
            logger.warning("Hisse tarama hatası (%s): %s", sembol, e)
            sonuclar.append({"sembol": sembol, "piyasa": "Hisse", "hata": str(e)})

    return sonuclar


def cooldown_aktif_mi(sembol: str, sinyal: str, simdi: datetime | None = None) -> bool:
    """Aynı sembol ve sinyal için soğuma süresinin (cooldown) dolup dolmadığını kontrol eder."""
    simdi = simdi or datetime.now()
    son_gonderim = telegram_gonderim_gecmisi.get((sembol, sinyal))
    if son_gonderim is None:
        return False
    return (simdi - son_gonderim) < timedelta(seconds=TELEGRAM_COOLDOWN_SANIYE)


def telegram_mesaji_hazirla(veri: dict) -> str:
    """Telegram bildirimi için okunaklı HTML mesaj metni oluşturur."""
    para_birimi = "₺" if veri["sembol"].endswith(".IS") else "$"
    ikon = "🟢" if "AL" in veri["sinyal"] else "🔴"

    satirlar = [
        f"{ikon} <b>{veri['sinyal']}</b>",
        f"📌 <b>Sembol:</b> {veri['sembol']} ({veri['piyasa']})",
        f"💰 <b>Fiyat:</b> {veri['fiyat']} {para_birimi}",
        f"📊 <b>RSI (14):</b> {veri['rsi']}",
    ]

    if veri.get("hedef_fiyat") is not None:
        satirlar.append(f"🎯 <b>Hedef (Kâr Al):</b> {veri['hedef_fiyat']} {para_birimi}")
    if veri.get("stop_loss") is not None:
        satirlar.append(f"🛑 <b>Stop-Loss:</b> {veri['stop_loss']} {para_birimi}")

    satirlar.append(f"🕒 <b>Zaman:</b> {veri['zaman']}")
    return "\n".join(satirlar)


async def telegram_bildirim_gonder(veri: dict) -> bool:
    """Güçlü sinyalleri soğuma süresi kontrolüyle Telegram Bot API üzerinden gönderir."""
    sembol = veri["sembol"]
    sinyal = veri["sinyal"]

    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        logger.warning(
            "Telegram bildirim ayarları eksik (.env içinde TELEGRAM_BOT_TOKEN ve TELEGRAM_CHAT_ID tanımlanmalı). Sinyal atlandı: %s - %s",
            sembol,
            sinyal,
        )
        return False

    if cooldown_aktif_mi(sembol, sinyal):
        logger.info("Soğuma süresi aktif, bildirim atlandı: %s (%s)", sembol, sinyal)
        return False

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": telegram_mesaji_hazirla(veri),
        "parse_mode": "HTML",
    }

    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            yanit = await client.post(url, json=payload)
            yanit.raise_for_status()

        telegram_gonderim_gecmisi[(sembol, sinyal)] = datetime.now()
        logger.info("Telegram bildirimi gönderildi: %s (%s)", sembol, sinyal)
        return True
    except Exception as e:
        logger.error("Telegram bildirimi gönderilemedi (%s): %s", sembol, e)
        return False


async def arka_plan_taramasi():
    """Her 5 dakikada bir tüm takip listesini tarar ve güçlü sinyallerde Telegram bildirimi gönderir."""
    logger.info("Otomatik arka plan taraması başlatıldı (zaman dilimi: %s)...", TARAMA_ZAMAN_DILIMI)
    try:
        # Senkron API çağrılarını event loop'u bloklamadan ayrı iş parçacığında çalıştır
        sonuclar = await asyncio.to_thread(tum_sembolleri_tara, TARAMA_ZAMAN_DILIMI)

        guclu_sinyal_sayisi = 0
        for item in sonuclar:
            if "hata" in item:
                continue
            if item.get("sinyal") in BILDIRIM_SINYALLERI:
                guclu_sinyal_sayisi += 1
                await telegram_bildirim_gonder(item)

        logger.info(
            "Arka plan taraması tamamlandı. Toplam: %d sembol, Güçlü sinyal: %d",
            len(sonuclar),
            guclu_sinyal_sayisi,
        )
    except Exception as e:
        logger.error("Arka plan taraması sırasında beklenmeyen hata: %s", e)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Uygulama açılışında arka plan tarayıcısını başlatır, kapanışta güvenle durdurur."""
    scheduler.add_job(
        arka_plan_taramasi,
        trigger=IntervalTrigger(minutes=TARAMA_ARALIGI_DAKIKA),
        id="otomatik_sinyal_tarayici",
        replace_existing=True,
        max_instances=1,
        coalesce=True,
    )
    scheduler.start()
    logger.info(
        "Arka plan tarayıcısı başlatıldı (her %d dakikada bir, soğuma süresi: %d sn).",
        TARAMA_ARALIGI_DAKIKA,
        TELEGRAM_COOLDOWN_SANIYE,
    )
    try:
        yield
    finally:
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
    """Sunucu ve arka plan zamanlayıcısının durumunu döndürür (Render health check için)."""
    return {
        "durum": "aktif",
        "tarayici_aktif": scheduler.running,
        "tarama_araligi_dakika": TARAMA_ARALIGI_DAKIKA,
        "telegram_yapilandirildi": bool(TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID),
        "zaman": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


@app.post("/sembol-ekle")
def sembol_ekle(istek: SembolIstek):
    veri = sembolleri_yukle()
    sembol = istek.sembol.strip().upper()

    if istek.piyasa not in ["Kripto", "Hisse"]:
        raise HTTPException(status_code=400, detail="Piyasa 'Kripto' veya 'Hisse' olmalıdır.")

    # Kripto için /USDT unutulursa otomatik ekle
    if istek.piyasa == "Kripto" and "/" not in sembol:
        sembol = f"{sembol}/USDT"

    if sembol in veri[istek.piyasa]:
        raise HTTPException(status_code=400, detail="Bu sembol zaten listede var.")

    veri[istek.piyasa].append(sembol)
    sembolleri_kaydet(veri)
    return {"mesaj": f"{sembol} eklendi.", "sembol": sembol}


@app.delete("/sembol-sil")
def sembol_sil(sembol: str, piyasa: str):
    veri = sembolleri_yukle()
    if piyasa in veri and sembol in veri[piyasa]:
        veri[piyasa].remove(sembol)
        sembolleri_kaydet(veri)
        return {"mesaj": f"{sembol} silindi."}
    raise HTTPException(status_code=404, detail="Sembol bulunamadı.")


@app.get("/sinyaller")
def tum_sinyalleri_getir(zaman_dilimi: str = "1h"):
    sonuclar = tum_sembolleri_tara(zaman_dilimi=zaman_dilimi)
    return {"toplam": len(sonuclar), "veriler": sonuclar}
