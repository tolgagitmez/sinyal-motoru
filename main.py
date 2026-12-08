from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
import asyncio
import json
import logging
import os
import time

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
TELEGRAM_COOLDOWN_SANIYE = int(os.getenv("TELEGRAM_COOLDOWN_SANIYE", "3600"))
TARAMA_ARALIGI_DAKIKA = int(os.getenv("TARAMA_ARALIGI_DAKIKA", "5"))
TARAMA_ZAMAN_DILIMI = os.getenv("TARAMA_ZAMAN_DILIMI", "1h").strip() or "1h"

BILDIRIM_SINYALLERI = {"GÜÇLÜ AL (DİP)", "GÜÇLÜ SAT (TEPE)"}

# Spam engellemek için (sembol, olay) -> son bildirim zamanı kaydı
telegram_gonderim_gecmisi: dict[tuple[str, str], datetime] = {}

# Fırsat tarayıcısı için 2 dakikalık bellek içi önbellek
FIRSAT_CACHE: dict[tuple[str, str], tuple[float, list[dict]]] = {}
FIRSAT_CACHE_SANIYE = 120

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


def pozisyonlari_yukle() -> list[dict]:
    """Kullanıcının aldığı pozisyonları pozisyonlar.json dosyasından yükler."""
    if not os.path.exists(POZISYON_DOSYASI):
        return []
    with open(POZISYON_DOSYASI, "r", encoding="utf-8") as f:
        return json.load(f)


def pozisyonlari_kaydet(liste: list[dict]):
    """Kullanıcının aldığı pozisyonları pozisyonlar.json dosyasına kaydeder."""
    with open(POZISYON_DOSYASI, "w", encoding="utf-8") as f:
        json.dump(liste, f, ensure_ascii=False, indent=2)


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

    # MACD (12, 26, 9)
    ema12 = df["close"].ewm(span=12, adjust=False).mean()
    ema26 = df["close"].ewm(span=26, adjust=False).mean()
    df["macd"] = ema12 - ema26
    df["macd_signal"] = df["macd"].ewm(span=9, adjust=False).mean()
    df["macd_hist"] = df["macd"] - df["macd_signal"]

    # Trend (EMA 50 ve EMA 200)
    df["ema50"] = df["close"].ewm(span=50, adjust=False).mean()
    df["ema200"] = df["close"].ewm(span=200, adjust=False).mean()

    # ATR (14) - Oynaklık bazlı dinamik hedef ve stop-loss için
    high = df["high"] if "high" in df.columns else df["close"]
    low = df["low"] if "low" in df.columns else df["close"]
    prev_close = df["close"].shift(1)
    tr = pd.concat(
        [(high - low).abs(), (high - prev_close).abs(), (low - prev_close).abs()],
        axis=1,
    ).max(axis=1)
    df["atr"] = tr.ewm(alpha=1 / 14, adjust=False).mean()

    # Hacim oranı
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

    # Pozitif uyumsuzluk: Fiyat daha düşük dip yaparken RSI daha yüksek dip yapıyorsa
    if son["close"].min() < ilk["close"].min() * 0.998 and son["rsi"].min() > ilk["rsi"].min() + 2.0 and float(son["rsi"].iloc[-1]) <= 45:
        return "POZİTİF"

    # Negatif uyumsuzluk: Fiyat daha yüksek tepe yaparken RSI daha düşük tepe yapıyorsa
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
    son_giris_idx = -10  # Üst üste aynı bölgeden birden fazla işlem sayma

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
    ema50 = float(son["ema50"])
    atr = float(son["atr"]) if not pd.isna(son["atr"]) and float(son["atr"]) > 0 else ham_fiyat * 0.02
    macd_hist = float(son["macd_hist"])
    onceki_hist = float(onceki["macd_hist"]) if not pd.isna(onceki["macd_hist"]) else macd_hist
    vol_ratio = float(son["vol_ratio"]) if not pd.isna(son["vol_ratio"]) else 1.0

    uyumsuzluk = uyumsuzluk_tespit_et(df)
    mtf = ust_zaman_dilimi_analizi(df)
    backtest = mini_backtest_hesapla(df)

    # Fırsat / Güven Skoru (0 - 100) ve Türkçe açıklamalar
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

    # ATR bazlı dinamik hedefler ve stop-loss
    dinamik_stop = ham_fiyat - max(ham_fiyat * 0.015, min(atr * 1.5, ham_fiyat * 0.12))
    dinamik_hedef_1 = max(ham_fiyat + max(ham_fiyat * 0.025, atr * 2.0), bb_orta)
    dinamik_hedef_2 = max(dinamik_hedef_1 + max(ham_fiyat * 0.02, atr * 1.5), bb_ust)

    if rsi <= 30 and ham_fiyat <= bb_alt * 1.01:
        # Düşen bıçak koruması: üst zaman dilimi çok sert düşüyorsa ve uyumsuzluk yoksa temkinli ol
        if mtf["dusen_bicak"] and uyumsuzluk != "POZİTİF":
            sinyal = "AL BÖLGESİ"
        else:
            sinyal = "GÜÇLÜ AL (DİP)"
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
        "zaman": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }


def tek_sembol_analiz(sembol: str, piyasa: str, zaman_dilimi: str = "1h") -> dict:
    """Tek bir kripto veya hisse sembolünü çeker ve analiz eder (hata olursa izole eder)."""
    try:
        if piyasa == "Kripto":
            ohlcv = exchange.fetch_ohlcv(sembol, timeframe=zaman_dilimi, limit=180)
            if not ohlcv:
                raise ValueError("Borsadan veri alınamadı.")
            df = pd.DataFrame(ohlcv, columns=["time", "open", "high", "low", "close", "volume"])
            return sinyal_uret(sembol, "Kripto", df)
        else:
            ticker = yf.Ticker(sembol)
            period = "6mo" if zaman_dilimi in ("4h", "1d") else "2mo"
            df = ticker.history(period=period, interval=zaman_dilimi)
            if df.empty:
                return {"sembol": sembol, "piyasa": piyasa, "hata": "Veri bulunamadı"}
            df = df.rename(columns={"High": "high", "Low": "low", "Close": "close", "Volume": "volume"})
            return sinyal_uret(sembol, piyasa, df)
    except Exception as e:
        logger.warning("%s tarama hatası (%s): %s", piyasa, sembol, e)
        return {"sembol": sembol, "piyasa": piyasa, "hata": str(e)}


def tum_sembolleri_tara(zaman_dilimi: str = "1h") -> list[dict]:
    """Takip listesindeki tüm sembolleri paralel olarak tarar."""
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
    with ThreadPoolExecutor(max_workers=10) as havuz:
        future_map = {
            havuz.submit(tek_sembol_analiz, s, p, zaman_dilimi): (s, p)
            for s, p in gorevler
        }
        for fut in as_completed(future_map):
            res = fut.result()
            if "hata" not in res:
                sonuclar.append(res)

    sonuclar.sort(key=lambda x: (x.get("skor", 0), -x.get("rsi", 50)), reverse=True)
    FIRSAT_CACHE[cache_key] = (simdi_ts, sonuclar)
    return sonuclar


def cooldown_aktif_mi(sembol: str, olay: str, simdi: datetime | None = None) -> bool:
    """Aynı sembol ve olay için soğuma süresinin (cooldown) dolup dolmadığını kontrol eder."""
    simdi = simdi or datetime.now()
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


async def telegram_ham_mesaj_gonder(sembol: str, olay: str, html_metin: str) -> bool:
    """Cooldown kontrolü yaparak Telegram'a mesaj gönderir."""
    if not TELEGRAM_BOT_TOKEN or not TELEGRAM_CHAT_ID:
        return False
    if cooldown_aktif_mi(sembol, olay):
        logger.info("Soğuma süresi aktif, bildirim atlandı: %s (%s)", sembol, olay)
        return False

    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": html_metin, "parse_mode": "HTML"}
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            yanit = await client.post(url, json=payload)
            yanit.raise_for_status()
        telegram_gonderim_gecmisi[(sembol, olay)] = datetime.now()
        logger.info("Telegram bildirimi gönderildi: %s (%s)", sembol, olay)
        return True
    except Exception as e:
        logger.error("Telegram bildirimi gönderilemedi (%s): %s", sembol, e)
        return False


async def telegram_bildirim_gonder(veri: dict) -> bool:
    """Güçlü sinyalleri soğuma süresi kontrolüyle Telegram Bot API üzerinden gönderir."""
    return await telegram_ham_mesaj_gonder(
        veri["sembol"], veri["sinyal"], telegram_mesaji_hazirla(veri)
    )


def pozisyon_durumu_degerlendir(poz: dict, guncel: float | None, analiz: dict) -> tuple[dict, bool]:
    """Pozisyonun zirvesini, iz süren stop seviyesini ve satış durumunu hesaplar."""
    degisti = False
    en_yuksek = float(poz.get("en_yuksek_fiyat") or poz["alis_fiyati"])
    iz_yuzde = float(poz.get("iz_suren_yuzde") or 3.0)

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

    # İz süren stop, fiyat alışın en az %3 üzerine çıktıktan sonra devreye girer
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
        "durum": durum,
        "rsi": analiz.get("rsi"),
    }
    return zengin, degisti


async def pozisyon_alarmlarini_kontrol_et(zaman_dilimi: str):
    """Kullanıcının aldığı pozisyonları kontrol eder; hedef, iz süren stop veya stop-loss'ta Telegram atar."""
    pozisyonlar = pozisyonlari_yukle()
    if not pozisyonlar:
        return

    liste_degisti = False
    for poz in pozisyonlar:
        analiz = await asyncio.to_thread(tek_sembol_analiz, poz["sembol"], poz["piyasa"], zaman_dilimi)
        if "hata" in analiz:
            continue

        fiyat = analiz["fiyat"]
        zengin, degisti = pozisyon_durumu_degerlendir(poz, fiyat, analiz)
        if degisti:
            liste_degisti = True

        para = "₺" if poz["sembol"].endswith(".IS") else "$"
        kar_yuzde = zengin["kar_yuzde"]
        durum = zengin["durum"]

        if durum == "İZ SÜREN STOP (KÂRI KİLİTLE / SAT)":
            mesaj = (
                f"🔒 <b>İZ SÜREN STOP TETİKLENDİ (KÂRI KİLİTLE)!</b>\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"📈 <b>Görülen Zirve:</b> {zengin['en_yuksek_fiyat']} {para}\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Kâr: +%{kar_yuzde})\n"
                f"🛑 <b>İz Süren Seviye (-%{zengin['iz_suren_yuzde']}):</b> {zengin['iz_suren_stop']} {para}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_TRAILING", mesaj)
        elif durum == "2. HEDEF GELDİ (SAT)":
            mesaj = (
                f"🚀 <b>2. HEDEF GELDİ (SATIŞ ZAMANI)!</b>\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Kâr: +%{kar_yuzde})\n"
                f"🎯 <b>2. Hedef:</b> {poz['hedef_2']} {para}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_HEDEF_2", mesaj)
        elif durum == "1. HEDEF GELDİ (KÂR AL)":
            mesaj = (
                f"🎯 <b>1. HEDEF GELDİ (KÂR AL)!</b>\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Kâr: +%{kar_yuzde})\n"
                f"🎯 <b>1. Hedef:</b> {poz['hedef_1']} {para}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_HEDEF_1", mesaj)
        elif durum == "STOP-LOSS TETİKLENDİ":
            mesaj = (
                f"🛑 <b>STOP-LOSS SEVİYESİNE DÜŞTÜ!</b>\n"
                f"📌 <b>Sembol:</b> {poz['sembol']}\n"
                f"💰 <b>Güncel Fiyat:</b> {fiyat} {para} (Durum: %{kar_yuzde})\n"
                f"🛑 <b>Stop-Loss:</b> {poz['stop_loss']} {para}"
            )
            await telegram_ham_mesaj_gonder(poz["sembol"], "POZ_STOP", mesaj)

    if liste_degisti:
        pozisyonlari_kaydet(pozisyonlar)


async def arka_plan_taramasi():
    """Her 5 dakikada bir takip listesini ve açık pozisyonları tarar, güçlü durumlarda Telegram atar."""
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
    """Sunucu ve arka plan zamanlayıcısının durumunu döndürür."""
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


@app.get("/firsat-tara")
def firsatlari_tara(kategori: str = "TUMU", zaman_dilimi: str = "1h", zorla: bool = False):
    """Geniş BIST, ABD ve Kripto evrenini tarayarak potansiyel dip/yükseliş adaylarını listeler."""
    sonuclar = firsat_evrenini_tara(kategori=kategori, zaman_dilimi=zaman_dilimi, zorla=zorla)
    return {"toplam": len(sonuclar), "veriler": sonuclar}


@app.get("/pozisyonlar")
def pozisyonlari_getir(zaman_dilimi: str = "1h"):
    """Aldığım pozisyonların canlı fiyat, kâr/zarar, zirve ve iz süren stop durumlarını döndürür."""
    pozisyonlar = pozisyonlari_yukle()
    sonuclar = []
    liste_degisti = False

    for poz in pozisyonlar:
        analiz = tek_sembol_analiz(poz["sembol"], poz["piyasa"], zaman_dilimi)
        guncel = analiz.get("fiyat") if "hata" not in analiz else None
        zengin, degisti = pozisyon_durumu_degerlendir(poz, guncel, analiz)
        if degisti:
            liste_degisti = True
        sonuclar.append(zengin)

    if liste_degisti:
        pozisyonlari_kaydet(pozisyonlar)

    return {"toplam": len(sonuclar), "veriler": sonuclar}


@app.post("/pozisyon-ekle")
def pozisyon_ekle(istek: PozisyonIstek):
    pozisyonlar = pozisyonlari_yukle()
    sembol = istek.sembol.strip().upper()
    if any(p["sembol"] == sembol for p in pozisyonlar):
        raise HTTPException(status_code=400, detail="Bu sembol zaten aldıklarım listesinde.")

    yeni = {
        "sembol": sembol,
        "piyasa": istek.piyasa,
        "alis_fiyati": istek.alis_fiyati,
        "en_yuksek_fiyat": istek.alis_fiyati,
        "hedef_1": istek.hedef_1,
        "hedef_2": istek.hedef_2,
        "stop_loss": istek.stop_loss,
        "iz_suren_yuzde": istek.iz_suren_yuzde,
        "eklenme_zamani": datetime.now().strftime("%Y-%m-%d %H:%M"),
    }
    pozisyonlar.append(yeni)
    pozisyonlari_kaydet(pozisyonlar)
    return {"mesaj": f"{sembol} takibe alındı.", "pozisyon": yeni}


@app.delete("/pozisyon-sil")
def pozisyon_sil(sembol: str):
    pozisyonlar = pozisyonlari_yukle()
    yeni_liste = [p for p in pozisyonlar if p["sembol"] != sembol]
    if len(yeni_liste) == len(pozisyonlar):
        raise HTTPException(status_code=404, detail="Pozisyon bulunamadı.")
    pozisyonlari_kaydet(yeni_liste)
    return {"mesaj": f"{sembol} pozisyonu kapatıldı."}
