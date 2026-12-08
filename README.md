# Borsa & Kripto Sinyal Motoru

Kripto paralar (**Binance / ccxt**) ve hisse senetleri (**BIST & ABD / yfinance**) için **RSI (14)** ve **Bollinger Bantları (20, 2)** hesaplayarak potansiyel dip (`GÜÇLÜ AL`) ve tepe (`GÜÇLÜ SAT`) sinyalleri üreten web/mobil sinyal uygulaması.

## Özellikler

* **FastAPI Backend (`main.py`)**: `/sinyaller`, `/sembol-ekle`, `/sembol-sil` ve `/saglik` uç noktaları.

* **Kalıcı Takip Listesi**: Semboller `semboller.json` dosyasında saklanır.

* **Otomatik Arka Plan Tarayıcı**: `APScheduler` ile her 5 dakikada bir tüm takip listesini otomatik tarar.

* **Telegram Bildirimleri**: `GÜÇLÜ AL (DİP)` veya `GÜÇLÜ SAT (TEPE)` oluştuğunda Telegram Bot API üzerinden mesaj gönderir; aynı sembol/sinyal için 1 saatlik soğuma süresi (cooldown) ile spam'ı engeller.

* **Modern Arayüz (`index.html`)**: Tailwind CSS, 60 saniyede bir otomatik yenileme, filtreleme, sesli uyarı aç/kapa butonu, karta tıklayınca canlı TradingView grafiği ve otomatik yerel/canlı `API_URL` algılama.

## Yerel Kurulum ve Çalıştırma

1. Sanal ortam oluşturun ve bağımlılıkları kurun:

   ```
   python -m venv .venv
   # Windows:
   .venv\Scripts\activate
   # macOS / Linux:
   source .venv/bin/activate
   
   pip install -r requirements.txt
   
   ```

2. `.env.example` dosyasını `.env` olarak kopyalayıp Telegram bilgilerinizi girin:

   ```
   cp .env.example .env
   
   ```

   * `TELEGRAM_BOT_TOKEN`: Telegram'da [@BotFather](https://t.me/BotFather) ile bot oluşturup alın.

   * `TELEGRAM_CHAT_ID`: Bota bir mesaj gönderdikten sonra `https://api.telegram.org/bot<TOKEN>/getUpdates` adresinden veya `@userinfobot` üzerinden öğrenin.

3. Backend sunucusunu başlatın:

   ```
   uvicorn main:app --reload
   
   ```

   Sunucu `http://127.0.0.1:8000` adresinde çalışacaktır.

4. `index.html` dosyasını tarayıcıda açın (yerelde otomatik olarak `http://127.0.0.1:8000` adresine bağlanır).

## Yayınlama (Deployment)

### 1. Backend'i Render Üzerinde Yayınlama

1. Projenizi GitHub'a yükleyin (`.env` dosyasının `.gitignore` ile hariç tutulduğundan emin olun).

2. [Render](https://render.com) üzerinde **New + → Web Service** seçeneğine tıklayın ve GitHub deponuzu bağlayın.

3. Ayarları şu şekilde girin:

   * **Runtime**: `Python 3`

   * **Build Command**: `pip install -r requirements.txt`

   * **Start Command**: `uvicorn main:app --host 0.0.0.0 --port $PORT`

   * **Health Check Path**: `/saglik`

4. **Environment Variables** bölümüne `.env` değişkenlerinizi ekleyin:

   * `TELEGRAM_BOT_TOKEN`

   * `TELEGRAM_CHAT_ID`

   * `TELEGRAM_COOLDOWN_SANIYE` (`3600`)

   * `TARAMA_ARALIGI_DAKIKA` (`5`)

   * `TARAMA_ZAMAN_DILIMI` (`1h`)

5. **Deploy** edin ve oluşan canlı adresi (ör. `https://sinyal-motoru.onrender.com`) kopyalayın.

> **Not:** Render'ın ücretsiz planı 15 dakika hareketsizlikte servisi uyku moduna alabilir. Arka plan tarayıcısının kesintisiz çalışması için `/saglik` uç noktasına 5-10 dakikada bir istek atan ücretsiz bir izleme servisi (ör. UptimeRobot) ekleyebilir veya ücretli plana geçebilirsiniz.

### 2. Frontend'i Vercel veya GitHub Pages Üzerinde Yayınlama

1. `index.html` dosyasında `CANLI_API_URL` satırını Render'dan aldığınız canlı URL ile güncelleyin:

   ```
   const CANLI_API_URL = "https://sinyal-motoru.onrender.com";
   
   ```

2. **Vercel için:**

   * [Vercel](https://vercel.com) panelinden **Add New Project** deyip GitHub deponuzu seçin.

   * Framework Preset olarak **Other** bırakıp **Deploy** butonuna tıklayın (`index.html` doğrudan yayınlanır).

3. **GitHub Pages için:**

   * GitHub deponuzda **Settings → Pages** bölümüne gidin.

   * **Source** olarak `Deploy from a branch`, dal olarak `main` ve klasör olarak `/ (root)` seçip kaydedin.

   * Birkaç dakika içinde `https://<kullanici-adi>.github.io/<depo-adi>/` adresinde yayına girecektir.