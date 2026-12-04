"""İsmet Ev Beyin — Firebase (Firestore + FCM) <-> Home Assistant köprüsü.

Akış:
  Telefon `mesajlar` koleksiyonuna {kimden:'ben', durum:'yeni', metin, sesli} yazar.
  Beyin bunu dinler, komutsa (/kapi gibi) kendisi yapar, değilse HA'daki Claude
  sohbet ajanına sorar; cevabı {kimden:'ev'} olarak yazar, isteği 'tamam' işaretler.

  HA'dan gelenler (websocket):
    `ismet_ev_bildirim` olayı -> telefona bildirim
        event_data: baslik, metin, resim_dosya (/config/... ops.), kamera (ops.), butonlar ('kapi'), kanal
    `ismet_ev_gorev` olayı (script.ismet_gorev_kur'dan, Claude çağırır) -> zamanlanmış görev
        event_data: yapilacak, dakika_sonra | saat (HH:MM), haber_ver
    Takip cihazı evden çıkınca -> evi tara, Claude ile doğal dilde rapor + bildirim

Çalışma ortamı:
  HA eklentisi: /data/options.json + SUPERVISOR_TOKEN (otomatik), /homeassistant = HA config (salt okunur).
  Bilgisayarda test: HA_URL, HA_TOKEN, SERVIS_HESABI_DOSYA ortam değişkenleri.
"""
import base64
import datetime as dt
import io
import json
import logging
import os
import collections
import queue
import re
import threading
import time
import wave
from zoneinfo import ZoneInfo

import firebase_admin
import requests
import websocket
from firebase_admin import credentials, firestore, messaging
from google.cloud.firestore_v1.base_query import FieldFilter
from PIL import Image

SURUM = "0.6.3"
logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("beyin")

# ---------------------------------------------------------------- ayarlar
def ayarlari_oku():
    secenek = {}
    if os.path.exists("/data/options.json"):
        secenek = json.load(open("/data/options.json", encoding="utf-8"))
    if os.environ.get("SERVIS_HESABI_DOSYA"):
        sa = json.load(open(os.environ["SERVIS_HESABI_DOSYA"], encoding="utf-8"))
    else:
        sa = json.loads(secenek.get("servis_hesabi") or "{}")
    if not sa:
        raise SystemExit("servis_hesabi ayarı boş — eklenti ayarlarına Firebase servis hesabı JSON'unu yapıştırın.")
    ha_url = os.environ.get("HA_URL", "http://supervisor/core")
    ws_url = ha_url.replace("http", "ws", 1) + ("/websocket" if "supervisor" in ha_url else "/api/websocket")
    return {
        "sa": sa,
        "ajan": secenek.get("sohbet_ajani") or os.environ.get("SOHBET_AJANI", "conversation.claude_conversation"),
        "takip": secenek.get("takip_cihazi") or os.environ.get("TAKIP_CIHAZI", "device_tracker.ev_indoor"),
        "ha_url": ha_url,
        "ws_url": ws_url,
        "ha_token": os.environ.get("HA_TOKEN") or os.environ.get("SUPERVISOR_TOKEN"),
        # HA config klasörü eklentide /homeassistant olarak bağlı; bilgisayarda test ederken yok
        "config_kok": os.environ.get("HA_CONFIG_KOK", "/homeassistant"),
        # Sesli arama (Gemini Live)
        "gemini_anahtari": secenek.get("gemini_anahtari") or os.environ.get("GEMINI_ANAHTARI", ""),
        "gemini_model": secenek.get("gemini_model") or "gemini-3.8-live",
        "ses": secenek.get("ses") or "Charon",
        # Hızlı komut cevaplarını aramadaki sesle okutmak için (Gemini seslendirme)
        "tts_model": secenek.get("tts_model") or "gemini-3.8-flash-lite-tts",
        "cikista_ara": secenek.get("cikista_ara", True),
    }

AYAR = ayarlari_oku()
HA = requests.Session()
HA.headers["Authorization"] = "Bearer " + AYAR["ha_token"]

firebase_admin.initialize_app(credentials.Certificate(AYAR["sa"]))
db = firestore.client()
MESAJLAR = db.collection("mesajlar")
SESLER = db.collection("sesler")  # sesli cevapların ses dosyaları (telefon çalınca siler)
DURUM = db.collection("durum")
CIHAZLAR = db.collection("cihazlar")
GOREVLER = db.collection("gorevler")
ARAMALAR = db.collection("aramalar")
ARAC_ISTEKLERI = db.collection("arac_istekleri")

KAPI_KAMERA = "camera.koridor_kapi_kamera_hd_stream"
SALON_KAMERA = "camera.salon_kamera_hd_stream"
KAPI_ISIK = "light.koridor_kapi_kamera_floodlight_timed"
SIREN = "siren.koridor_kapi_kamera_siren"
ZIL_DUGME = "switch.zil_dugme"  # parmak robotu, click modunda bir kez basar
# Duyuru modu: açıkken yazılanlar salondaki Nest'te okunur, sesli mesajlar aynen çalınır (Telegram'daki gibi)
NEST = "media_player.living_room"
DUYURU_TTS = "tts.google_ai_tts_2"
DUYURU_SURE_DK = 30
DUYURU_KLASOR = "/media/ismetev"  # eklentide media:rw; HA'da media-source://media_source/local/ismetev/
DUYURU_KAPAT_BUTON = [{"etiket": "🔕 Duyuru modunu kapat", "komut": "/duyuru_kapat"}]
# Raporda "evde biri var" sayılmayacak kişiler (kullanıcının kendisi ve sanal kişiler)
RAPOR_HARIC_KISILER = {"person.igurler", "person.mqtt", "person.tablet"}
# Görevlere eklenemeyecek riskli işler: bunlar her zaman parmak iziyle elle yapılır
RISKLI = re.compile(r"siren|alarm|kilit|kapıyı aç|kapiyi ac", re.IGNORECASE)

# Mesajların altında görünen hazır düğme setleri. "onay": parmak izi ister.
BUTON_SETLERI = {
    "kapi": [
        {"etiket": "📷 Yeni fotoğraf", "komut": "/kapi"},
        {"etiket": "🔦 Kamera ışığı", "komut": "/isik"},
        {"etiket": "🚨 Siren", "komut": "/siren", "onay": True},
    ],
}

# ---------------------------------------------------------------- HA yardımcıları
def ha_durum(entity_id):
    r = HA.get(f"{AYAR['ha_url']}/api/states/{entity_id}", timeout=15)
    r.raise_for_status()
    return r.json()

def ha_tum_durumlar():
    r = HA.get(f"{AYAR['ha_url']}/api/states", timeout=30)
    r.raise_for_status()
    return r.json()

def ha_servis(domain, servis, veri, cevapli=False):
    url = f"{AYAR['ha_url']}/api/services/{domain}/{servis}" + ("?return_response" if cevapli else "")
    r = HA.post(url, json=veri, timeout=90)
    r.raise_for_status()
    return r.json()

_saat_dilimi = None
def saat_dilimi():
    """HA'nın saat dilimi (ör. Europe/Istanbul)."""
    global _saat_dilimi
    if _saat_dilimi is None:
        try:
            r = HA.get(f"{AYAR['ha_url']}/api/config", timeout=15)
            _saat_dilimi = ZoneInfo(r.json().get("time_zone") or "Europe/Istanbul")
        except Exception:  # noqa: BLE001
            _saat_dilimi = ZoneInfo("Europe/Istanbul")
    return _saat_dilimi

def simdi():
    return dt.datetime.now(saat_dilimi())

def kucult(ham, en=1280):
    """JPEG/PNG baytlarını Firestore'a sığacak şekilde küçültüp base64 döndürür."""
    img = Image.open(io.BytesIO(ham)).convert("RGB")
    if img.width > en:
        img = img.resize((en, round(img.height * en / img.width)))
    buf = io.BytesIO()
    for kalite in (75, 60, 45):
        buf = io.BytesIO()
        img.save(buf, "JPEG", quality=kalite, optimize=True)
        if buf.tell() < 600_000:  # Firestore belge sınırı 1 MB; base64 ile ~%33 büyür
            break
    return base64.b64encode(buf.getvalue()).decode()

def kamera_resmi(entity_id):
    r = HA.get(f"{AYAR['ha_url']}/api/camera_proxy/{entity_id}", timeout=30)
    r.raise_for_status()
    return kucult(r.content)

def dosya_resmi(yol):
    """HA'daki /config/... yolunu eklentideki /homeassistant/... yoluna çevirip okur."""
    yerel = os.path.join(AYAR["config_kok"], yol.removeprefix("/config/").lstrip("/"))
    with open(yerel, "rb") as f:
        return kucult(f.read())

# ---------------------------------------------------------------- telefona bildirim (FCM)
def bildirim_gonder(mesaj_id, baslik, metin, kanal="genel"):
    jetonlar = [d.id for d in CIHAZLAR.stream()]
    if not jetonlar:
        log.warning("kayıtlı telefon yok, bildirim gönderilmedi")
        return
    for jeton in jetonlar:
        try:
            messaging.send(messaging.Message(
                token=jeton,
                # Sadece veri mesajı: telefon bildirimi kendisi çizer (fotoğraf + düğmeler)
                data={"tur": "mesaj", "mesaj_id": mesaj_id, "baslik": baslik, "metin": metin[:900], "kanal": kanal},
                android=messaging.AndroidConfig(priority="high", ttl=600),
            ))
        except (messaging.UnregisteredError, messaging.SenderIdMismatchError):
            log.info("geçersiz telefon jetonu silindi")
            CIHAZLAR.document(jeton).delete()
        except Exception:  # noqa: BLE001
            log.exception("bildirim gönderilemedi")

def ev_mesaji(veri, bildirim=None):
    """Sohbete {kimden:'ev'} mesajı ekler; istenirse telefona bildirim de gönderir."""
    veri = dict(veri)
    veri.update({"kimden": "ev", "zaman": firestore.SERVER_TIMESTAMP, "durum": "tamam"})
    # Sesli okunacak her mesajı aramadaki sesle (Gemini, erkek) hazırla: yazı hemen gider, ses arkasından gelir.
    # Telefon sesler/{id}'yi bekler; gelmezse kendi sesiyle okur.
    ses_yap = bool(veri.get("sesli") and AYAR["gemini_anahtari"] and veri.get("metin")
                   and len(veri["metin"]) <= SES_AZAMI_KARAKTER)
    if ses_yap:
        veri["ses_hazirlaniyor"] = True
    _, ref = MESAJLAR.add(veri)
    if ses_yap:
        threading.Thread(target=cevap_sesi, args=(ref.id, veri["metin"]), daemon=True).start()
    if bildirim:
        bildirim_gonder(ref.id, bildirim.get("baslik", "İsmet Ev"), veri.get("metin", ""), bildirim.get("kanal", "genel"))
    return ref.id

# ---------------------------------------------------------------- Claude sohbeti
def claude_sor(metin, sohbet="devam"):
    """HA'daki Claude ajanına sorar.
    sohbet='devam': kayıtlı sohbete devam et ve kaydet (normal mesajlar)
    sohbet='yeni':  yeni sohbet başlat ve kaydet (rapor gibi; kullanıcının cevabı bu bağlamda sürsün)
    sohbet='ayri':  bağımsız tek seferlik (görev çalıştırma); kayıtlı sohbete dokunma
    """
    kayit_ref = DURUM.document("sohbet")
    veri = {"text": metin, "agent_id": AYAR["ajan"], "language": "tr"}
    if sohbet == "devam":
        kayit = kayit_ref.get().to_dict() or {}
        # 30 dakikadan eski sohbeti devam ettirme; boş conversation_id gönderme (hafıza bozulur)
        if kayit.get("conversation_id") and time.time() - kayit.get("zaman", 0) < 1800:
            veri["conversation_id"] = kayit["conversation_id"]
    cevap = ha_servis("conversation", "process", veri, cevapli=True)["service_response"]
    yazi = (cevap.get("response", {}).get("speech", {}).get("plain", {}).get("speech") or "").strip()
    # HA, Anthropic hatasını normal cevap gibi döndürüyor ("Anthropic API error: ..."); hata olarak ele al
    if cevap.get("response", {}).get("response_type") == "error" or re.match(r"^\w*\s*API error", yazi, re.IGNORECASE):
        raise ClaudeHatasi(yazi)
    if sohbet != "ayri" and cevap.get("conversation_id"):
        kayit_ref.set({"conversation_id": cevap["conversation_id"], "zaman": time.time()})
    return yazi or "(boş cevap)"

class ClaudeHatasi(Exception):
    """Claude'a ulaşılamadı; str() kullanıcıya gösterilecek anlaşılır Türkçe açıklamadır."""
    def __init__(self, ham):
        super().__init__(ham)
        log.error("Claude hatası: %s", ham)
        if "credit balance" in ham:
            self.aciklama = ("Claude'un (Anthropic) kredisi bitmiş, bu yüzden cevap veremiyorum. "
                             "console.anthropic.com → Billing'den kredi yüklenince düzelir.")
        elif "overloaded" in ham.lower() or "529" in ham:
            self.aciklama = "Claude şu an çok yoğun, birazdan tekrar dener misin?"
        else:
            self.aciklama = "Claude'a şu an ulaşamıyorum (API hatası). Birazdan tekrar dener misin?"

    def __str__(self):
        return self.aciklama

# ---------------------------------------------------------------- evden çıkış raporu
def ev_taramasi():
    """Açık kalan ve dikkat edilmesi gereken şeyleri toplar."""
    durumlar = ha_tum_durumlar()
    ad = lambda s: s["attributes"].get("friendly_name") or s["entity_id"]  # noqa: E731
    t = {"isiklar": [], "klimalar": [], "medya": [], "varlik": [], "kisiler": []}
    for s in durumlar:
        e, st, a = s["entity_id"], s["state"], s["attributes"]
        alan = e.split(".")[0]
        if alan == "light" and st == "on":
            t["isiklar"].append((e, ad(s)))
        elif alan == "climate" and st not in ("off", "unavailable", "unknown"):
            t["klimalar"].append((e, ad(s)))
        elif alan == "media_player" and st in ("on", "playing", "paused"):
            t["medya"].append((e, ad(s)))
        elif alan == "binary_sensor" and st == "on" and a.get("device_class") in ("occupancy", "presence", "motion") \
                and "kapi_kamera" not in e:
            t["varlik"].append((e, ad(s)))
        elif alan == "person" and st == "home" and e not in RAPOR_HARIC_KISILER:
            t["kisiler"].append((e, ad(s)))
    return t

def duz_rapor(t):
    """Claude'a ulaşılamazsa kullanılacak basit rapor."""
    parcalar = [", ".join(n for _, n in t[k]) for k in ("isiklar", "klimalar", "medya") if t[k]]
    if not parcalar:
        return "İsmet abi, evde açık kalan bir şey yok."
    metin = f"İsmet abi, evde açık kalanlar: {'; '.join(parcalar)}."
    if t["kisiler"]:
        return metin + f" Evde {', '.join(n for _, n in t['kisiler'])} var."
    return metin + " Kapatmamı ister misin?"

# Evdeyken GPS 15-25 m sıçrayıp birkaç dakika "dışarıda" gösterebiliyor; arka arkaya rapor/arama gelmesin
CIKIS_ARASI_SN = 60 * 60
_son_cikis = 0.0

# Çıkışın 30 dakikasını beyin kendisi sayar. HA'nın "for: 30 dk" tetiği, arada durum bir kez değişince
# (iş gibi bir bölgeye varınca, GPS bir anlık "evde"ye zıplayınca, websocket yeniden bağlanınca) sıfırlanıp
# hiç çalışmıyordu. Burada evden çıkınca sayaç başlar; eve dönülürse iptal; süre dolunca evde değilse rapor.
CIKIS_BEKLEME_SN = 30 * 60
BELIRSIZ_DURUMLAR = ("unknown", "unavailable", "")
_cikis_kilit = threading.Lock()
_cikis_sayac = 0  # her çıkışta artar; eski sayaçlar kendini geçersiz bilir

def evden_cikildi():
    global _cikis_sayac
    with _cikis_kilit:
        _cikis_sayac += 1
        no = _cikis_sayac
    log.info("evden çıkış algılandı, %d dk sonra kontrol edilecek", CIKIS_BEKLEME_SN // 60)
    time.sleep(CIKIS_BEKLEME_SN)
    # Konum bilinmiyorsa en fazla 1 saat daha 5 dakikada bir tekrar bak
    for _ in range(13):
        if no != _cikis_sayac:
            log.info("eve dönüldüğü için çıkış raporu iptal")
            return
        durum = (ha_durum(AYAR["takip"]).get("state") or "").strip()
        if durum == "home":
            log.info("30 dk sonra yine evde görünüyor, rapor yok")
            return
        if durum not in BELIRSIZ_DURUMLAR:
            log.info("30 dk'dır evde değil (%s), çıkış raporu hazırlanıyor", durum)
            cikis_raporu()
            return
        time.sleep(5 * 60)
    log.info("konum 1,5 saattir belirsiz, çıkış raporu gönderilmedi")

def eve_donuldu():
    global _cikis_sayac
    with _cikis_kilit:
        _cikis_sayac += 1

def cikis_raporu():
    global _son_cikis
    if time.time() - _son_cikis < CIKIS_ARASI_SN:
        log.info("evden çıkış tekrarı yok sayıldı (son rapordan %d dk geçti)", (time.time() - _son_cikis) // 60)
        return
    _son_cikis = time.time()
    rapor_gonder("cikis")

def rapor_gonder(sebep="cikis", cevap_verilen=None):
    t = ev_taramasi()
    kapatilabilir = [e for e, _ in t["isiklar"] + t["klimalar"] + t["medya"]]
    DURUM.document("rapor").set({"kapatilabilir": kapatilabilir, "zaman": time.time()})
    liste = lambda k: ", ".join(n for _, n in t[k]) or "yok"  # noqa: E731
    giris = "İsmet yarım saat önce evden çıktı." if sebep == "cikis" else "İsmet evin şu anki durumunu soruyor."
    istem = (
        f"[SİSTEM NOTU — bu mesajı İsmet yazmadı; ona doğrudan, telefonda konuşur gibi hitap et] {giris}\n"
        f"Evin durumu:\n- Açık ışıklar: {liste('isiklar')}\n- Çalışan klima/termostat: {liste('klimalar')}\n"
        f"- Açık TV/medya: {liste('medya')}\n- Hareket/varlık algılanan yerler: {liste('varlik')}\n"
        f"- Evde olan diğer kişiler: {liste('kisiler')}\n"
        "Ona 2-4 cümlelik, samimi ve doğal bir Türkçe mesaj yaz; emoji, başlık ve liste kullanma. "
        "Açık kalanları söyle. Evde başka kimse yoksa ve açık bir şey varsa kapatmamı isteyip istemediğini sor. "
        "Evde biri varsa ya da hareket algılandıysa bunu belirt ve ışıkları kapatmayı önerme. "
        "Bu mesajda hiçbir cihazı değiştirme, sadece bilgi ver ve sor."
    )
    try:
        metin = claude_sor(istem, sohbet="yeni")
    except ClaudeHatasi:
        log.warning("Claude'a ulaşılamadı, rapor düz metinle yazılıyor")
        metin = duz_rapor(t)
    mesaj = {"metin": metin, "baslik": "🏠 Ev raporu", "sesli": True}
    if cevap_verilen:
        mesaj["cevap_verilen"] = cevap_verilen
    sorulacak = bool(kapatilabilir and not t["kisiler"])
    if sorulacak:
        mesaj["butonlar"] = [{"etiket": "💡 Hepsini kapat", "komut": "/hepsini_kapat"},
                             {"etiket": "👍 Kalsın", "komut": "/kalsin"}]
    # Evden çıkışta sorulacak bir şey varsa telefonla ara; yoksa (ya da arama kapalıysa) bildirim yeter
    if sebep == "cikis" and sorulacak and AYAR["cikista_ara"] and AYAR["gemini_anahtari"]:
        mesaj["sesli"] = False  # arama zaten sesli anlatacak; uygulama aynı anda okumasın
        ev_mesaji(mesaj)
        ara("Evden çıkış raporu", f"İsmet yarım saat önce evden çıktı. Ona şunu anlat ve sor: {metin}\n"
            f"Kapatmamı isterse hepsini_kapat aracını çağır; bir kısmını isterse ev_komutu ile sadece onları kapat.")
    else:
        ev_mesaji(mesaj, bildirim={"baslik": "🏠 Ev raporu", "kanal": "genel"})
    log.info("ev raporu gönderildi (%s), kapatılabilir: %d", sebep, len(kapatilabilir))

# ---------------------------------------------------------------- görevler
def gorev_zamani(veri):
    """dakika_sonra veya saat (HH:MM) alanından çalışma zamanını (epoch) hesaplar."""
    dk = veri.get("dakika_sonra")
    if dk not in (None, "", 0, "0"):
        return time.time() + float(dk) * 60
    saat = str(veri.get("saat") or "").strip()
    m = re.fullmatch(r"(\d{1,2})[:.](\d{2})", saat)
    if not m:
        raise ValueError("Görev için ne zaman yapılacağı anlaşılamadı (dakika_sonra ya da saat gerekli).")
    s = simdi()
    hedef = s.replace(hour=int(m[1]), minute=int(m[2]), second=0, microsecond=0)
    if hedef <= s:
        hedef += dt.timedelta(days=1)
    return hedef.timestamp()

def saat_yazisi(ts):
    z = dt.datetime.fromtimestamp(ts, saat_dilimi())
    gun = "" if z.date() == simdi().date() else "yarın "
    return f"{gun}{z:%H:%M}"

def evet_mi(deger, varsayilan):
    if deger in (None, ""):
        return varsayilan
    return str(deger).lower() not in ("false", "0", "hayır", "no")

def gorev_kur(veri):
    """Görevi kaydeder; sohbete onay mesajı yazar ve kısa açıklamasını döndürür."""
    yapilacak = (veri.get("yapilacak") or "").strip()
    if not yapilacak:
        raise ValueError("Görevde ne yapılacağı boş.")
    if RISKLI.search(yapilacak):
        metin = "Siren, alarm ve kilit gibi işler göreve eklenemez; bunları her seferinde parmak izinle sen yaparsın."
        ev_mesaji({"metin": "🔒 " + metin})
        return metin
    ts = gorev_zamani(veri)
    _, ref = GOREVLER.add({"yapilacak": yapilacak, "zaman": ts, "haber_ver": evet_mi(veri.get("haber_ver"), True),
                           "ara": evet_mi(veri.get("ara"), False), "durum": "bekliyor", "olusturma": time.time()})
    log.info("görev kuruldu %s: %s @ %s", ref.id, yapilacak, saat_yazisi(ts))
    ev_mesaji({"metin": f"📋 Görev kuruldu: {saat_yazisi(ts)} — {yapilacak}",
               "butonlar": [{"etiket": "❌ İptal", "komut": f"/gorev_iptal {ref.id}"}]})
    return f"Görev kuruldu: {saat_yazisi(ts)} — {yapilacak}"

def gorev_calistir(belge):
    g = belge.to_dict()
    log.info("görev çalışıyor %s: %s", belge.id, g["yapilacak"])
    try:
        sonuc = claude_sor(
            f"[ZAMANLANMIŞ GÖREV — İsmet bunu daha önce istedi, şimdi zamanı geldi] Görev: {g['yapilacak']}\n"
            "Cevabın doğrudan İsmet'in telefonuna bildirim olarak gidecek. "
            "Görev bir hatırlatmaysa hiçbir araç kullanma; hatırlatmayı doğrudan ona söyle "
            "(ör. 'Su içme vakti geldi, bir bardak su iç!'). "
            "Görev bir cihaz işiyse şimdi yap ve ne yaptığını tek kısa cümleyle söyle. "
            "Bildirim ya da mesaj gönderme araçlarını kullanma.", sohbet="ayri")
        metin = f"⏰ {sonuc}"
    except Exception as e:  # noqa: BLE001
        log.exception("görev hatası")
        metin = f"⚠️ Görev yapılamadı ({g['yapilacak']}): {e}"
    if g.get("ara") and AYAR["gemini_anahtari"]:
        ev_mesaji({"metin": metin})
        ara("Görev", f"Daha önce kurduğu görevin zamanı geldi ve yapıldı. Ona kısaca şunu söyle: {metin.lstrip('⏰ ')}")
    elif g.get("haber_ver", True):
        ev_mesaji({"metin": metin, "sesli": True}, bildirim={"baslik": "⏰ Görev tamam", "kanal": "genel"})
    else:
        ev_mesaji({"metin": metin})
    belge.reference.delete()  # görev bitti, kendini siler

def gorev_zamanlayici():
    while True:
        try:
            for b in GOREVLER.where(filter=FieldFilter("durum", "==", "bekliyor")).stream():
                if b.to_dict().get("zaman", 0) <= time.time():
                    b.reference.update({"durum": "calisiyor"})  # bir sonraki turda tekrar başlamasın
                    threading.Thread(target=gorev_calistir, args=(b,), daemon=True).start()
        except Exception:  # noqa: BLE001
            log.exception("zamanlayıcı hatası")
        time.sleep(10)

# ---------------------------------------------------------------- sesli arama (Gemini Live)
# Telefon sesi doğrudan Gemini'ye akıtır; beyin yalnızca tek kullanımlık anahtar + oturum ayarını
# hazırlar ve görüşme sırasında Gemini'nin istediği ev işlerini (araçları) yapar.
ARAMA_ARACLARI = [
    {"name": "ev_komutu",
     "description": "Evdeki cihazları kontrol et ya da durumlarını sor (ışık, klima, TV, sensörler, kameralar...). "
                    "İsmet'in isteğini açık bir Türkçe cümle olarak ver. Sonuç birkaç saniye sürebilir; "
                    "beklerken 'hemen bakıyorum' gibi kısa bir şey söyle.",
     "parameters": {"type": "OBJECT", "properties": {
         "istek": {"type": "STRING", "description": "Örn: 'salon ışığını kapat', 'klima kaç derecede?'"}},
         "required": ["istek"]}},
    {"name": "gorev_kur",
     "description": "İleride yapılacak bir iş için görev kur (ör. '1 saat sonra klimayı kapat', '23:00'te ışıkları kapat'). "
                    "dakika_sonra ya da saat'ten birini ver. İsmet iş bitince aranmak isterse ara=true.",
     "parameters": {"type": "OBJECT", "properties": {
         "yapilacak": {"type": "STRING", "description": "Zamanı gelince yapılacak iş"},
         "dakika_sonra": {"type": "NUMBER", "description": "Kaç dakika sonra"},
         "saat": {"type": "STRING", "description": "HH:MM (24 saat)"},
         "ara": {"type": "BOOLEAN", "description": "Bitince İsmet'i telefonla ara"}},
         "required": ["yapilacak"]}},
    {"name": "hepsini_kapat",
     "description": "Ev raporunda açık kaldığı söylenen tüm ışık, klima ve TV'leri kapat.",
     "parameters": {"type": "OBJECT", "properties": {}}},
    {"name": "aramayi_bitir",
     "description": "İsmet vedalaştığında (hoşça kal, görüşürüz, kapatabilirsin) kısa bir vedadan sonra aramayı kapat.",
     "parameters": {"type": "OBJECT", "properties": {}}},
]

def gemini_token():
    """Tek kullanımlık, kısa ömürlü Gemini Live anahtarı (asıl anahtar telefona hiç gitmez)."""
    simdi_utc = dt.datetime.now(dt.timezone.utc)
    z = lambda dk: (simdi_utc + dt.timedelta(minutes=dk)).isoformat().replace("+00:00", "Z")  # noqa: E731
    r = requests.post("https://generativelanguage.googleapis.com/v1alpha/auth_tokens",
                      params={"key": AYAR["gemini_anahtari"]},
                      json={"uses": 1, "expireTime": z(30), "newSessionExpireTime": z(3)}, timeout=20)
    r.raise_for_status()
    return r.json()["name"]

def ev_ozeti():
    t = ev_taramasi()
    liste = lambda k: ", ".join(n for _, n in t[k]) or "yok"  # noqa: E731
    return (f"Açık ışıklar: {liste('isiklar')}. Çalışan klima/termostat: {liste('klimalar')}. "
            f"Açık TV/medya: {liste('medya')}. Hareket algılanan yerler: {liste('varlik')}. "
            f"Evdeki diğer kişiler: {liste('kisiler')}.")

def arama_kurulumu(gelen, baglam=None):
    talimat = (
        "Sen İsmet Ev'sin: İsmet'in evinin sesli asistanısın ve onunla telefonda konuşuyorsun. "
        "Her zaman Türkçe konuş. Kısa (1-3 cümle), doğal ve samimi konuş; liste okuma, emoji söyleme. "
        f"Şu an saat {simdi():%H:%M}. Evin az önceki durumu: {ev_ozeti()}\n"
        "Cihaz açma/kapama ya da güncel durum için ev_komutu aracını kullan. İleri zamanlı işler için gorev_kur. "
        "Siren, alarm ve kilit işleri telefonda yapılamaz; bunların uygulamadan parmak iziyle yapılması gerektiğini söyle. "
        "aramayi_bitir aracını YALNIZCA İsmet açıkça vedalaştıktan sonra (hoşça kal, görüşürüz, kapat gibi), "
        "kısa bir vedadan sonra çağır. Söyleyeceğin şeyi söylemeden ve İsmet'in cevabını duymadan asla çağırma.\n"
        "Elindeki araçlarla yapamayacağın bir şeye asla söz verme (ör. 'bir daha göndermeyeceğim' deme). "
        "Evden çıkış aramaları otomatiktir; kapatılmasını isterse Home Assistant'taki İsmet Ev Beyin eklentisinin "
        "ayarlarından (cikista_ara) kapatılabileceğini söyle.\n"
        "Bir işi bir kez yaptıysan ya da görevi bir kez kurduysan tekrarlama; aynı şeyi tekrar tekrar söyleme. "
        "Anlamsız, yarım ya da senin az önce söylediğin cümleye benzeyen bir şey duyarsan bu büyük ihtimalle "
        "hattaki yankıdır: cevap verme, sessizce bekle."
    )
    if gelen:
        talimat += ("\nBU ARAMAYI SEN BAŞLATTIN. İsmet telefonu açınca ilk cümlen tam olarak şu olsun: "
                    "'İsmet abi merhaba, ben İsmet Ev'den arıyorum.' Ardından hiç beklemeden konuya gir. "
                    f"Konuşma boyunca ona 'İsmet abi' diye hitap edebilirsin. Konu: {baglam}")
    else:
        talimat += ("\nİsmet seni aradı. Hat bağlanınca ilk cümlen tam olarak şu olsun: "
                    "'Buyur İsmet abi, nasıl yardımcı olabilirim?' Sonra onu dinle. "
                    "Konuşma boyunca ona 'İsmet abi' diye hitap edebilirsin.")
    return {
        "model": "models/" + AYAR["gemini_model"],
        "generationConfig": {"responseModalities": ["AUDIO"],
                             "speechConfig": {"voiceConfig": {"prebuiltVoiceConfig": {"voiceName": AYAR["ses"]}}}},
        "systemInstruction": {"parts": [{"text": talimat}]},
        "tools": [{"functionDeclarations": ARAMA_ARACLARI}],
        # Konuşma algılamayı daha az hassas yap: uzaktaki yankı ve gürültü "İsmet konuştu" sayılmasın
        "realtimeInputConfig": {"automaticActivityDetection": {
            "startOfSpeechSensitivity": "START_SENSITIVITY_LOW",
            "endOfSpeechSensitivity": "END_SENSITIVITY_LOW",
            "prefixPaddingMs": 200,
            "silenceDurationMs": 800}},
        "inputAudioTranscription": {},
        "outputAudioTranscription": {},
    }

def arama_hazirla(belge):
    """Telefon 'Evi ara' dedi: anahtar + oturum ayarı hazırla."""
    try:
        belge.reference.update({"durum": "hazir", "token": gemini_token(),
                                "kurulum": json.dumps(arama_kurulumu(gelen=False), ensure_ascii=False),
                                # Hat bağlanınca telefon bunu gönderir; İsmet Ev ilk sözü kendisi söyler
                                "acilis": "(İsmet seni aradı ve hat bağlandı. Onu selamla.)"})
    except Exception as e:  # noqa: BLE001
        log.exception("arama hazırlanamadı")
        belge.reference.update({"durum": "hata", "hata": str(e)})

def ara(baslik, baglam):
    """Ev İsmet'i arar: telefona 'gelen arama' bildirimi gönderir."""
    _, ref = ARAMALAR.add({
        "yon": "gelen", "durum": "caliyor", "baslik": baslik, "zaman": time.time(),
        "token": gemini_token(), "kurulum": json.dumps(arama_kurulumu(True, baglam), ensure_ascii=False),
        "acilis": "(İsmet telefonu açtı. Konuşmaya sen başla.)"})
    log.info("arama başlatıldı %s: %s", ref.id, baslik)
    for jeton in [d.id for d in CIHAZLAR.stream()]:
        try:
            messaging.send(messaging.Message(token=jeton, data={"tur": "arama", "arama_id": ref.id, "baslik": baslik},
                                             android=messaging.AndroidConfig(priority="high", ttl=60)))
        except Exception:  # noqa: BLE001
            log.exception("arama bildirimi gönderilemedi")

    def cevapsiz_kontrol():
        time.sleep(50)
        g = ref.get().to_dict() or {}
        if g.get("durum") == "caliyor":
            ref.update({"durum": "cevapsiz"})
            ev_mesaji({"metin": f"📞 Cevapsız arama: {baslik}. Mesajı yukarıda bıraktım."},
                      bildirim={"baslik": "📞 Cevapsız arama — İsmet Ev", "kanal": "genel"})
    threading.Thread(target=cevapsiz_kontrol, daemon=True).start()

def arac_calistir(belge):
    """Görüşme sırasında Gemini'nin istediği ev işini yapar, sonucu telefona geri yazar."""
    g = belge.to_dict() or {}
    ad, args = g.get("ad"), g.get("args") or {}
    log.info("arama aracı: %s %s", ad, args)
    try:
        if ad == "ev_komutu":
            sonuc = claude_sor(f"[İsmet telefonda; cevabın sesli okunacak, 1-2 kısa cümle] {args.get('istek', '')}",
                               sohbet="ayri")
        elif ad == "gorev_kur":
            sonuc = gorev_kur(args)
        elif ad == "hepsini_kapat":
            sonuc = komut_hepsini_kapat(None)["metin"]
        else:
            sonuc = f"Bilinmeyen araç: {ad}"
    except Exception as e:  # noqa: BLE001
        log.exception("arama aracı hatası")
        sonuc = f"Yapılamadı: {e}"
    belge.reference.update({"durum": "tamam", "sonuc": sonuc})

def arama_kaydet(belge):
    """Biten aramanın dökümünü sohbete yazar."""
    g = belge.to_dict() or {}
    belge.reference.update({"durum": "kayitli", "token": firestore.DELETE_FIELD})
    sure = int(g.get("sure", 0))
    temiz = lambda t: re.sub(r"\s+", " ", re.sub(r"<[^>]*>|\{[^}]*\}", "", t or "")).strip()  # <no speech>, {pause}
    satirlar = [f"{'Sen' if s.get('kim') == 'ben' else 'İsmet Ev'}: {temiz(s.get('metin'))}"
                for s in g.get("dokum", []) if temiz(s.get("metin"))]
    yon = "Gelen arama" if g.get("yon") == "gelen" else "Giden arama"
    ev_mesaji({"metin": f"📞 {yon} — {sure // 60} dk {sure % 60} sn\n\n" + ("\n".join(satirlar) or "(konuşma kaydı yok)")})

def arama_dinleyici(belgeler, degisiklikler, okuma_zamani):
    for d in degisiklikler:
        if d.type.name not in ("ADDED", "MODIFIED"):
            continue
        durum = (d.document.to_dict() or {}).get("durum")
        if durum == "baslat":
            d.document.reference.update({"durum": "hazirlaniyor"})
            threading.Thread(target=arama_hazirla, args=(d.document,), daemon=True).start()
        elif durum == "bitti":
            threading.Thread(target=guvenli, args=(arama_kaydet, d.document), daemon=True).start()

def arac_dinleyici(belgeler, degisiklikler, okuma_zamani):
    for d in degisiklikler:
        if d.type.name == "ADDED" and (d.document.to_dict() or {}).get("durum") == "yeni":
            d.document.reference.update({"durum": "calisiyor"})
            threading.Thread(target=arac_calistir, args=(d.document,), daemon=True).start()

# ---------------------------------------------------------------- komutlar
def komut_kapi(_):
    return {"metin": f"🚪 Kapı kamerası ({simdi():%H:%M})", "resim": kamera_resmi(KAPI_KAMERA),
            "butonlar": BUTON_SETLERI["kapi"]}

def komut_salon(_):
    if ha_durum("switch.salon_kamera_privacy")["state"] == "on":
        return {"metin": "🙈 Salon kamerası gizlilik modunda, görüntü alınamıyor."}
    return {"metin": f"🛋️ Salon kamerası ({simdi():%H:%M})", "resim": kamera_resmi(SALON_KAMERA)}

def komut_isik(_):
    ha_servis("light", "toggle", {"entity_id": KAPI_ISIK})
    time.sleep(2)
    acik = ha_durum(KAPI_ISIK)["state"] == "on"
    return {"metin": f"🔦 Kapı kamerası ışığı {'AÇIK' if acik else 'KAPALI'}"}

def komut_siren(istek):
    if not istek.get("onayli"):
        return {"metin": "🔒 Siren için parmak izi onayı gerekli.",
                "butonlar": [{"etiket": "🚨 Siren", "komut": "/siren", "onay": True}]}
    ha_servis("siren", "turn_on", {"entity_id": SIREN})
    return {"metin": "🚨 Siren çalıyor.", "butonlar": [{"etiket": "🔇 Sireni durdur", "komut": "/siren_kapat"}]}

def komut_siren_kapat(_):
    ha_servis("siren", "turn_off", {"entity_id": SIREN})
    return {"metin": "🔇 Siren durduruldu."}

def komut_yeni_sohbet(_):
    DURUM.document("sohbet").delete()
    return {"metin": "🧹 Yeni sohbet başladı, önceki konuşmayı unuttum."}

def komut_rapor(istek):
    rapor_gonder(sebep="istek", cevap_verilen=istek.get("_id"))
    return None  # cevabı rapor_gonder kendisi yazdı

def komut_hepsini_kapat(_):
    liste = (DURUM.document("rapor").get().to_dict() or {}).get("kapatilabilir", [])
    if not liste:
        return {"metin": "Kapatılacak bir şey kalmamış."}
    for e in liste:
        alan = e.split(".")[0]
        try:
            ha_servis(alan, "turn_off", {"entity_id": e})
        except Exception:  # noqa: BLE001
            log.exception("kapatılamadı: %s", e)
    DURUM.document("rapor").delete()
    return {"metin": f"💡 Tamam, açık kalan {len(liste)} cihazı kapattım.", "sesli": True}

def komut_kalsin(_):
    return {"metin": "👍 Peki, dokunmuyorum."}

def komut_gorevler(_):
    gorevler = sorted((b for b in GOREVLER.where(filter=FieldFilter("durum", "==", "bekliyor")).stream()),
                      key=lambda b: b.to_dict()["zaman"])
    if not gorevler:
        return {"metin": "📋 Bekleyen görev yok. Bana \"1 saat sonra klimayı kapat\" gibi bir şey söyleyerek görev kurabilirsin."}
    satirlar = [f"• {saat_yazisi(b.to_dict()['zaman'])} — {b.to_dict()['yapilacak']}" for b in gorevler]
    return {"metin": "📋 Bekleyen görevler:\n" + "\n".join(satirlar),
            "butonlar": [{"etiket": f"❌ {saat_yazisi(b.to_dict()['zaman'])} iptal", "komut": f"/gorev_iptal {b.id}"}
                         for b in gorevler]}

def komut_gorev_iptal(istek):
    parca = (istek.get("metin") or "").split()
    if len(parca) < 2:
        return {"metin": "Hangi görev? /gorevler ile listeyi aç."}
    ref = GOREVLER.document(parca[1])
    g = ref.get()
    if not g.exists:
        return {"metin": "Bu görev artık yok (zaten çalışmış ya da iptal edilmiş)."}
    ref.delete()
    return {"metin": f"❌ Görev iptal edildi: {g.to_dict()['yapilacak']}"}

def komut_zil(_):
    """Zil düğmesindeki parmak robotuna bir kez bastırır (mod: click)."""
    ha_servis("switch", "turn_on", {"entity_id": ZIL_DUGME})
    return {"metin": f"🔔 Zil düğmesine basıldı ({simdi():%H:%M})."}

# ---------------------------------------------------------------- duyuru modu
def duyuru_acik():
    d = DURUM.document("duyuru").get().to_dict() or {}
    return bool(d.get("acik")) and d.get("bitis") is not None and d["bitis"] > dt.datetime.now(dt.timezone.utc)

def komut_duyuru_ac(_):
    bitis = dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=DUYURU_SURE_DK)
    DURUM.document("duyuru").set({"acik": True, "bitis": bitis})
    return {"metin": f"📢 Duyuru modu AÇIK ({DUYURU_SURE_DK} dk). Yazdığın şey salondaki Nest'te okunur, "
                     "mikrofonla kaydettiğin ses aynen çalınır. Bu sürede mesajların Claude'a gitmez.",
            "butonlar": DUYURU_KAPAT_BUTON, "sesli": False}

def komut_duyuru_kapat(_):
    DURUM.document("duyuru").set({"acik": False, "bitis": None})
    return {"metin": "🔕 Duyuru modu kapandı. Mesajların yine Claude'a gidiyor.", "sesli": False}

def komut_duyuru(_):
    return komut_duyuru_kapat(None) if duyuru_acik() else komut_duyuru_ac(None)

def duyuru_yap(veri):
    """Duyuru modunda gelen mesajı Nest'e verir: ses varsa aynen çalar, yoksa yazıyı okutur."""
    ses = veri.get("ses")
    if ses:
        os.makedirs(DUYURU_KLASOR, exist_ok=True)
        uzanti = veri.get("ses_tur") or "ogg"
        dosya = f"duyuru_{veri['_id']}.{uzanti}"
        with open(os.path.join(DUYURU_KLASOR, dosya), "wb") as f:
            f.write(base64.b64decode(ses))
        ha_servis("media_player", "play_media", {
            "entity_id": NEST, "announce": True,
            "media_content_id": f"media-source://media_source/local/ismetev/{dosya}",
            "media_content_type": "audio/ogg" if uzanti == "ogg" else "audio/mp4"})
        eski = sorted(f for f in os.listdir(DUYURU_KLASOR) if f.startswith("duyuru_"))
        for f in eski[:-20]:  # son 20 kaydı tut
            try:
                os.remove(os.path.join(DUYURU_KLASOR, f))
            except OSError:
                pass
        return {"metin": "📢 Sesli mesajın Nest'te çalındı.", "butonlar": DUYURU_KAPAT_BUTON, "sesli": False}
    ha_servis("tts", "speak", {"entity_id": DUYURU_TTS, "media_player_entity_id": NEST, "message": veri["metin"]})
    return {"metin": "📢 Nest'te okundu.", "butonlar": DUYURU_KAPAT_BUTON, "sesli": False}

def duyuru_zaman_asimi():
    d = DURUM.document("duyuru").get().to_dict() or {}
    if d.get("acik") and d.get("bitis") is not None and d["bitis"] <= dt.datetime.now(dt.timezone.utc):
        DURUM.document("duyuru").set({"acik": False, "bitis": None})
        ev_mesaji({"metin": f"📢 Duyuru modu {DUYURU_SURE_DK} dakika dolduğu için kapandı. Mesajların yine Claude'a gidiyor.",
                   "butonlar": [{"etiket": "📢 Tekrar aç", "komut": "/duyuru_ac"}]})

def komut_beni_ara(_):
    if not AYAR["gemini_anahtari"]:
        return {"metin": "Sesli arama için eklenti ayarlarına Gemini anahtarı girilmemiş."}
    ara("Deneme araması", "Bu bir deneme araması. İsmet'e aramanın çalıştığını söyle, evin durumunu bir cümleyle "
        "özetle ve başka bir isteği olup olmadığını sor.")
    return {"metin": "📞 Seni arıyorum…"}

KOMUTLAR = {"/zil": komut_zil, "/beni_ara": komut_beni_ara, "/kapi": komut_kapi, "/salon": komut_salon, "/isik": komut_isik, "/siren": komut_siren,
            "/siren_kapat": komut_siren_kapat, "/yeni": komut_yeni_sohbet, "/rapor": komut_rapor,
            "/hepsini_kapat": komut_hepsini_kapat, "/kalsin": komut_kalsin, "/gorevler": komut_gorevler,
            "/gorev_iptal": komut_gorev_iptal, "/duyuru": komut_duyuru, "/duyuru_ac": komut_duyuru_ac,
            "/duyuru_kapat": komut_duyuru_kapat}

# ---------------------------------------------------------------- cevabı aramadaki sesle seslendirme
SES_AZAMI_KARAKTER = 400      # daha uzun cevapları telefon kendi sesiyle okur
SES_AZAMI_BAYT = 950_000      # Firestore belge sınırı 1 MB

def _konusulacak(metin):
    """Markdown işaretlerini ve emojileri at (ses motoru bunları okumasın)."""
    t = re.sub(r"[*#_`>]", "", metin)
    t = re.sub(r"[^\w\s.,!?;:'\"()%/+\-]", "", t)
    return re.sub(r"\s+", " ", t).strip()

def seslendir(metin):
    """Metni Gemini'nin seslendirme modeliyle aramadaki sesle WAV'a çevirir (olmazsa None)."""
    govde = {"contents": [{"parts": [{"text": metin}]}],
             "generationConfig": {"responseModalities": ["AUDIO"],
                                  "speechConfig": {"voiceConfig": {"prebuiltVoiceConfig": {"voiceName": AYAR["ses"]}}}}}
    for model in dict.fromkeys([AYAR["tts_model"], "gemini-2.5-flash-preview-tts"]):
        try:
            r = requests.post(f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent",
                              params={"key": AYAR["gemini_anahtari"]}, json=govde, timeout=12)
            if not r.ok:
                log.warning("seslendirme %s: HTTP %s", model, r.status_code)
                continue
            parca = r.json()["candidates"][0]["content"]["parts"][0]["inlineData"]
            veri = base64.b64decode(parca["data"])
            tur = parca.get("mimeType", "").lower()
            if "wav" not in tur:  # ham PCM (L16) geldiyse WAV başlığı ekle
                hiz = int((re.search(r"rate=(\d+)", tur) or [None, "24000"])[1])
                b = io.BytesIO()
                with wave.open(b, "wb") as w:
                    w.setnchannels(1); w.setsampwidth(2); w.setframerate(hiz); w.writeframes(veri)
                veri = b.getvalue()
            return veri
        except Exception:  # noqa: BLE001
            log.exception("seslendirme hatası (%s)", model)
    return None

def cevap_sesi(cevap_id, metin):
    """Cevabın sesini sesler/{cevap_id} belgesine yazar; olmazsa 'yok' yazar ki telefon beklemesin."""
    bas = time.time()
    wav = seslendir(_konusulacak(metin))
    if wav and len(wav) <= SES_AZAMI_BAYT:
        SESLER.document(cevap_id).set({"ses": wav, "zaman": firestore.SERVER_TIMESTAMP})
        log.info("cevap sesi hazır: %.1f sn, %d KB", time.time() - bas, len(wav) // 1024)
    else:
        SESLER.document(cevap_id).set({"yok": True, "zaman": firestore.SERVER_TIMESTAMP})
    # Çalınmadan kalmış eski sesleri temizle
    try:
        esik = dt.datetime.now(dt.timezone.utc) - dt.timedelta(hours=1)
        for b in SESLER.where(filter=FieldFilter("zaman", "<", esik)).limit(20).stream():
            b.reference.delete()
    except Exception:  # noqa: BLE001
        log.exception("eski ses temizliği")

# ---------------------------------------------------------------- mesaj işleyici
is_kuyrugu = queue.Queue()
# Cevap verilmiş mesaj kimlikleri: telefonun bağlantısı takılınca aynı yazmayı tekrar gönderip
# durumu yine "yeni" yapabiliyor; aynı komut iki kez çalışmasın
cevaplananlar = collections.deque(maxlen=500)

def isle(belge):
    veri = belge.to_dict() or {}
    veri["_id"] = belge.id
    metin = (veri.get("metin") or "").strip()
    log.info("mesaj %s: %s", belge.id, metin[:80])
    try:
        if metin.startswith("/"):
            f = KOMUTLAR.get(metin.split()[0].lower())
            cevap = f(veri) if f else {"metin": "Bu komutu bilmiyorum: " + metin}
        elif (metin or veri.get("ses")) and duyuru_acik():
            cevap = duyuru_yap(veri)
        elif veri.get("ses"):
            cevap = {"metin": "🎤 Sesli kayıt yalnız duyuru modunda Nest'e gider; duyuru modu kapalı.",
                     "butonlar": [{"etiket": "📢 Duyuru modunu aç", "komut": "/duyuru_ac"}], "sesli": False}
        elif not metin:
            cevap = {"metin": "Boş mesaj geldi."}
        else:
            cevap = {"metin": claude_sor(metin)}
        durum = "tamam"
    except ClaudeHatasi as e:
        cevap = {"metin": f"⚠️ {e}"}
        durum = "hata"
    except Exception as e:  # noqa: BLE001 — kullanıcıya her durumda cevap dönülmeli
        log.exception("hata")
        cevap = {"metin": f"⚠️ Bir sorun oldu: {e}"}
        durum = "hata"
    if cevap is not None:
        cevap.setdefault("sesli", bool(veri.get("sesli")))
        cevap["cevap_verilen"] = belge.id
        ev_mesaji(cevap)  # sesliyse aramadaki sesle de hazırlanır (ev_mesaji içinde)
    guncelle = {"durum": durum}
    if veri.get("ses"):
        guncelle["ses"] = firestore.DELETE_FIELD  # ses kaydı Nest'e gitti; sohbet geçmişini şişirmesin
    belge.reference.update(guncelle)

def isci():
    while True:
        belge = is_kuyrugu.get()
        try:
            # Aynı belge iki kez kuyruğa girmiş olabilir; hâlâ yeni mi kontrol et
            guncel = belge.reference.get()
            if (guncel.to_dict() or {}).get("durum") == "yeni":
                if guncel.id in cevaplananlar:
                    log.info("mesaj %s tekrar geldi, atlandı", guncel.id)
                    guncel.reference.update({"durum": "tamam"})
                    continue
                cevaplananlar.append(guncel.id)
                isle(guncel)
        except Exception:  # noqa: BLE001
            log.exception("işçi hatası")

def dinleyici(belgeler, degisiklikler, okuma_zamani):
    for d in degisiklikler:
        if d.type.name in ("ADDED", "MODIFIED"):
            is_kuyrugu.put(d.document)

# ---------------------------------------------------------------- HA olayları
def ha_bildirimi_isle(veri):
    log.info("HA bildirimi: %s", veri.get("baslik"))
    mesaj = {"metin": (veri.get("metin") or "").strip() or veri.get("baslik", "")}
    try:
        if veri.get("resim_dosya"):
            mesaj["resim"] = dosya_resmi(veri["resim_dosya"])
        elif veri.get("kamera"):
            mesaj["resim"] = kamera_resmi(veri["kamera"])
    except Exception:  # noqa: BLE001 — fotoğraf olmasa da bildirim gitsin
        log.exception("bildirim fotoğrafı alınamadı")
    if veri.get("butonlar") in BUTON_SETLERI:
        mesaj["butonlar"] = BUTON_SETLERI[veri["butonlar"]]
    if veri.get("baslik"):
        mesaj["baslik"] = veri["baslik"]
    ev_mesaji(mesaj, bildirim={"baslik": veri.get("baslik") or "İsmet Ev", "kanal": veri.get("kanal", "genel")})

def guvenli(f, *args):
    """Arka plan işini çalıştırır; hata olursa kaydeder ve telefona bildirir."""
    try:
        f(*args)
    except Exception as e:  # noqa: BLE001
        log.exception("%s hatası", f.__name__)
        ev_mesaji({"metin": f"⚠️ Bir sorun oldu: {e}"})

ABONELIK_BILDIRIM, ABONELIK_GOREV, ABONELIK_CIKIS, ABONELIK_DONUS = 1, 2, 3, 4

def ha_olay_dinleyici():
    """HA websocket'inde olayları ve evden çıkışı dinler; koparsa yeniden bağlanır."""
    while True:
        try:
            ws = websocket.create_connection(AYAR["ws_url"], timeout=30)
            ws.recv()
            ws.send(json.dumps({"type": "auth", "access_token": AYAR["ha_token"]}))
            if json.loads(ws.recv()).get("type") != "auth_ok":
                raise RuntimeError("HA websocket kimlik doğrulaması başarısız")
            ws.send(json.dumps({"id": ABONELIK_BILDIRIM, "type": "subscribe_events", "event_type": "ismet_ev_bildirim"}))
            ws.send(json.dumps({"id": ABONELIK_GOREV, "type": "subscribe_events", "event_type": "ismet_ev_gorev"}))
            # Evden çıkış: "evde"den herhangi bir duruma (dışarıda, iş gibi bölge, bilinmiyor); 30 dakikayı beyin sayar
            ws.send(json.dumps({"id": ABONELIK_CIKIS, "type": "subscribe_trigger", "trigger": {
                "platform": "state", "entity_id": AYAR["takip"], "from": "home"}}))
            ws.send(json.dumps({"id": ABONELIK_DONUS, "type": "subscribe_trigger", "trigger": {
                "platform": "state", "entity_id": AYAR["takip"], "to": "home"}}))
            ws.settimeout(None)
            log.info("HA olayları dinleniyor (takip: %s)", AYAR["takip"])
            while True:
                m = json.loads(ws.recv())
                if m.get("type") != "event":
                    continue
                if m["id"] == ABONELIK_BILDIRIM:
                    threading.Thread(target=guvenli, args=(ha_bildirimi_isle, m["event"].get("data") or {}), daemon=True).start()
                elif m["id"] == ABONELIK_GOREV:
                    threading.Thread(target=guvenli, args=(gorev_kur, m["event"].get("data") or {}), daemon=True).start()
                elif m["id"] == ABONELIK_CIKIS:
                    threading.Thread(target=guvenli, args=(evden_cikildi,), daemon=True).start()
                elif m["id"] == ABONELIK_DONUS:
                    eve_donuldu()
        except Exception:  # noqa: BLE001
            log.exception("HA websocket koptu, 10 sn sonra yeniden bağlanılacak")
            time.sleep(10)

# ---------------------------------------------------------------- çalıştır
def kalp_atisi():
    while True:
        try:
            DURUM.document("beyin").set({"son_gorulme": firestore.SERVER_TIMESTAMP, "surum": SURUM})
            duyuru_zaman_asimi()
        except Exception:  # noqa: BLE001
            log.exception("kalp atışı yazılamadı")
        time.sleep(60)

def main():
    log.info("İsmet Ev Beyin %s başlıyor, sohbet ajanı: %s", SURUM, AYAR["ajan"])
    ha_durum("sun.sun")  # HA erişimini baştan doğrula
    for hedef in (isci, kalp_atisi, ha_olay_dinleyici, gorev_zamanlayici):
        threading.Thread(target=hedef, daemon=True).start()
    dinlenenler = {
        "mesajlar": (MESAJLAR.where(filter=FieldFilter("kimden", "==", "ben"))
                     .where(filter=FieldFilter("durum", "==", "yeni")), dinleyici),
        "aramalar": (ARAMALAR.where(filter=FieldFilter("durum", "in", ["baslat", "bitti"])), arama_dinleyici),
        "arac_istekleri": (ARAC_ISTEKLERI.where(filter=FieldFilter("durum", "==", "yeni")), arac_dinleyici),
    }
    izleyiciler = {}
    while True:
        # Dinleyici koparsa yeniden kur
        for ad, (sorgu, geri_cagri) in dinlenenler.items():
            iz = izleyiciler.get(ad)
            if iz is None or getattr(iz, "is_active", True) is False:
                if iz is not None:
                    log.warning("%s dinleyicisi koptu, yeniden kuruluyor", ad)
                izleyiciler[ad] = sorgu.on_snapshot(geri_cagri)
                log.info("%s dinleniyor", ad)
        time.sleep(30)

if __name__ == "__main__":
    main()
