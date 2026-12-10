#!/usr/bin/env python3
"""
Türkiye Fırsat Sistemi (yerel uygulama, ücretsiz)
-------------------------------------------------
baslat.bat'a çift tıkla (veya: python turkiye_app.py). Tarayıcıda açılır.
İl ve ilçe seçmek isteğe bağlı: boş bırakırsan tüm Türkiye taranır.
Veri: OpenStreetMap (Overpass API). Anahtar, kart, hesap gerekmez.
Sonuçlar veri_turkiye.json dosyasına kaydedilir.
Aynı klasörde olmalı: analiz.py
"""
import concurrent.futures as cf
import csv
import io
import json
import os
import re
import sys
import threading
import time
import urllib.parse
import urllib.request
import webbrowser
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import analiz

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
except Exception:  # noqa
    pass

HERE = os.path.dirname(os.path.abspath(__file__))
DATA_FILE = os.path.join(HERE, "veri_turkiye.json")
OLD_FILE = os.path.join(HERE, "veri.json")          # eski İstanbul sürümü
DIST_FILE = os.path.join(HERE, "ilce_listesi.json")
PORT = 8765
PAGE_SIZE = 300

PROVINCES = [
    "Adana", "Adıyaman", "Afyonkarahisar", "Ağrı", "Aksaray", "Amasya", "Ankara",
    "Antalya", "Ardahan", "Artvin", "Aydın", "Balıkesir", "Bartın", "Batman",
    "Bayburt", "Bilecik", "Bingöl", "Bitlis", "Bolu", "Burdur", "Bursa",
    "Çanakkale", "Çankırı", "Çorum", "Denizli", "Diyarbakır", "Düzce", "Edirne",
    "Elazığ", "Erzincan", "Erzurum", "Eskişehir", "Gaziantep", "Giresun",
    "Gümüşhane", "Hakkâri", "Hatay", "Iğdır", "Isparta", "İstanbul", "İzmir",
    "Kahramanmaraş", "Karabük", "Karaman", "Kars", "Kastamonu", "Kayseri",
    "Kırıkkale", "Kırklareli", "Kırşehir", "Kilis", "Kocaeli", "Konya", "Kütahya",
    "Malatya", "Manisa", "Mardin", "Mersin", "Muğla", "Muş", "Nevşehir", "Niğde",
    "Ordu", "Osmaniye", "Rize", "Sakarya", "Samsun", "Siirt", "Sinop", "Sivas",
    "Şanlıurfa", "Şırnak", "Tekirdağ", "Tokat", "Trabzon", "Tunceli", "Uşak",
    "Van", "Yalova", "Yozgat", "Zonguldak",
]
assert len(PROVINCES) == 81, len(PROVINCES)
PROVINCES.sort(key=analiz.fold)

import ilceler  # noqa: E402  (81 ilin ilçeleri, gömülü: seçimde anında gelir)
STATIC = {p: ilceler.DISTRICTS[p] for p in PROVINCES}
assert set(ilceler.DISTRICTS) == set(PROVINCES)

ENDPOINTS = [
    "https://overpass-api.de/api/interpreter",
    "https://overpass.kumi.systems/api/interpreter",
]
BBOX = (35.7, 42.3, 25.5, 45.0)  # Türkiye (kaba): enlem min/max, boylam min/max

FILTERS = [
    '["shop"]', '["office"]', '["craft"]', '["healthcare"]',
    '["amenity"~"^(restaurant|cafe|fast_food|bar|pub|dentist|doctors|clinic|pharmacy|'
    'veterinary|driving_school|language_school|kindergarten|car_wash|car_rental|'
    'coworking_space|events_venue|studio|ice_cream)$"]',
    '["leisure"~"^(fitness_centre|sports_centre|dance)$"]',
    '["tourism"~"^(hotel|hostel|guest_house|apartment)$"]',
]
CAT_TR = {
    "hairdresser": "Kuaför", "barber": "Berber", "beauty": "Güzellik salonu",
    "restaurant": "Restoran", "cafe": "Kafe", "fast_food": "Fast food",
    "bakery": "Fırın", "pastry": "Pastane", "dentist": "Diş hekimi",
    "doctors": "Doktor", "clinic": "Klinik", "pharmacy": "Eczane",
    "veterinary": "Veteriner", "car_repair": "Oto servis", "car_wash": "Oto yıkama",
    "car": "Oto galeri", "tyres": "Lastikçi", "estate_agent": "Emlak",
    "lawyer": "Avukat", "accountant": "Muhasebe", "insurance": "Sigorta",
    "clothes": "Giyim", "furniture": "Mobilya", "florist": "Çiçekçi",
    "fitness_centre": "Spor salonu", "kindergarten": "Anaokulu",
    "driving_school": "Sürücü kursu", "photographer": "Fotoğrafçı",
    "optician": "Optik", "jewelry": "Kuyumcu", "supermarket": "Market",
    "convenience": "Bakkal", "butcher": "Kasap", "greengrocer": "Manav",
    "mobile_phone": "Telefoncu", "computer": "Bilgisayar", "electronics": "Elektronik",
    "laundry": "Çamaşırhane", "dry_cleaning": "Kuru temizleme", "hotel": "Otel",
    "company": "Şirket", "it": "Bilişim", "architect": "Mimar", "tailor": "Terzi",
    "shoemaker": "Ayakkabı tamircisi", "plumber": "Tesisatçı",
    "electrician": "Elektrikçi", "carpenter": "Marangoz", "locksmith": "Çilingir",
    "printer": "Matbaa", "printing": "Matbaa", "car_rental": "Oto kiralama",
}
CAT_KEYS = ("shop", "amenity", "office", "craft", "healthcare", "leisure", "tourism")

LOCK = threading.Lock()
STATE = {"running": False, "stop": False, "msg": "", "done": 0, "total": 0,
         "version": 0, "errors": []}
# rows: {"İl/İlçe": [satır, ...]}  scanned: {"İl/İlçe": {"t": tarih, "n": toplam, "f": fırsat}}
STORE = {"rows": {}, "scanned": {}}
DIST_CACHE = {}


# --------------------------------------------------------------- kayıt
def load_store():
    if os.path.exists(DATA_FILE):
        try:
            with open(DATA_FILE, encoding="utf-8") as f:
                d = json.load(f)
            STORE["rows"], STORE["scanned"] = d["rows"], d["scanned"]
        except Exception as e:  # noqa
            print("Uyarı: veri dosyası okunamadı:", e)
    elif os.path.exists(OLD_FILE):  # eski İstanbul verisini taşı
        try:
            with open(OLD_FILE, encoding="utf-8") as f:
                old = json.load(f)
            for r in old.get("rows", {}).values():
                if r.get("status") == "iyi":
                    continue
                r["province"] = "İstanbul"
                STORE["rows"].setdefault(f"İstanbul/{r.get('district', '')}", []).append(r)
            for dname, t in old.get("scanned", {}).items():
                k = f"İstanbul/{dname}"
                n = len(STORE["rows"].get(k, []))
                STORE["scanned"][k] = {"t": t, "n": n, "f": n}
            print("Eski İstanbul verisi taşındı.")
        except Exception as e:  # noqa
            print("Uyarı: eski veri taşınamadı:", e)
    if os.path.exists(DIST_FILE):
        try:
            with open(DIST_FILE, encoding="utf-8") as f:
                DIST_CACHE.update(json.load(f))
        except Exception:  # noqa
            pass


def save_store():
    tmp = DATA_FILE + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump({"rows": STORE["rows"], "scanned": STORE["scanned"]}, f, ensure_ascii=False)
    os.replace(tmp, DATA_FILE)


def save_dists():
    with open(DIST_FILE, "w", encoding="utf-8") as f:
        json.dump(DIST_CACHE, f, ensure_ascii=False)


def set_state(**kw):
    with LOCK:
        STATE.update(kw)


# ------------------------------------------------------------- Overpass
def overpass(query, tries=4):
    data = urllib.parse.urlencode({"data": query}).encode()
    last = None
    for attempt in range(tries):
        for ep in ENDPOINTS:
            try:
                req = urllib.request.Request(ep, data=data, headers={
                    "User-Agent": "turkiye-firsat-sistemi/1.0",
                    "Content-Type": "application/x-www-form-urlencoded"})
                with urllib.request.urlopen(req, timeout=260) as r:
                    j = json.loads(r.read().decode("utf-8"))
                rem = str(j.get("remark", "")).lower()
                if "error" in rem or "timed out" in rem or "out of memory" in rem:
                    last = RuntimeError(j["remark"])
                    continue
                return j
            except Exception as e:  # noqa
                last = e
        time.sleep(8 * (attempt + 1))
    raise RuntimeError(f"Overpass sunucusu yanıt vermedi: {last}")


def clean(s):
    return re.sub(r'["\\\n\r]', "", s or "").strip()


def area_p(province):
    pat = re.escape(clean(province)).replace("â", "[âa]")
    return (f'area["name"~"^{pat}$"]["admin_level"="4"]["boundary"="administrative"]->.p;')


def districts_query(province):
    return ("[out:json][timeout:90];" + area_p(province) +
            "rel(pivot.p);out tags bb;"
            'rel(area.p)["admin_level"="6"]["boundary"="administrative"];out tags bb;')


def districts_of(province, tries=4):
    """İlin ilçe adları, OSM'deki yazımıyla (önbellekli). Bulunamazsa []."""
    if province in DIST_CACHE:
        return DIST_CACHE[province]
    data = overpass(districts_query(province), tries)
    prov_bb, cands = None, {}
    for el in data.get("elements", []):
        t, b = el.get("tags", {}), el.get("bounds")
        if t.get("admin_level") == "4" and b:
            prov_bb = b
        elif t.get("admin_level") == "6" and t.get("name"):
            cands[t["name"]] = b
    names = []
    for n, b in cands.items():
        if prov_bb and b:  # komşu ilin sınır ilçelerini ele
            cy, cx = (b["minlat"] + b["maxlat"]) / 2, (b["minlon"] + b["maxlon"]) / 2
            if not (prov_bb["minlat"] <= cy <= prov_bb["maxlat"] and
                    prov_bb["minlon"] <= cx <= prov_bb["maxlon"]):
                continue
        names.append(n)
    names.sort(key=analiz.fold)
    if names:
        DIST_CACHE[province] = names
        save_dists()
    return names


def osm_name(province, district, osm_list):
    """Resmi ilçe adını OSM'deki yazımıyla eşleştir (bulunamazsa aynen kullan)."""
    fd, fp = analiz.fold(district), analiz.fold(province)
    for n in osm_list:
        if analiz.fold(n) == fd:
            return n
    if fd == "merkez":
        for n in osm_list:
            if analiz.fold(n) in (fp, fp + " merkez", "merkez " + fp):
                return n
    return district


def name_filter(province, district):
    d = clean(district)
    if analiz.fold(d) == "merkez":  # merkez ilçe OSM'de il adıyla da geçebilir
        pr = clean(province).replace("â", "[âa]")
        return f'["name"~"^(Merkez|{pr}|{pr} Merkez)$"]'
    return f'["name"="{d}"]'


def build_query(province, district):
    av = "d" if district else "p"
    parts = "".join(f'nwr(area.{av}){f}["name"];' for f in FILTERS)
    head = "[out:json][timeout:200];" + area_p(province)
    if district:
        head += ('rel(area.p)["admin_level"="6"]["boundary"="administrative"]'
                 f'{name_filter(province, district)};map_to_area->.d;')
    return head + f"({parts});out center tags;"


def first(tags, *keys):
    for k in keys:
        v = tags.get(k)
        if v:
            return v.strip()
    return ""


def to_row(el, province, district):
    t = el.get("tags", {})
    name = t.get("name")
    c = el.get("center", {})
    lat, lon = el.get("lat", c.get("lat")), el.get("lon", c.get("lon"))
    if not name or lat is None or lon is None:
        return None
    if not (BBOX[0] <= lat <= BBOX[1] and BBOX[2] <= lon <= BBOX[3]):
        return None
    category = ""
    for k in CAT_KEYS:
        v = t.get(k)
        if v:
            category = CAT_TR.get(v) or (k if v == "yes" else v.replace("_", " "))
            break
    phones = [p.strip() for p in first(t, "phone", "contact:phone", "contact:mobile", "mobile").split(";") if p.strip()]
    street = " ".join(x for x in [t.get("addr:street", ""), t.get("addr:housenumber", "")] if x).strip()
    hood = t.get("addr:neighbourhood") or t.get("addr:suburb") or ""
    place = f"{district}/{province}" if district else province
    address = ", ".join(x for x in [hood, street, place] if x)
    q = urllib.parse.quote(f"{name} {district} {province}".replace("  ", " "))
    email = first(t, "email", "contact:email")
    return {
        "id": f"{el['type']}{el['id']}", "brand": name, "province": province,
        "district": district, "category": category, "address": address,
        "phone": " / ".join(phones[:2]),
        "maps": f"https://www.google.com/maps/search/?api=1&query={q}",
        "website": first(t, "website", "contact:website", "url"),
        "social": first(t, "contact:instagram", "instagram", "contact:facebook", "facebook"),
        "emails": [email] if email else [],
    }


def evaluate(raw, check_sites=True, workers=24):
    """Fırsat satırlarını döndürür (iyi siteler elenir)."""
    def work(r):
        if STATE["stop"]:
            return None
        r = dict(r)
        if r["website"]:
            if not check_sites:
                return None
            osm_emails = r["emails"]
            r.update(analiz.analyze_site(r["website"]))
            r["emails"] = r["emails"] or osm_emails
            if r["status"] == "iyi":
                return None
        else:
            r["status"] = "sosyal" if r["social"] else "yok"
            r["score"] = 70 if r["social"] else 100
            r["issues"] = ["OpenStreetMap'te web sitesi kaydı yok (gerçekte olabilir, Maps'ten doğrula)"]
            if r["social"]:
                r["issues"].insert(0, "Sadece sosyal medya hesabı kayıtlı")
        return r
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        return [r for r in ex.map(work, raw) if r]


# ---------------------------------------------------------------- tarama
def scan(il, ilce, skip_done, check_sites):
    provinces = [il] if il else list(PROVINCES)
    set_state(running=True, stop=False, total=len(provinces), done=0, msg="Başlıyor...", errors=[])
    last_save = 0.0
    dirty = False

    def err(m):
        with LOCK:
            STATE["errors"] = (STATE["errors"] + [m])[-4:]

    try:
        for p in provinces:
            if STATE["stop"]:
                break
            dists = [ilce] if ilce else list(STATIC[p])
            osm_list = None  # OSM'deki yazımlar (ilk ilçede bir kez alınır, önbelleklenir)
            for j, d in enumerate(dists, 1):
                if STATIC.get(p) and ilce and ilce not in STATIC[p]:
                    err(f"{p}: '{ilce}' ilçe listesinde yok")
                    break
                if STATE["stop"]:
                    break
                key = f"{p}/{d}"
                if skip_done and not ilce and key in STORE["scanned"]:
                    continue
                label = f"{p} / {d}"
                if osm_list is None:
                    set_state(msg=f"{p}: hazırlanıyor...")
                    try:
                        osm_list = districts_of(p, tries=2)
                    except RuntimeError:
                        osm_list = []
                set_state(msg=f"{label} taranıyor ({j}/{len(dists)})...")
                try:
                    data = overpass(build_query(p, osm_name(p, d, osm_list)))
                except RuntimeError as e:
                    err(f"{label}: {e}")
                    continue
                raw = [r for r in (to_row(el, p, d) for el in data.get("elements", [])) if r]
                set_state(msg=f"{label}: {len(raw)} işletme, web siteleri kontrol ediliyor ({j}/{len(dists)})...")
                rows = evaluate(raw, check_sites)
                if STATE["stop"]:
                    break  # yarım kalan ilçe kaydedilmez
                rows.sort(key=lambda r: (-r["score"], not r["phone"], r["brand"]))
                with LOCK:
                    STORE["rows"][key] = rows
                    STORE["scanned"][key] = {"t": datetime.now().strftime("%d.%m.%Y %H:%M"),
                                             "n": len(raw), "f": len(rows)}
                    STATE["version"] += 1
                    dirty = True
                    if time.time() - last_save > 10:
                        save_store()
                        last_save, dirty = time.time(), False
                time.sleep(3)  # ücretsiz sunucuya nazik davran
            with LOCK:
                STATE["done"] += 1
        set_state(msg="Durduruldu" if STATE["stop"] else "Bitti")
    except Exception as e:  # noqa
        set_state(msg=f"Hata: {e}")
    finally:
        with LOCK:
            if dirty:
                save_store()
            STATE["running"] = False
            STATE["version"] += 1


# --------------------------------------------------------------- sorgu
def sort_key(r):
    return (-r.get("score", 0), not r.get("phone"), r.get("province", ""), r.get("brand", ""))


def query_rows(p):
    """p: süzgeç sözlüğü (il, ilce, kat, durum, q, tel). (satırlar, sayımlar, seçenekler)"""
    il, ilce, kat, durum = p.get("il", ""), p.get("ilce", ""), p.get("kat", ""), p.get("durum", "")
    q, tel = analiz.fold(p.get("q", "")), p.get("tel") == "1"
    with LOCK:
        groups = list(STORE["rows"].items())
    provs, dists, cats, base_rows = set(), set(), set(), []
    for key, rows in groups:
        kp, kd = key.split("/", 1)
        if rows:
            provs.add(kp)
        if il and kp != il:
            continue
        if rows and kd:
            dists.add(kd)
        if ilce and kd != ilce:
            continue
        base_rows.append(rows)
        for r in rows:
            if r.get("category"):
                cats.add(r["category"])
    out = []
    for rows in base_rows:
        for r in rows:
            if kat and r.get("category") != kat:
                continue
            if durum and r["status"] != durum:
                continue
            if tel and not r.get("phone"):
                continue
            if q:
                hay = analiz.fold(" ".join([r["brand"], r.get("phone", ""), r.get("address", ""),
                                            r.get("category", ""), " ".join(r.get("emails", []))]))
                if q not in hay:
                    continue
            out.append(r)
    out.sort(key=sort_key)
    counts = {}
    for r in out:
        counts[r["status"]] = counts.get(r["status"], 0) + 1
    opts = {"provinces": sorted(provs, key=analiz.fold), "districts": sorted(dists, key=analiz.fold),
            "categories": sorted(cats, key=analiz.fold)}
    return out, counts, opts


def summary():
    with LOCK:
        sc = STORE["scanned"]
        return {"scanned": len(sc), "n": sum(v["n"] for v in sc.values()),
                "f": sum(v["f"] for v in sc.values())}


CSS = """
:root{--bg:#f6f7f9;--card:#fff;--tx:#1b1f24;--mut:#6b7280;--bd:#e5e7eb;--ac:#2563eb;
--red:#dc2626;--org:#d97706;--pur:#7c3aed;--gry:#4b5563}
@media(prefers-color-scheme:dark){:root{--bg:#0f1115;--card:#171a21;--tx:#e8eaed;--mut:#9aa3af;--bd:#2a2f3a;--ac:#6ea0ff}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--tx);font:15px/1.5 system-ui,-apple-system,Segoe UI,Roboto,sans-serif}
header{padding:20px 16px 8px;max-width:1200px;margin:auto}
h1{margin:0 0 4px;font-size:22px}.sub{color:var(--mut);font-size:13px}
.bar,.scanbar{max-width:1200px;margin:10px auto 0;padding:0 16px;display:flex;flex-wrap:wrap;gap:8px;align-items:center}
.bar input,.bar select,.bar button,.scanbar select,.scanbar button{padding:9px 11px;border:1px solid var(--bd);border-radius:8px;background:var(--card);color:var(--tx);font:inherit}
.bar input[type=search]{flex:1;min-width:180px}.bar label,.scanbar label{display:flex;align-items:center;gap:6px;color:var(--mut);font-size:14px}
.bar input[type=checkbox],.scanbar input[type=checkbox]{padding:0}
button{cursor:pointer}
.scanbar{padding-top:10px;border-top:1px solid var(--bd);margin-top:14px}
#go{background:var(--ac);color:#fff;border-color:var(--ac);font-weight:600}
#go:disabled,#stop:disabled{opacity:.45;cursor:default}
#msg{color:var(--mut);font-size:13px}#err{max-width:1200px;margin:4px auto 0;padding:0 16px;color:var(--red);font-size:12px}
.stats{max-width:1200px;margin:10px auto 0;padding:0 16px;display:flex;gap:8px;flex-wrap:wrap}
.chip{background:var(--card);border:1px solid var(--bd);border-radius:999px;padding:3px 12px;font-size:13px}
main{max-width:1200px;margin:12px auto 12px;padding:0 16px;display:grid;grid-template-columns:repeat(auto-fill,minmax(340px,1fr));gap:12px}
.more{max-width:1200px;margin:0 auto 40px;padding:0 16px;text-align:center}
.more button{padding:10px 22px;border:1px solid var(--bd);border-radius:8px;background:var(--card);color:var(--tx);font:inherit}
.card{background:var(--card);border:1px solid var(--bd);border-radius:12px;padding:14px 16px;display:flex;flex-direction:column;gap:6px;cursor:pointer}
.card:hover{border-color:var(--ac)}
.top{display:flex;justify-content:space-between;gap:8px;align-items:flex-start}
.name{font-weight:650;font-size:16px}.cat{color:var(--mut);font-size:13px}
.badge{font-size:12px;font-weight:600;color:#fff;border-radius:6px;padding:2px 8px;white-space:nowrap}
.yok{background:var(--red)}.sosyal{background:var(--pur)}.kotu{background:var(--org)}.calismiyor{background:var(--gry)}
.row{display:flex;gap:8px;font-size:14px;word-break:break-word}.row b{min-width:62px;color:var(--mut);font-weight:500}
a{color:var(--ac);text-decoration:none}a:hover{text-decoration:underline}
ul.is{margin:2px 0 0;padding-left:18px;color:var(--mut);font-size:13px}
.empty{grid-column:1/-1;text-align:center;color:var(--mut);padding:40px}
"""

PAGE = r"""<!doctype html>
<html lang="tr"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Türkiye Fırsat Sistemi</title>
<style>__CSS__</style></head><body>
<header><h1>Türkiye Fırsat Sistemi</h1>
<div class="sub">Web sitesi olmayan veya kötü olan işletmeler · Karta tıklayınca Google Maps açılır</div></header>

<div class="scanbar">
<select id="sil"></select>
<select id="silce" disabled><option value="">Tüm ilçeler</option></select>
<label><input type="checkbox" id="skip" checked> Taranmış ilçeleri atla</label>
<label><input type="checkbox" id="chk" checked> Web sitelerini kontrol et</label>
<button id="go">Tara</button><button id="stop" disabled>Durdur</button>
<span id="msg"></span></div>
<div id="err"></div>

<div class="bar">
<input type="search" id="q" placeholder="İşletme, telefon, adres ara...">
<select id="fil"></select><select id="filce"></select><select id="kat"></select>
<select id="dur"><option value="">Tüm durumlar</option><option value="yok">Web sitesi yok</option>
<option value="sosyal">Sadece sosyal medya</option><option value="kotu">Kötü site</option>
<option value="calismiyor">Site açılmıyor</option></select>
<label><input type="checkbox" id="ph"> Telefonu olanlar</label>
<button id="csv">CSV indir</button></div>
<div class="stats" id="stats"></div>
<main id="list"></main>
<div class="more" id="more"></div>

<script>
const PAGE=__PAGE__;
const L={yok:"Web sitesi yok",sosyal:"Sadece sosyal medya",kotu:"Kötü site",calismiyor:"Site açılmıyor"};
const $=id=>document.getElementById(id);
const esc=s=>String(s??"").replace(/[&<>"']/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
let shown=0,total=0,lastVer=-1,lastLoad=0,timer=null,loadedProv=false;

function opts(sel,first,list,keep){
 const v=keep??sel.value;
 sel.innerHTML=`<option value="">${esc(first)}</option>`+list.map(x=>`<option>${esc(x)}</option>`).join("");
 if(list.includes(v))sel.value=v;
}
function params(extra){
 const p=new URLSearchParams({il:$("fil").value,ilce:$("filce").value,kat:$("kat").value,durum:$("dur").value,q:$("q").value,tel:$("ph").checked?"1":"0"});
 for(const k in (extra||{}))p.set(k,extra[k]);return p;
}
async function load(keep){
 const lim=keep?Math.max(shown,PAGE):PAGE;
 const j=await (await fetch("/api/rows?"+params({offset:0,limit:lim}))).json();
 opts($("fil"),"Tüm iller",j.opts.provinces);
 opts($("filce"),"Tüm ilçeler",j.opts.districts);
 opts($("kat"),"Tüm kategoriler",j.opts.categories);
 $("list").innerHTML="";shown=0;total=j.total;
 draw(j.rows);
 $("stats").innerHTML=`<span class="chip"><b>${j.total}</b> fırsat</span>`+Object.keys(j.counts).map(k=>`<span class="chip">${L[k]}: ${j.counts[k]}</span>`).join("");
 if(!j.total)$("list").innerHTML='<div class="empty">Sonuç yok. Yukarıdan il/ilçe seçip Tara\'ya bas (boş bırakırsan tüm Türkiye taranır).</div>';
}
function draw(rows){
 $("list").insertAdjacentHTML("beforeend",rows.map(d=>{
  const site=d.website?`<a href="${esc(d.website)}" target="_blank" rel="noopener">${esc(d.website.replace(/^https?:\/\/(www\.)?/,"").slice(0,48))}</a>`:"—";
  const tel=d.phone?`<a href="tel:${esc(d.phone.replace(/\s/g,""))}">${esc(d.phone)}</a>`:"—";
  const em=(d.emails&&d.emails.length)?d.emails.map(e=>`<a href="mailto:${esc(e)}">${esc(e)}</a>`).join(", "):"—";
  const place=[d.province,d.district].filter(Boolean).join(" / ");
  return `<div class="card" tabindex="0" title="Google Maps'te aç" data-m="${esc(d.maps)}"><div class="top"><div><div class="name">${esc(d.brand)}</div><div class="cat">${esc(place)}${place&&d.category?" · ":""}${esc(d.category)}</div></div><span class="badge ${d.status}">${L[d.status]}</span></div>
<div class="row"><b>Telefon</b><span>${tel}</span></div>
<div class="row"><b>E-posta</b><span>${em}</span></div>
<div class="row"><b>Site</b><span>${site}</span></div>
<div class="row"><b>Adres</b><span>${esc(d.address)}</span></div>
${(d.issues&&d.issues.length)?`<ul class="is">${d.issues.map(i=>`<li>${esc(i)}</li>`).join("")}</ul>`:""}</div>`}).join(""));
 shown+=rows.length;
 $("more").innerHTML=shown<total?`<button id="moreb">Daha fazla göster (${shown}/${total})</button>`:"";
 const b=$("moreb");if(b)b.onclick=async()=>{
  const j=await (await fetch("/api/rows?"+params({offset:shown,limit:PAGE}))).json();draw(j.rows)};
}
["fil","filce","kat","dur","ph"].forEach(i=>$(i).addEventListener("input",()=>{if(i==="fil")$("filce").value="";load()}));
let qt;$("q").addEventListener("input",()=>{clearTimeout(qt);qt=setTimeout(load,250)});
function openCard(c){if(c&&c.dataset.m)window.open(c.dataset.m,"_blank","noopener")}
$("list").addEventListener("click",e=>{if(e.target.closest("a"))return;openCard(e.target.closest(".card"))});
$("list").addEventListener("keydown",e=>{if(e.key==="Enter")openCard(e.target.closest(".card"))});
$("csv").onclick=()=>{location.href="/api/csv?"+params()};

/* ---- tarama kutuları ---- */
const DIST=__DIST__;
$("sil").innerHTML='<option value="">Tüm Türkiye (81 il)</option>'+Object.keys(DIST).map(x=>`<option>${esc(x)}</option>`).join("");
$("sil").addEventListener("input",()=>{
 const il=$("sil").value,s=$("silce");
 s.innerHTML='<option value="">Tüm ilçeler</option>'+(DIST[il]||[]).map(x=>`<option>${esc(x)}</option>`).join("");
 s.value="";s.disabled=!il;
});
$("go").onclick=async()=>{
 const il=$("sil").value,ilce=$("silce").value;
 if(!il&&!confirm("Tüm Türkiye taranacak. Bu SAATLER (hatta günler) sürebilir. İstediğin zaman Durdur'a basabilir, sonra kaldığın yerden devam edebilirsin. Başlansın mı?"))return;
 await fetch("/api/scan",{method:"POST",headers:{"Content-Type":"application/json"},body:JSON.stringify({il,ilce,skip:$("skip").checked,chk:$("chk").checked})});
 tick();
};
$("stop").onclick=async()=>{await fetch("/api/stop",{method:"POST",headers:{"Content-Type":"application/json"},body:"{}"});$("msg").textContent="Durduruluyor...";};

async function tick(){
 clearTimeout(timer);
 const s=await (await fetch("/api/status")).json();
 $("go").disabled=s.running;$("stop").disabled=!s.running;
 const sum=`Taranan ilçe: ${s.sum.scanned} · İşletme: ${s.sum.n} · Fırsat: ${s.sum.f}`;
 $("msg").textContent=s.running?`${s.msg} [${s.done}/${s.total} il] · ${sum}`:((s.msg?s.msg+" · ":"")+sum);
 $("err").textContent=(s.errors||[]).join(" | ");
 if(s.version!==lastVer&&(!s.running||Date.now()-lastLoad>12000)){lastVer=s.version;lastLoad=Date.now();await load(true)}
 if(s.running)timer=setTimeout(tick,3000);
}
tick();
</script></body></html>""".replace("__CSS__", CSS).replace("__PAGE__", str(PAGE_SIZE)).replace(
    "__DIST__", json.dumps(STATIC, ensure_ascii=False))


# ------------------------------------------------------------------ HTTP
class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, body, ctype="application/json; charset=utf-8", headers=None):
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _params(self):
        qs = urllib.parse.urlparse(self.path).query
        return {k: v[0] for k, v in urllib.parse.parse_qs(qs).items()}

    def do_GET(self):
        path = urllib.parse.urlparse(self.path).path
        p = self._params()
        if path in ("/", "/index.html"):
            self._send(200, PAGE, "text/html; charset=utf-8")
        elif path == "/api/meta":
            self._send(200, json.dumps({"provinces": PROVINCES, "districts": STATIC}, ensure_ascii=False))
        elif path == "/api/status":
            with LOCK:
                st = dict(STATE)
            st["sum"] = summary()
            self._send(200, json.dumps(st, ensure_ascii=False))
        elif path == "/api/districts":
            il = p.get("il", "")
            if il not in PROVINCES:
                return self._send(400, '{"districts":[]}')
            try:
                d = districts_of(il)
            except RuntimeError as e:
                return self._send(200, json.dumps({"districts": [], "error": str(e)}, ensure_ascii=False))
            self._send(200, json.dumps({"districts": d}, ensure_ascii=False))
        elif path == "/api/rows":
            rows, counts, opts = query_rows(p)
            try:
                off, lim = max(0, int(p.get("offset", 0))), min(1000, int(p.get("limit", PAGE_SIZE)))
            except ValueError:
                off, lim = 0, PAGE_SIZE
            self._send(200, json.dumps({"rows": rows[off:off + lim], "total": len(rows),
                                        "counts": counts, "opts": opts}, ensure_ascii=False))
        elif path == "/api/csv":
            rows, _, _ = query_rows(p)
            buf = io.StringIO()
            w = csv.writer(buf)
            w.writerow(["Marka", "İl", "İlçe", "Kategori", "Durum", "Telefon", "E-posta", "Site", "Adres", "Harita", "Sorunlar"])
            names = {"yok": "Web sitesi yok", "sosyal": "Sadece sosyal medya", "kotu": "Kötü site", "calismiyor": "Site açılmıyor"}
            for r in rows:
                w.writerow([r["brand"], r["province"], r["district"], r.get("category", ""), names.get(r["status"], r["status"]),
                            r.get("phone", ""), "; ".join(r.get("emails", [])), r.get("website", ""),
                            r.get("address", ""), r.get("maps", ""), "; ".join(r.get("issues", []))])
            self._send(200, "﻿" + buf.getvalue(), "text/csv; charset=utf-8",
                       {"Content-Disposition": 'attachment; filename="turkiye_firsatlar.csv"'})
        else:
            self._send(404, "{}")

    def do_POST(self):
        path = urllib.parse.urlparse(self.path).path
        if not self.headers.get("Content-Type", "").startswith("application/json"):
            return self._send(400, '{"error":"json gerekli"}')
        try:
            n = int(self.headers.get("Content-Length", 0))
            req = json.loads(self.rfile.read(n).decode("utf-8") or "{}")
        except Exception:  # noqa
            return self._send(400, '{"error":"bad request"}')
        if path == "/api/stop":
            set_state(stop=True)
            return self._send(200, '{"ok":true}')
        if path != "/api/scan":
            return self._send(404, "{}")
        il, ilce = req.get("il", ""), clean(req.get("ilce", ""))[:80]
        if il and il not in PROVINCES:
            return self._send(400, '{"error":"geçersiz il"}')
        if ilce and not il:
            return self._send(400, '{"error":"ilçe için il seç"}')
        with LOCK:
            if STATE["running"]:
                return self._send(409, '{"error":"tarama zaten sürüyor"}')
            STATE["running"] = True
        threading.Thread(target=scan, args=(il, ilce, bool(req.get("skip", True)), bool(req.get("chk", True))),
                         daemon=True).start()
        self._send(200, '{"ok":true}')


def serve(port=PORT, open_browser=True):
    load_store()
    srv = None
    for pt in range(port, port + 10):
        try:
            srv = ThreadingHTTPServer(("127.0.0.1", pt), Handler)
            break
        except OSError:
            continue
    if srv is None:
        sys.exit("Uygun port bulunamadı. Açık olan başka bir pencere varsa kapatıp tekrar dene.")
    url = f"http://127.0.0.1:{srv.server_address[1]}/"
    print(f"Türkiye Fırsat Sistemi çalışıyor: {url}")
    print("Kapatmak için bu pencereyi kapat (veya Ctrl+C).")
    if open_browser:
        threading.Timer(0.8, lambda: webbrowser.open(url)).start()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    serve()
