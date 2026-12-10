"""Web sitesi analizi (Türkiye Fırsat Sistemi). Ek paket gerekmez."""
import re
import ssl
import time
import urllib.error
import urllib.request
from datetime import datetime
from urllib.parse import urlparse

def fold(s):
    """Türkçe karakterleri ve büyük/küçük harfi eşitle (karşılaştırma için)."""
    s = (s or "").replace("İ", "i").replace("I", "ı").lower()
    return s.translate(str.maketrans("çğıöşüâî", "cgiosuai"))




SOCIAL_DOMAINS = (
    "facebook.com", "instagram.com", "twitter.com", "x.com", "tiktok.com",
    "youtube.com", "linkedin.com", "wa.me", "whatsapp.com", "linktr.ee",
    "t.me", "sahibinden.com", "yelp.com", "foursquare.com", "tripadvisor.com",
    "yemeksepeti.com", "getir.com", "trendyol.com", "hepsiburada.com",
)
FREE_BUILDERS = (
    "wixsite.com", "business.site", "blogspot.com", "weebly.com",
    "wordpress.com", "webnode.", "site123.me", "jimdosite.com",
    "godaddysites.com", "square.site", "mystrikingly.com", "000webhostapp.com",
)
PARKED_HINTS = (
    "domain satılık", "bu domain", "this domain", "under construction",
    "yapım aşamasında", "yapim asamasinda", "coming soon", "çok yakında",
    "default web site page", "index of /", "it works!", "account suspended",
    "hesap askıya",
)
BAD_EMAIL = (".png", ".jpg", ".jpeg", ".gif", ".webp", ".svg", ".css", ".js",
             "sentry", "wixpress", "example.", "yourdomain", "domain.com",
             "email.com", "u003e")
UA = ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
      "(KHTML, like Gecko) Chrome/124.0 Safari/537.36")
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+\-]+@[A-Za-z0-9\-]+(?:\.[A-Za-z0-9\-]+)*\.[A-Za-z]{2,}")




def _get(url, verify=True, timeout=10):
    ctx = ssl.create_default_context() if verify else ssl._create_unverified_context()
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Language": "tr,en;q=0.8"})
    t0 = time.time()
    with urllib.request.urlopen(req, timeout=timeout, context=ctx) as r:
        raw = r.read(400_000)
        charset = r.headers.get_content_charset() or "utf-8"
        return (raw.decode(charset, errors="replace"), r.geturl(), time.time() - t0)


def extract_emails(text):
    found = set()
    for m in EMAIL_RE.findall(text):
        m = m.strip(".").lower()
        if not any(b in m for b in BAD_EMAIL):
            found.add(m)
    return found


def analyze_site(url):
    """Döner: dict(status, score, issues, emails)"""
    host = urlparse(url).netloc.lower().replace("www.", "")
    if any(host == d or host.endswith("." + d) for d in SOCIAL_DOMAINS):
        return {"status": "sosyal", "score": 70, "emails": [],
                "issues": ["Sadece sosyal medya / platform sayfası var, kendi sitesi yok"]}

    issues, score, ssl_bad = [], 0, False
    try:
        try:
            page, final, took = _get(url)
        except (ssl.SSLError, urllib.error.URLError) as e:
            reason = str(getattr(e, "reason", e))
            if "CERTIFICATE" in reason.upper() or "SSL" in reason.upper():
                page, final, took = _get(url, verify=False)
                ssl_bad = True
            else:
                raise
    except Exception as e:  # noqa
        return {"status": "calismiyor", "score": 100, "emails": [],
                "issues": [f"Site açılmıyor ({type(e).__name__})"]}

    low = page.lower()
    if ssl_bad:
        score += 30; issues.append("SSL sertifikası geçersiz/süresi dolmuş")
    if final.startswith("http://"):
        score += 20; issues.append("HTTPS yok (güvenli değil)")
    if 'name="viewport"' not in low and "name='viewport'" not in low:
        score += 25; issues.append("Mobil uyumlu değil")
    if took > 4:
        score += 15; issues.append(f"Çok yavaş açılıyor ({took:.1f} sn)")
    fhost = urlparse(final).netloc.lower()
    if any(b in fhost for b in FREE_BUILDERS):
        score += 20; issues.append("Ücretsiz alt alan adı (kendi domaini yok)")
    if any(h in low for h in PARKED_HINTS):
        score += 40; issues.append("Boş / yapım aşamasında / park edilmiş sayfa")
    if "<title" not in low or re.search(r"<title[^>]*>\s*</title>", low):
        score += 5; issues.append("Sayfa başlığı yok")
    if len(re.sub(r"<[^>]+>", " ", page)) < 1500:
        score += 15; issues.append("Neredeyse boş sayfa")
    if "<marquee" in low or "<font " in low or "<blink" in low or "swfobject" in low:
        score += 10; issues.append("Eski teknoloji (marquee/font/flash)")
    years = [int(y) for y in re.findall(r"(?:©|&copy;|copyright)[^0-9]{0,40}((?:19|20)\d{2})", low)]
    if years and max(years) <= datetime.now().year - 3:
        score += 15; issues.append(f"Telif yılı eski ({max(years)}), güncellenmemiş")

    emails = extract_emails(page)
    for m in re.findall(r'mailto:([^"\'?>\s]+)', page, flags=re.I):
        emails |= extract_emails(m)
    if not emails:  # iletişim sayfasına bak
        links = re.findall(r'href=["\']([^"\']+)["\']', page, flags=re.I)
        cands = [l for l in links if re.search(r"ileti[sş]im|contact|bize-?ula|hakk[ıi]m", l, re.I)]
        base = final if final.endswith("/") else final + "/"
        for l in cands[:2]:
            try:
                from urllib.parse import urljoin
                sub, _, _ = _get(urljoin(base, l), verify=not ssl_bad, timeout=8)
                emails |= extract_emails(sub)
                for m in re.findall(r'mailto:([^"\'?>\s]+)', sub, flags=re.I):
                    emails |= extract_emails(m)
            except Exception:  # noqa
                pass
            if emails:
                break

    status = "kotu" if score >= 40 else "iyi"
    return {"status": status, "score": min(score, 99), "issues": issues,
            "emails": sorted(emails)[:3]}


