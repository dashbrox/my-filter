import requests
import gzip
import xml.etree.ElementTree as ET
import re
import os
import json
import time
import unicodedata
from difflib import SequenceMatcher
from datetime import datetime, timedelta, timezone
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from collections import defaultdict, Counter

# =========================
# CONFIGURACIÓN
# =========================

EPG_COUNTRY_CODES = """
ar bo ca co cl cr do ec sv gt
hn it mx py pe es gb uy ve
""".split()

MITV_COUNTRIES = {'ar', 'cl', 'co', 'gt', 'hn', 'mx', 'pe', 'py', 'sv'}

SPECIAL_EPG = {
    'gb': "https://github.com/dashbrox/otherepg/raw/refs/heads/master/guides/sky.com/guide.xml",
    'es': "https://github.com/dashbrox/otherepg/raw/refs/heads/master/guides/guia_limpia.xml",
}

MITV_BASE = "https://github.com/dashbrox/otherepg/raw/refs/heads/master/guides/mi.tv"

EPG_MITV_AR = f"{MITV_BASE}/ar.xml"
EPG_MITV_CL = f"{MITV_BASE}/cl.xml"
EPG_MITV_CO = f"{MITV_BASE}/co.xml"
EPG_MITV_GT = f"{MITV_BASE}/gt.xml"
EPG_MITV_HN = f"{MITV_BASE}/hn.xml"
EPG_MITV_MX = f"{MITV_BASE}/mx.xml"
EPG_MITV_PE = f"{MITV_BASE}/pe.xml"
EPG_MITV_PY = f"{MITV_BASE}/py.xml"
EPG_MITV_SV = f"{MITV_BASE}/sv.xml"

# =========================
# EPG US PERSONALIZADO
# =========================
#
# Guía filtrada desde iptv-epg.org/files/epg-us.xml
# y publicada por GitHub Actions en:
#
# guides/epg-us-custom.xml.gz
#
# IMPORTANTE:
# El archivo es .xml.gz, no .gza
#

EPG_US_CUSTOM = (
    "https://github.com/dashbrox/otherepg/raw/"
    "refs/heads/master/guides/epg-us-custom.xml.gz"
)

# =========================
# CONSTRUCCIÓN DE FUENTES EPG
# =========================

EPG_URLS = []

for code in EPG_COUNTRY_CODES:
    if code in MITV_COUNTRIES:
        continue

    if code in SPECIAL_EPG:
        EPG_URLS.append(SPECIAL_EPG[code])
    else:
        EPG_URLS.append(
            f"https://iptv-epg.org/files/epg-{code}.xml"
        )

EPG_URLS += [
    "https://epgshare01.online/epgshare01/epg_ripper_RAKUTEN1.xml.gz",
    "https://epgshare01.online/epgshare01/epg_ripper_PLEX1.xml.gz",
    "https://helmerluzo.github.io/RakutenTV_HL/epg/RakutenTV.xml.gz",
    "https://epgshare01.online/epgshare01/epg_ripper_IT1.xml.gz",
]

EPG_URLS += [
    EPG_MITV_AR,
    EPG_MITV_CL,
    EPG_MITV_CO,
    EPG_MITV_GT,
    EPG_MITV_HN,
    EPG_MITV_MX,
    EPG_MITV_PE,
    EPG_MITV_PY,
    EPG_MITV_SV,
]

# Nueva fuente EPG de tvpassport.com
EPG_URLS.append(
    "https://raw.githubusercontent.com/dashbrox/otherepg/"
    "refs/heads/master/guides/tvpassport.com/guide.xml"
)

# =========================
# NUEVA FUENTE: EPG US FILTRADO
# =========================
#
# Se añade como una fuente más y el deduplicador posterior
# evita que una misma URL aparezca dos veces.
#

EPG_URLS.append(EPG_US_CUSTOM)

EPG_URLS = list(dict.fromkeys(EPG_URLS))

CHANNELS_FILE = "channels.txt"
OUTPUT_FILE = "guia.xml.gz"
TEMP_INPUT = "temp_input.xml"
TEMP_OUTPUT = "output_temp.xml"
CACHE_FILE = "api_cache.json"

CACHE_MAX_AGE_DAYS = 5
CACHE_MAX_AGE_SECONDS = CACHE_MAX_AGE_DAYS * 24 * 60 * 60

TMDB_API_KEY = os.getenv("TMDB_API_KEY", "").strip()

FORCE_SEASON_EPISODE_IN_TITLE_ONLY = True
REMOVE_SUBTITLE_ENTIRELY = False

# Marcador 'nuevo' que se muestra al final del título
NEW_DISPLAY_MARKER = " ᴺᵉʷ"

DOWNLOAD_TIMEOUT = (20, 120)
API_TIMEOUT = (5, 10)
MAX_RETRIES = 2
USER_AGENT = "xmltv-title-normalizer/3.2-Universal"

# TTL de negativos (404 de TMDB), revalidación diaria del mapa de temporada
# y cortacircuitos tras N fallos transitorios consecutivos.
TMDB_NEGATIVE_TTL_SECONDS = 2 * 24 * 60 * 60
TMDB_SEASON_MAP_REVALIDATE_SECONDS = 24 * 60 * 60
TMDB_BREAKER_LIMIT = 10

LATAM_FEED_CODES = {
    "ar", "bo", "br", "cl", "co", "cr", "do", "ec", "sv",
    "gt", "hn", "mx", "ni", "pa", "py", "pe", "uy", "ve"
}

IBERO_SPANISH_CODES = LATAM_FEED_CODES | {"es"}
TVMAZE_AUTHORITATIVE_COUNTRY_CODES = {"us", "gb", "ca"}

STOPWORDS = {
    "de", "la", "el", "los", "las", "un", "una", "unos", "unas",
    "y", "o", "en", "por", "para", "con", "sin", "del", "al",
    "que", "se", "su", "sus", "the", "a", "an", "and", "of", "to", "in"
}

SPANISH_MINOR_WORDS = {
    "a", "al", "ante", "bajo", "cabe", "con", "contra", "de", "del",
    "desde", "durante", "en", "entre", "hacia", "hasta", "mediante",
    "para", "por", "segun", "según", "sin", "so", "sobre", "tras",
    "y", "e", "o", "u", "ni", "pero", "mas",
    "el", "la", "los", "las", "lo",
    "un", "una", "unos", "unas",
    # Posesivos/determinantes breves que el criterio editorial mantiene
    # en minúscula dentro del título (nunca en primera/última posición).
    "tu", "tus", "su", "sus", "mi", "mis",
    "vs", "v"
}

ENGLISH_MINOR_WORDS = {
    "a", "an", "the", "and", "but", "or", "nor", "for", "so", "yet",
    "at", "by", "in", "of", "on", "to", "vs", "v",
    "as", "if", "with", "en",
}

SPANISH_TITLE_LANGS = {
    "es", "es-419", "es-mx", "es-ar", "es-co", "es-cl",
    "es-pe", "es-us", "es-es"
}

KNOWN_ACRONYMS = {
    "TV", "HD", "SD", "UHD", "FHD", "4K", "8K", "3D",
    "HBO", "CNN", "BBC", "FBI", "CIA", "CSI", "NCIS",
    "SWAT", "UFC", "USA", "UK", "FX", "AXN", "AMC",
    "TNT", "TCM", "MTV", "VH1", "DW", "DAZN",
    "EPG", "TMDB", "TVMAZE",
    "AM", "PM",
    # Siglas frecuentes en títulos de películas/series
    "ET", "U2", "MIB", "UFO", "JFK", "KGB", "DEA", "NSA",
    "NBA", "NFL", "MLB", "NHL", "WWE", "ESPN", "ABC", "NBC",
    "CBS", "FOX", "TLC", "BET", "CMT", "TBS", "DIY", "HGTV",
    "WWII", "WW2", "ATM", "SUV", "T2", "X2", "VIP", "GQ",
    "IQ", "AC", "DC", "LEGO", "NY",
    # Numerales romanos de secuelas (Blade II, Rocky V): conservar tal cual
    "II", "III", "IV", "VI", "VII", "VIII", "IX",
    "XI", "XII", "XIII", "XIV", "XV", "XVI", "XVII", "XVIII", "XIX", "XX",
    "V", "X",
}

# Versión en minúsculas para consulta rápida
KNOWN_ACRONYMS_LOWER = {a.lower() for a in KNOWN_ACRONYMS}

KNOWN_ACRONYMS |= {
    "NASA", "PGA", "GP", "F1", "NCAA", "PBS", "TSN", "MI5", "MI6",
    "NASCAR", "MLS", "AEW", "PBR", "UEFA", "FIFA",
    "EST", "EDT", "CST", "CDT", "MST", "MDT", "PST", "PDT",
    "CEO", "CFO", "COO", "NGO", "MVP", "POV", "GDP", "EU",
    # Siglas y abreviaturas detectadas en la guía (especialmente TSN/deportes).
    "IIHF", "CFP", "PWHL", "TNF", "SC", "FC", "KSA", "UAE",
}
KNOWN_ACRONYMS_LOWER = {a.lower() for a in KNOWN_ACRONYMS}

# Tokens TODO-MAYÚSCULAS con grafía estilizada oficial
STYLIZED_TOKENS = {
    "motogp": "MotoGP",
    "macgyver": "MacGyver",
    "macgruber": "MacGruber",
}

# Marca + número: 'Fox 5' -> 'FOX 5'
BRAND_NUMBER_TOKENS = {"fox": "FOX"}

# Prefijos de sigla válidos ante dígitos (NBC4, GMA3, PIX11, MS70)
ACRONYM_DIGIT_PREFIXES = KNOWN_ACRONYMS_LOWER | {"gma", "pix", "ms"}

# Romano válido que también es palabra real ('mi', 'mix'): nunca se trata como sigla
ROMAN_WORD_EXCLUDES = {
    "mi", "di", "id", "li", "vi", "xi", "liv", "civ", "div", "mix",
}

# Apellidos tras 'De'/'Del' (De Niro, Del Toro): el conector no pasa a minúscula
SURNAME_CONTINUATIONS = {
    "niro", "toro", "pablo", "minaur", "ravin", "armas", "cruz", "hoya",
    "fuente", "jesus", "jesús", "león", "leon", "grasse", "palma", "vito",
    "jong", "ligt", "gea", "bruyne", "piero", "potro", "zerbi",
    "laurentiis", "havilland", "delorean",
}

# Palabras funcionales para detectar el idioma de un segmento de título
SPANISH_DETECT_WORDS = {
    "de", "la", "el", "los", "las", "del", "al", "un", "una", "que", "es",
    "con", "por", "para", "en", "según", "señor", "señora", "más",
}
ENGLISH_DETECT_WORDS = {
    "the", "of", "and", "to", "in", "on", "at", "for", "with", "from",
    "is", "was", "are", "be", "been", "by", "that", "this", "as", "but",
    "not", "did", "went",
}
SPANISH_ACCENT_RE = re.compile(r"[áéíóúüñÁÉÍÓÚÜÑ¿¡]")

# Marcas invisibles bidi/FSI/PDI que TMDB arrastra en nombres de episodio
INVISIBLE_MARKS_RE = re.compile(r"[\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff]")

# Conectores cortos (<=3 letras) que van en minúscula en medio del título.
# Los de 4+ letras y los artículos quedan fuera: el estilo AP los capitaliza.
SHORT_MINOR_SURGICAL_ES = {
    "de", "del", "al", "en", "con", "sin", "por", "a", "y", "e", "o", "u",
    "un", "una", "vs",
}
SHORT_MINOR_SURGICAL_EN = {
    "a", "an", "the", "and", "but", "or", "nor", "for", "as", "at", "by",
    "in", "of", "on", "to", "if", "vs", "en",
}

# Las claves deben coincidir con canonical_channel_id(), que devuelve minúsculas.
CHANNEL_TIME_OFFSETS = {
    "lifetime.ar": +11,
    "warnerchannel.gt": -2,
}

EPG_ES1 = "https://epgshare01.online/epgshare01/epg_ripper_ES1.xml.gz"
EPG_RAKUTEN = "https://helmerluzo.github.io/RakutenTV_HL/epg/RakutenTV.xml.gz"
EPG_IT = "https://epgshare01.online/epgshare01/epg_ripper_IT1.xml.gz"
EPG_RAKUTEN2 = "https://epgshare01.online/epgshare01/epg_ripper_RAKUTEN1.xml.gz"
EPG_MITV = EPG_MITV_GT

CHANNEL_SOURCE_RULES = {}

# =========================
# SESIÓN HTTP
# =========================

def build_session():
    session = requests.Session()
    retry = Retry(
        total=MAX_RETRIES,
        connect=MAX_RETRIES,
        read=MAX_RETRIES,
        backoff_factor=1,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset(["GET"]),
        raise_on_status=False,
    )
    adapter = HTTPAdapter(
        max_retries=retry,
        pool_connections=20,
        pool_maxsize=20
    )
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    session.headers.update({"User-Agent": USER_AGENT})
    return session


SESSION = build_session()

# =========================
# CACHE
# =========================

api_cache = {}


def now_ts():
    return int(time.time())


def _entry_max_age_seconds(entry):
    """TTL de la entrada; las negativas (404) expiran antes que el caché general."""
    try:
        ttl = int(entry.get("ttl") or 0)
    except Exception:
        ttl = 0
    return ttl if ttl > 0 else CACHE_MAX_AGE_SECONDS


def purge_old_cache():
    global api_cache

    cleaned = {}

    for key, value in api_cache.items():
        if (
            isinstance(value, dict)
            and "ts" in value
            and "data" in value
        ):
            try:
                if int(value["ts"]) >= now_ts() - _entry_max_age_seconds(value):
                    cleaned[key] = value
            except Exception:
                pass

    removed = len(api_cache) - len(cleaned)
    api_cache = cleaned

    if removed:
        print(
            f"Caché limpiado: {removed} entradas expiradas.",
            flush=True
        )


def cache_get(key):
    entry = api_cache.get(key)

    if not isinstance(entry, dict):
        return None

    if "ts" not in entry or "data" not in entry:
        return None

    try:
        if int(entry["ts"]) < (
            now_ts() - _entry_max_age_seconds(entry)
        ):
            api_cache.pop(key, None)
            return None
    except Exception:
        api_cache.pop(key, None)
        return None

    return entry["data"]


def cache_get_entry(key):
    """Entrada completa del caché (dict con 'ts' y 'data') o None si no
    existe o está expirada. Distingue 'cacheado como null' de 'no está
    en caché', que cache_get() no puede separar."""
    entry = api_cache.get(key)
    if not isinstance(entry, dict):
        return None
    if "ts" not in entry or "data" not in entry:
        return None
    try:
        if int(entry["ts"]) < (now_ts() - _entry_max_age_seconds(entry)):
            api_cache.pop(key, None)
            return None
    except Exception:
        api_cache.pop(key, None)
        return None
    return entry


def cache_set(key, data, max_age_seconds=None):
    entry = {
        "ts": now_ts(),
        "data": data
    }
    if max_age_seconds:
        entry["ttl"] = int(max_age_seconds)
    api_cache[key] = entry


if os.path.exists(CACHE_FILE):
    try:
        with open(
            CACHE_FILE,
            "r",
            encoding="utf-8"
        ) as f:
            api_cache = json.load(f)

        purge_old_cache()

        print(
            f"Caché cargado: {len(api_cache)} entradas vigentes.",
            flush=True
        )

    except Exception:
        api_cache = {}


def save_cache():
    purge_old_cache()

    with open(
        CACHE_FILE,
        "w",
        encoding="utf-8"
    ) as f:
        json.dump(
            api_cache,
            f,
            ensure_ascii=False,
            indent=2
        )


# =========================
# ALIAS MANUALES DE CANALES
# =========================

CHANNEL_EQUIVALENCE = {}

def normalize_mitv_channel_id(ch_id):
    if not ch_id:
        return ch_id
    ch_id = ch_id.strip()
    match = re.match(r"^([a-z]{2})#(.+)$", ch_id, re.IGNORECASE)
    if match:
        country = match.group(1).lower()
        rest = match.group(2).strip()
        rest = rest.replace("-", "")
        return f"{country}.{rest}"
    return ch_id

def build_channel_alias_map():
    alias_to_canonical = {}
    for canonical_id, aliases in CHANNEL_EQUIVALENCE.items():
        canonical_norm = normalize_mitv_channel_id(canonical_id)
        alias_to_canonical[canonical_norm] = canonical_norm
        for alias in aliases:
            alias_norm = normalize_mitv_channel_id(alias)
            alias_to_canonical[alias_norm] = canonical_norm
    return alias_to_canonical

CHANNEL_ALIAS_MAP = build_channel_alias_map()

def canonical_channel_id(ch_id):
    if not ch_id:
        return ch_id
    ch_id = normalize_mitv_channel_id(ch_id)
    ch_id = CHANNEL_ALIAS_MAP.get(ch_id, ch_id)
    return ch_id.lower()

# =========================
# IDENTIDAD DE SEÑAL (país, red, calificador regional)
# =========================
# La identidad solo gobierna el matching contra channels.txt, el bloqueo de
# fuente y el contexto de deduplicación; el ID de salida de la guía sigue
# siendo canonical_channel_id.

SIGNAL_COUNTRY_CODES = {
    "ar", "bo", "br", "ca", "cl", "co", "cr", "do", "ec", "sv", "gt",
    "hn", "mx", "ni", "pa", "py", "pe", "uy", "ve", "us", "gb", "uk",
    "es", "it", "de", "fr", "pt", "be", "nl", "au", "nz", "jp", "kr",
    "in", "ru", "cn", "cz", "dk", "fi", "no", "se", "at", "ch", "ie",
    "pl", "gr", "hu", "ro", "tr", "il", "za", "ae", "sa",
}

def channel_signal_key(ch_id):
    """Identidad de señal: (país, red, calificador regional).

    Normaliza a la MISMA clave todas las escrituras de una misma señal:
      'mx#ESPN' == 'ESPN.mx' == 'mx.espn' -> ('mx', 'espn', '')
      'gt#hbo-family' == 'HBOFamily.gt'   -> ('gt', 'hbofamily', '')
      'BBCOne.uk@LondonHD'                -> ('uk', 'bbcone', 'londonhd')
      'hbo-2--eastern-feed-hd/6313'       -> ('', 'hbo2easternfeedhd', '6313')
    """
    s = (ch_id or "").strip().lower()
    if not s:
        return ("", "", "")
    # Prefijo de namespace 'xx:' (p.ej. 'uk:.tennis.channel.be')
    m = re.match(r"^[a-z]{1,3}:(.+)$", s)
    if m and "." in m.group(1):
        s = m.group(1)
    qualifier = ""
    m = re.search(r"[@/]([^@/]+)$", s)
    if m:
        qualifier = m.group(1)
        s = s[: m.start()]
    country = ""
    m = re.match(r"^([a-z]{2})#(.+)$", s)
    if m and m.group(1) in SIGNAL_COUNTRY_CODES:
        country = m.group(1)
        network = m.group(2)
    else:
        network = s
        m = re.match(r"^([a-z]{2})\.(.+)$", network)
        if m and m.group(1) in SIGNAL_COUNTRY_CODES:
            country = m.group(1)
            network = m.group(2)
        else:
            m = re.search(r"\.([a-z]{2})$", network)
            if m and m.group(1) in SIGNAL_COUNTRY_CODES:
                country = m.group(1)
                network = network[: m.start()]
    # Núcleo de red: se eliminan separadores pero NO el '+' ni dígitos
    network = re.sub(r"[\s\-_.,:#]+", "", network)
    return (country, network, qualifier)

# =========================
# UTILS TEXTO Y SIMILITUD
# =========================

def normalize_text(text):
    if not text:
        return ""
    text = text.lower()
    text = unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")
    text = re.sub(r"[^a-z0-9\s]", " ", text)
    return " ".join(text.split())

def clean_punctuation_spacing(text):
    """Limpia espacios alrededor de signos de puntuación, sin colapsar guiones."""
    if not text:
        return text
    # Espacio antes de ! y ? se pega a la palabra anterior: "Hola !" → "Hola!"
    text = re.sub(r'\s+([!?])', r'\1', text)
    # Espacio después de ¡ y ¿ se pega a la palabra siguiente: "¡ Hola" → "¡Hola"
    text = re.sub(r'([¡¿])\s+', r'\1', text)
    # Apóstrofos pegados
    text = re.sub(r"\b'\s+", "'", text)
    text = re.sub(r"\s+'\b", "'", text)
    # Unifica espacios múltiples
    text = re.sub(r'\s{2,}', ' ', text)
    return text.strip()

# =========================
# CAPITALIZACIÓN LITERARIA
# =========================

def strip_invisible_marks(text):
    """Elimina marcas invisibles bidi/FSI/PDI (U+2068 'El Tráfico' U+2069)."""
    if not text:
        return text
    return INVISIBLE_MARKS_RE.sub("", text)

def is_valid_roman_token(token):
    """Numeral romano ESTRICTO (solo IVXLCDM, sintaxis válida de 1 a 3999)."""
    if not token or not re.fullmatch(r"[IVXLCDM]+", token):
        return False
    return bool(re.fullmatch(
        r"M{0,3}(CM|CD|D?C{0,3})(XC|XL|L?X{0,3})(IX|IV|V?I{0,3})", token))

def detect_text_language(text, default="es"):
    """'es' / 'en' por conteo de palabras funcionales y marcas del español.
    `default` se usa cuando el texto no evidencia ningún idioma."""
    if not text:
        return default
    if SPANISH_ACCENT_RE.search(text):
        return "es"
    words = re.findall(r"[^\W\d_]+", text.lower())
    if not words:
        return default
    span = sum(1 for w in words if w in SPANISH_DETECT_WORDS)
    eng = sum(1 for w in words if w in ENGLISH_DETECT_WORDS)
    if span > eng:
        return "es"
    if eng > span:
        return "en"
    return default

def _recap_word(low):
    """'postgame' -> 'Postgame' (primera mayúscula, resto igual)."""
    if not low:
        return low
    return low[0].upper() + low[1:] if len(low) > 1 else low.upper()

def _fix_apostrophe_token(token):
    """Token con apóstrofe: respeta los ya bien casados ('Don't',
    'O'Connor') y recasifica TODO-MAYÚSCULAS ('DON'T' -> 'Don't',
    'O'CONNOR' -> 'O'Connor', 'MCENROE' -> 'McEnroe')."""
    if not token:
        return token
    # 1) posesivo final: 'S / 's
    base, apos_s = token, ""
    m = re.fullmatch(r"(.+?)(['\u2019][Ss])", token)
    if m and re.search(r"[^\W\d_]", m.group(1)):
        base, apos_s = m.group(1), "'s"
    if "'" not in base and "\u2019" not in base:
        # sin apóstrofe interno ('GEORGE'S' ya quedó base='GEORGE')
        if base.isupper() and re.fullmatch(r"[A-ZÁÉÍÓÚÑ]+", base):
            if re.fullmatch(r"MC[A-ZÁÉÍÓÚÑ]{2,}", base):
                base = "Mc" + _recap_word(base[2:].lower())
            else:
                base = _recap_word(base.lower())
        return base + apos_s
    parts = re.split(r"(['\u2019])", base, maxsplit=1)
    if len(parts) < 3:
        return base + apos_s
    pre, sep, rest = parts[0], parts[1], parts[2]
    if not pre:
        return base + apos_s
    if not base.isupper():
        return base + apos_s
    if not rest:
        return _recap_word(pre.lower()) + sep + apos_s
    # base TODO-MAYÚSCULAS con apóstrofe interno
    if pre.lower() in KNOWN_ACRONYMS_LOWER and re.fullmatch(r"[A-ZÁÉÍÓÚÑ]+", rest):
        return pre.upper() + sep + rest.upper() + apos_s
    # prefijos propios: O'CONNOR, D'ANGELO, L'AQUILA, M'...
    if pre in ("O", "D", "L", "M", "N") and re.fullmatch(r"[A-ZÁÉÍÓÚÑ]+", rest):
        return pre + sep + _recap_word(rest.lower()) + apos_s
    # MC + apellido: 'MC'ENROE' -> "Mc'Enroe" (raro, pero consistente)
    if pre == "MC" and re.fullmatch(r"[A-ZÁÉÍÓÚÑ]+", rest):
        return "Mc" + sep + _recap_word(rest.lower()) + apos_s
    # McXxx apóstrofe: 'MCENROE'S' -> base 'MCENROE' -> 'McEnroe'
    if re.fullmatch(r"MC[A-ZÁÉÍÓÚÑ]+", pre):
        return "Mc" + _recap_word(pre[2:].lower()) + sep + _recap_word(rest.lower()) + apos_s
    # contracción normal: DON'T -> Don't, WASN'T -> Wasn't
    return _recap_word(pre.lower()) + sep + rest.lower() + apos_s

def _fix_dotted_token(token):
    """Token con punto: conserva iniciales ('S.W.A.T.', 'J.K.'), casifica
    siglas conocidas con puntos ('U.S.A.'), recasifica todo-mayúsculas
    desconocidas ('HRS.' -> 'Hrs.') y respeta las ya bien puestas ('Jr.')."""
    if not token:
        return token
    base, apos_s = token, ""
    m = re.fullmatch(r"(.+?)(['\u2019][Ss])", token)
    if m and re.search(r"[^\W\d_]", m.group(1)):
        base, apos_s = m.group(1), "'s"
    if "." not in base:
        if "'" in base or "\u2019" in base:
            return _fix_apostrophe_token(base) + apos_s
        if base.isupper() and re.fullmatch(r"[A-ZÁÉÍÓÚÑ]+", base):
            if base.lower() in KNOWN_ACRONYMS_LOWER:
                return base.upper() + apos_s
            if re.fullmatch(r"MC[A-ZÁÉÍÓÚÑ]{2,}", base):
                return "Mc" + _recap_word(base[2:].lower()) + apos_s
            return _recap_word(base.lower()) + apos_s
        return base + apos_s
    # una elipsis final ('tiempo...') se conserva íntegra
    trail = ""
    m_ell = re.search(r"\.{2,}$", base)
    if m_ell:
        trail = m_ell.group(0)
        base = base[:m_ell.start()]
    if not base:
        return trail + apos_s
    segs = [s for s in base.split(".") if s != ""]
    if not segs:
        return trail + apos_s
    ends_dot = base.endswith(".")

    def _suf(r):
        return r + ("." if ends_dot else "") + trail + apos_s

    if all(len(s) == 1 for s in segs):
        return base + trail + apos_s
    joined = "".join(segs).lower()
    if joined in KNOWN_ACRONYMS_LOWER:
        return _suf(".".join(s.upper() for s in segs))
    if base.isupper():
        return _suf(".".join(_recap_word(s.lower()) for s in segs))
    return base + trail + apos_s

def _is_word_token(token):
    return bool(re.match(r"[\w'.]+", token))

def smart_title_case(text, use_spanish=False, force_all=False, clean_spacing=True):
    """
    Capitaliza un título preservando EXACTAMENTE los espacios y la puntuación.
    - force_all=True: todas las palabras se capitalizan según las reglas
      (títulos del fuente). force_all=False: se respetan mayúsculas internas
      y acrónimos (títulos de TMDB/TVMaze).
    - clean_spacing: aplica clean_punctuation_spacing antes de casar.
    - El idioma de las minor words se decide POR SEGMENTO (split por ':'),
      no solo por el canal. Conserva romanos válidos, siglas con dígitos
      (NBC4), apellidos McXxx, marcas Fox+dígito y estilizados (MotoGP).
    """
    if not text:
        return text
    if clean_spacing:
        text = clean_punctuation_spacing(text)
    text = strip_invisible_marks(text)
    default_lang = "es" if use_spanish else "en"
    segments = re.split(r"(:)", text)
    # último segmento con contenido: regla de 'última palabra del título'
    last_idx = -1
    for i, seg in enumerate(segments):
        if seg != ":" and seg:
            last_idx = i
    result = []
    for i, seg in enumerate(segments):
        if seg == ":":
            result.append(seg)
            continue
        if not seg:
            continue
        seg_lang = detect_text_language(seg, default=default_lang)
        result.append(_smart_title_case_segment(
            seg, use_spanish=(seg_lang == "es"), force_all=force_all,
            is_final=(i == last_idx)))
    return ''.join(result)

def _smart_title_case_segment(text, use_spanish=False, force_all=False, is_final=False):
    """Cuerpo de smart_title_case para UN segmento ya tipificado."""
    tokens = re.findall(r"[\w'.]+|[^\w'.]+", text)
    # índice del siguiente token de palabra (para 'Fox 5' -> 'FOX 5')
    next_word_idx = {}
    last_seen = None
    for i in range(len(tokens) - 1, -1, -1):
        if _is_word_token(tokens[i]):
            next_word_idx[i] = last_seen
            last_seen = i
    result = []
    capitalize_next = True
    minor_words = SPANISH_MINOR_WORDS if use_spanish else ENGLISH_MINOR_WORDS
    prev_word_low = None

    for i, token in enumerate(tokens):
        if _is_word_token(token):
            low = token.lower()
            # (1) apóstrofes y puntos
            if "'" in token or "\u2019" in token or "." in token:
                result.append(_fix_dotted_token(token))
                # solo 'V.'/'Vs.' activa la mayúscula siguiente
                capitalize_next = bool(re.fullmatch(r"[Vv]s?\.", token))
                prev_word_low = low
                continue
            # (2) McXxx ya bien casado se respeta SIEMPRE: 'McEnroe'
            if re.fullmatch(r"Mc[A-ZÁÉÍÓÚÑ][a-záéíóúüñ]+", token):
                result.append(token)
                capitalize_next = False
                prev_word_low = low
                continue
            # (2b) Mc roto estilo Title ('Mcenroe') -> 'McEnroe'
            mmc = re.fullmatch(r"Mc([a-záéíóúüñ]{2,})", token)
            if mmc:
                result.append("Mc" + _recap_word(mmc.group(1)))
                capitalize_next = False
                prev_word_low = low
                continue
            # (3) grafías estilizadas oficiales: se protegen en cualquier casing
            # de entrada ('MOTOGP', 'Motogp' y 'MotoGP' -> 'MotoGP').
            if low in STYLIZED_TOKENS:
                result.append(STYLIZED_TOKENS[low])
                capitalize_next = False
                prev_word_low = low
                continue
            # (3b) siglas conocidas también cuando llegan en Title Case
            # ('Iihf', 'Pwhl', 'Cfp' -> 'IIHF', 'PWHL', 'CFP').
            if low in KNOWN_ACRONYMS_LOWER and token[0].isupper():
                result.append(low.upper())
                capitalize_next = False
                prev_word_low = low
                continue
            # (4) ya correctamente capitalizado (modo respeto, sin force_all)
            if not force_all and token != low and token != token.capitalize() and not token.isupper():
                result.append(token)
                capitalize_next = False
                prev_word_low = low
                continue
            # (5) marca + número: 'Fox 5' -> 'FOX 5'
            if force_all and low in BRAND_NUMBER_TOKENS:
                j = next_word_idx.get(i)
                if j is not None and re.fullmatch(r"\d+", tokens[j]):
                    result.append(BRAND_NUMBER_TOKENS[low])
                    capitalize_next = False
                    prev_word_low = low
                    continue
            # (6) TODO-MAYÚSCULAS: evaluar qué es antes de recapitalizar
            if token.isupper():
                # sigla o numeral romano conocido (HBO, ET, II, IV, V...)
                if low in KNOWN_ACRONYMS_LOWER:
                    result.append(low.upper())
                    capitalize_next = False
                    prev_word_low = low
                    continue
                # numeral romano válido no-palabra: LVIII, LXXXIV, CCCLIII, CV
                if is_valid_roman_token(token) and low not in ROMAN_WORD_EXCLUDES:
                    result.append(token)
                    capitalize_next = False
                    prev_word_low = low
                    continue
                # sigla+dígito: NBC4, GMA3, PIX11, MS70
                m = re.fullmatch(r"([A-ZÁÉÍÓÚÑ]{2,4})(\d{1,3})", token)
                if m and m.group(1).lower() in ACRONYM_DIGIT_PREFIXES:
                    result.append(token)
                    capitalize_next = False
                    prev_word_low = low
                    continue
                # apellido escocés: MCENROE -> McEnroe, MCFARLAND -> McFarland
                if re.fullmatch(r"MC[A-ZÁÉÍÓÚÑ]{2,}", token):
                    result.append("Mc" + _recap_word(token[2:].lower()))
                    capitalize_next = False
                    prev_word_low = low
                    continue
            # (7) recapitalización estándar; una palabra repetida ('La La')
            # conserva el casing del fuente salvo TODO-MAYÚSCULAS
            if prev_word_low == low:
                result.append(_recap_word(low) if token.isupper() else token)
            elif capitalize_next or low not in minor_words:
                result.append(_recap_word(low))
            else:
                result.append(low)
            capitalize_next = False
            prev_word_low = low
        else:
            result.append(token)
            # ':' '¡' '¿' '!' '?' '/' ';' y los guiones ESPACIADOS activan la
            # mayúscula de la unidad siguiente; el guion intra-palabra no
            has_unit_dash = (any(c in token for c in '–—-')
                             and token != token.strip())
            if any(c in token for c in ':¡!¿?!/;') or has_unit_dash:
                capitalize_next = True
                prev_word_low = None
            elif token.strip() == "":
                pass  # espacio: conserva el estado
            else:
                capitalize_next = False
    # la ÚLTIMA palabra del título (solo en el segmento final) jamás queda
    # en minúscula; respeta palabras repetidas ('Kenny Oh la la!')
    if is_final:
        for j in range(len(result) - 1, -1, -1):
            if isinstance(result[j], str) and re.match(r"[\w'.]+", result[j]):
                if re.match(r"^[a-záéíóúüñ]+$", result[j]) and result[j] in minor_words:
                    prev = None
                    for k in range(j - 1, -1, -1):
                        if isinstance(result[k], str) and re.match(r"[\w'.]+", result[k]):
                            prev = result[k]
                            break
                    if prev is None or prev.lower() != result[j]:
                        result[j] = _recap_word(result[j])
                break
    return ''.join(result)

def fix_literary_casing(text, use_spanish=False):
    """Pase quirúrgico final: pasa a minúscula SOLO conectores cortos mal
    casados en medio del título ('La Vida Secreta De Tus Mascotas' -> '... de ...',
    'A Lie To Die For' -> 'A Lie to Die For'), con todas las protecciones
    (bordes de segmento/título, puntuación, posesivos, palabras repetidas,
    apellidos tipo 'De Niro', unidades tras separadores). También alinea
    'Fox 5' -> 'FOX 5'. Idioma por segmento."""
    if not text:
        return text
    text = strip_invisible_marks(text)
    default_lang = "es" if use_spanish else "en"
    segments = re.split(r"(:)", text)
    out = []
    for seg in segments:
        if seg == ":":
            out.append(seg)
            continue
        if not seg:
            continue
        seg_lang = detect_text_language(seg, default=default_lang)
        minor_set = SHORT_MINOR_SURGICAL_ES if seg_lang == "es" else SHORT_MINOR_SURGICAL_EN
        out.append(_fix_literary_segment(seg, minor_set))
    return ''.join(out)

def _fix_literary_segment(seg, minor_set):
    """Aplica el set de conectores cortos a UN segmento. Devuelve el segmento
    intacto si no hay nada objetivamente mal."""
    word_re = re.compile(r"[^\W\d_]+(?:['\u2019][^\W\d_]+)*")
    words = [(m.start(), m.end(), m.group(0)) for m in word_re.finditer(seg)]
    # solo palabras con letras (descarta dígitos sueltos como el '5' de 'FOX 5')
    alpha = [(s, e, w) for (s, e, w) in words if re.search(r"[^\W\d_]", w)]
    n = len(alpha)
    if n < 3:
        return seg  # con menos de 3 palabras no hay 'medio' que corregir
    chars = list(seg)
    changed = False
    for idx in range(n):
        s, e, w = alpha[idx]
        low = w.lower()
        # marca + número: 'Fox 5' -> 'FOX 5' (también en primera posición)
        if low in BRAND_NUMBER_TOKENS:
            after = seg[e:e + 8].lstrip()
            if re.match(r"^\d", after):
                chars[s:e] = BRAND_NUMBER_TOKENS[low]
                changed = True
                continue
        if idx == 0 or idx == n - 1:
            continue  # primera y última palabra: siempre mayúscula
        if not (w[0].isupper() and w[1:].islower()):
            continue  # solo 'Xxxx'; respeta mayúsculas internas y TODO-CAPS
        if low not in minor_set:
            continue
        # --- protecciones ---
        # apellido tras conector: 'De Niro', 'Del Toro', 'De Minaur'
        if idx + 1 < n and alpha[idx + 1][2].lower() in SURNAME_CONTINUATIONS:
            continue
        if idx > 0:
            prev_w = alpha[idx - 1][2]
            # tras puntuación fuerte o delimitadores la mayúscula es deliberada
            gap = seg[alpha[idx - 1][1]:s]
            if re.search(r"[¡!¿?,;./\-…]", gap):
                continue
            # posesivo ('Pratchett's The') o inicialismo doble ('E.T. El')
            if re.search(r"['\u2019]s$", prev_w, re.IGNORECASE):
                continue
            if re.fullmatch(r"[A-Za-zÁÉÍÓÚÑ]", prev_w):
                prev2 = alpha[idx - 2][2] if idx >= 2 else ""
                if idx < 2 or re.fullmatch(r"[A-Za-zÁÉÍÓÚÑ]", prev2):
                    continue
            # palabra repetida: 'La La Land'
            if prev_w.lower() == low:
                continue
        chars[s:e] = low
        changed = True
    return ''.join(chars) if changed else seg

def _capitalize_unit_starts(text, sep_pattern):
    """Capitaliza la primera palabra de cada unidad delimitada por
    `sep_pattern` cuando viene en minúscula ('... - the Teen...' -> '... - The...').
    Respeta estilizados con mayúscula interna ('iCarly'), dígitos ('8:30')
    y abreviaturas ('p. m.'); un romano válido en minúscula pasa a MAYÚSCULAS
    ('ii' -> 'II'), salvo palabras reales ('mi', 'mix')."""
    if not text:
        return text
    out, last = [], 0
    for m in re.finditer(r"(" + sep_pattern + r")(\s*)([^\W\d_]+)", text):
        w = m.group(3)
        out.append(text[last:m.start(3)])
        nw = w
        if w[0].islower() and not any(c.isupper() for c in w[1:]):
            tail = text[m.end(3):m.end(3) + 1]
            if len(w) == 1 and tail == ".":
                pass  # abreviatura con punto: 'p. m.'
            elif (len(w) >= 2 and w.lower() not in ROMAN_WORD_EXCLUDES
                  and is_valid_roman_token(w.upper())):
                nw = w.upper()  # 'ii' -> 'II'
            else:
                nw = w[0].upper() + w[1:]
        out.append(nw)
        last = m.end(3)
    if not out:
        return text
    out.append(text[last:])
    return "".join(out)

def fix_unit_start_caps(text):
    """Capitaliza la primera palabra tras ':' y tras separadores de unidad
    (' - ', ' – ', ' — ', ' / ') cuando viene en minúscula."""
    return _capitalize_unit_starts(text, r":| - | – | — | / ")

def fix_subtitle_baseline(text):
    """Línea base para sub-títulos de TMDB/TVMaze: elimina marcas invisibles,
    asegura mayúscula inicial y de unidad, y corrige el 'i' inglés suelto."""
    if not text:
        return text
    text = strip_invisible_marks(text)
    stripped = text.lstrip()
    if stripped.startswith(("...", "…")) or re.match(r"^\d", stripped):
        return text
    m = re.search(r"[^\W\d_][^\W\d_]*", text)
    if not m:
        return text
    first_word = m.group(0)
    if first_word[0].islower():
        if not any(c.isupper() for c in first_word[1:]):
            text = text[:m.start()] + first_word[0].upper() + text[m.start() + 1:]
    text = fix_unit_start_caps(text)
    if detect_text_language(text, default=None) == "en":
        if sum(1 for w in re.findall(r"[^\W\d_]+", text.lower())
               if w in ENGLISH_DETECT_WORDS) >= 2:
            text = re.sub(r"\bi\b", "I", text)
    return text

def get_channel_country_code(ch_id):
    if not ch_id:
        return None
    s = normalize_mitv_channel_id(ch_id).lower().strip()
    match = re.match(r"^([a-z]{2})\.", s)
    if match:
        return match.group(1)
    match = re.search(r'\.([a-z]{2})(?:\.|$|hd|sd|\d)', s)
    if match:
        return match.group(1)
    return None

def tokenize_channel_id(ch_id):
    if not ch_id:
        return set()
    ch_id = normalize_mitv_channel_id(ch_id)
    country = get_channel_country_code(ch_id)
    s = ch_id.lower()
    s = re.sub(r'\([^)]*\)', ' ', s)
    if country:
        s = re.sub(rf'^{country}\.', ' ', s)
        s = re.sub(rf'\.{country}(?:\.|$)', ' ', s)
    s = s.replace('.', ' ').replace('_', ' ').replace('-', ' ')
    tokens = s.split()
    noise = {'hd', 'sd', 'fhd', '4k', '1080p', '720p'}
    tokens = [t for t in tokens if t not in noise]
    if country:
        tokens.append(country)
    return set(tokens)

def normalize_channel_id_for_matching(ch_id):
    if not ch_id:
        return ""
    canonical = canonical_channel_id(ch_id)
    if canonical != ch_id:
        return canonical.lower().strip()
    country = get_channel_country_code(ch_id) or ""
    generic_words = {'channel', 'tv', 'television', 'network', 'cable', 'satelital'}
    tokens = tokenize_channel_id(ch_id)
    nums = {t for t in tokens if t.isdigit()}
    core = sorted(tokens - generic_words - nums - ({country} if country else set()))
    parts = core[:]
    if nums:
        parts.extend(sorted(nums))
    if country:
        parts.append(country)
    return " ".join(parts).strip()

def is_same_channel(id1, id2):
    c1 = canonical_channel_id(id1)
    c2 = canonical_channel_id(id2)
    if c1 and c2 and c1 == c2:
        return True, 1.0
    tokens1 = tokenize_channel_id(id1)
    tokens2 = tokenize_channel_id(id2)
    if not tokens1 or not tokens2:
        return False, 0.0
    country1 = get_channel_country_code(id1)
    country2 = get_channel_country_code(id2)
    if country1 and country2:
        if country1 != country2:
            return False, 0.0
    else:
        return False, 0.0
    nums1 = {t for t in tokens1 if t.isdigit()}
    nums2 = {t for t in tokens2 if t.isdigit()}
    if nums1 and nums2:
        if nums1 != nums2:
            return False, 0.0
    elif nums1 or nums2:
        return False, 0.0
    generic_words = {'channel', 'tv', 'television', 'network', 'cable', 'satelital'}
    core1 = tokens1 - generic_words - nums1 - {country1}
    core2 = tokens2 - generic_words - nums2 - {country2}
    if not core1 or not core2:
        return False, 0.0
    if core1 == core2:
        return True, 1.0
    allowed_extra_tokens = {'bros', 'brothers', 'intl', 'international'}
    extras = (core1 - core2) | (core2 - core1)
    if (core1.issubset(core2) or core2.issubset(core1)) and extras <= allowed_extra_tokens:
        return True, 0.95
    return False, 0.0

def calculate_channel_similarity(id1, id2):
    match, score = is_same_channel(id1, id2)
    if match:
        return score
    norm1 = normalize_channel_id_for_matching(id1)
    norm2 = normalize_channel_id_for_matching(id2)
    if not norm1 or not norm2:
        return 0.0
    return SequenceMatcher(None, norm1, norm2).ratio() * 0.5

def text_similarity(a, b):
    na = normalize_text(a)
    nb = normalize_text(b)
    if not na or not nb:
        return 0.0
    # si la normalización a ASCII destruye más de la mitad del título, la igualdad es espuria
    for raw, norm in ((a, na), (b, nb)):
        letters = sum(1 for ch in raw if ch.isalnum())
        kept = sum(1 for ch in norm if ch.isalnum())
        if letters and kept < letters * 0.5:
            return 0.0
    if na == nb:
        return 1.0
    ratio = SequenceMatcher(None, na, nb).ratio()
    if na in nb or nb in na:
        ratio = max(ratio, min(len(na), len(nb)) / max(len(na), len(nb)))
    return ratio

TITLE_CASE_OVERRIDES = {
    normalize_text("DTF St. Louis"): "DTF St. Louis",
    normalize_text("M3GAN 2.0"): "M3GAN 2.0",
    # Títulos estilizados legítimos que smart_title_case recapitalizaría mal.
    normalize_text("M3GAN"): "M3GAN",
    # LA es aquí la abreviatura de Los Ángeles, no el artículo español.
    normalize_text("Today in La @ 6am"): "Today in LA @ 6am",
}

# Correcciones ortográficas conservadoras: solo títulos completos cuya
# errata fue observada en la guía adjunta. No se aplica autocorrección
# aproximada a nombres propios ni a títulos desconocidos.
TITLE_TEXT_CORRECTIONS = {
    normalize_text("El Demonio entre Nosostros"): "El Demonio entre Nosotros",
    normalize_text("Enfocados en el Futbol Mexicano"): "Enfocados en el Fútbol Mexicano",
    normalize_text("México el Recuento del Año en el Futbol Mexicano"):
        "México el Recuento del Año en el Fútbol Mexicano",
}

def strip_accents(text):
    if not text:
        return ""
    return unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode("ascii")

def should_replace_with_localized_title(source_title, localized_title):
    if not source_title or not localized_title:
        return False
    src_norm = normalize_text(source_title)
    loc_norm = normalize_text(localized_title)
    if src_norm != loc_norm:
        return False
    src_clean = " ".join(source_title.split()).strip().lower()
    loc_clean = " ".join(localized_title.split()).strip().lower()
    if src_clean == loc_clean:
        return False
    if strip_accents(src_clean) == strip_accents(loc_clean):
        return True
    return False

def token_set(text):
    return {
        t for t in normalize_text(text).split()
        if len(t) > 2 and t not in STOPWORDS
    }

def overlap_score(a, b):
    ta = token_set(a)
    tb = token_set(b)
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / max(len(ta), len(tb))

def norm_lang(lang):
    return (lang or "").strip().lower().replace("_", "-")

def get_feed_code(url):
    u = url.lower()
    m = re.search(r"epg-([a-z]{2})\.xml", u)
    if m:
        return m.group(1)
    m = re.search(r"epg_ripper_([a-z]{2})\d*\.xml\.gz", u)
    if m:
        return m.group(1)
    if "/guides/mi.tv/" in u:
        m = re.search(r"/([a-z]{2})\.xml$", u)
        if m:
            return m.group(1)
    country_aliases = {
        "peru": "pe", "argentina": "ar", "mexico": "mx", "colombia": "co",
        "chile": "cl", "uruguay": "uy", "venezuela": "ve", "ecuador": "ec",
        "bolivia": "bo", "paraguay": "py", "panama": "pa", "costa-rica": "cr",
        "costarica": "cr", "guatemala": "gt", "honduras": "hn", "nicaragua": "ni",
        "elsalvador": "sv", "salvador": "sv", "dominican": "do", "dominicana": "do",
        "spain": "es", "espana": "es", "españa": "es",
    }
    for alias, code in country_aliases.items():
        if alias in u:
            return code
    return None

def is_latam_feed(url):
    code = get_feed_code(url)
    return code in LATAM_FEED_CODES

def use_spanish_season_episode_format(url):
    code = get_feed_code(url)
    return code in IBERO_SPANISH_CODES

def should_use_tvmaze_authoritative(url, channel_id):
    channel_code = get_channel_country_code(channel_id)
    if channel_code in TVMAZE_AUTHORITATIVE_COUNTRY_CODES:
        return True
    feed_code = get_feed_code(url)
    if not channel_code and feed_code in TVMAZE_AUTHORITATIVE_COUNTRY_CODES:
        return True
    return False

def extract_new_marker(text):
    if not text:
        return "", False
    has_new = False
    clean = text
    if "ᴺᵉʷ" in clean:
        has_new = True
        clean = clean.replace("ᴺᵉʷ", " ")
    if re.search(r"\bNEW\b", clean, re.IGNORECASE):
        has_new = True
        clean = re.sub(r"\bNEW\b", " ", clean, flags=re.IGNORECASE)
    return " ".join(clean.split()), has_new

def extract_year_regex(text):
    if not text:
        return "", None
    stripped = text.strip()
    if re.fullmatch(r"(19\d{2}|20\d{2})", stripped):
        return text, None
    match = re.search(r"\b(19\d{2}|20\d{2})\b", text)
    if match:
        year = match.group(1)
        clean = re.sub(r"\(?\b" + re.escape(year) + r"\b\)?", " ", text)
        return " ".join(clean.split()), year
    return text, None

def extract_year_from_image(elem):
    for img in elem.findall("image"):
        url = img.text or ""
        m = re.search(r'[_-](\d{4})[_-]', url)
        if m:
            try:
                y = int(m.group(1))
                # solo años de cartel plausibles
                if 1900 <= y <= 2030:
                    return str(y)
            except Exception:
                pass
    return None

def extract_year_from_date(elem):
    """Lee el elemento <date> de XMLTV como evidencia de año (solo los
    feeds curados lo traen; mi.tv no). En series <date> suele ser el año
    de la temporada, así que solo veta candidatos de película; para tv
    actúa como bono/malus suave y nunca como filtro de búsqueda."""
    for d in elem.findall("date"):
        text = (d.text or "").strip()
        m = re.fullmatch(r"(19\d{2}|20\d{2})(?:-\d{2}-\d{2})?", text)
        if m:
            y = int(m.group(1))
            if 1920 <= y <= 2035:
                return str(y)
    return None

def normalize_season_ep_from_numbers(season, episode):
    try:
        season_num = int(season)
        episode_num = int(episode)
        return f"S{season_num:02d} E{episode_num:02d}"
    except Exception:
        return None

def normalize_season_ep(text):
    if not text:
        return None
    patterns = [
        r"\bS\s*(\d+)\s*E\s*(\d+)\b",
        r"\bT\s*(\d+)\s*E\s*(\d+)\b",
        # variantes con puntuación entre los números
        r"\bTemporada\s*(\d+)\s*[.,;:]?\s*Episodio\s*(\d+)\b",
        r"\bSeason\s*(\d+)\s*[.,;:]?\s*Episode\s*(\d+)\b",
        r"\bTemp\.?\s*(\d+)\s*[.,;:]?\s*Ep\.?\s*(\d+)\b",
        r"\bS\s*(\d+)\s*[.,]\s*E\s*(\d+)\b",
        r"\bT\s*(\d+)\s*[.,]\s*E\s*(\d+)\b",
        r"\b(\d+)\s*x\s*(\d+)\b",
        r"\bS(\d{1,2})E(\d{1,2})\b",
        r"\bT(\d{1,2})E(\d{1,2})\b",
    ]
    for pattern in patterns:
        match = re.search(pattern, text, re.IGNORECASE)
        if match:
            return normalize_season_ep_from_numbers(match.group(1), match.group(2))
    return None

def extract_se_regex(text):
    return normalize_season_ep(text)

def extract_xmltv_episode_num(elem):
    for ep in elem.findall("episode-num"):
        system = (ep.get("system") or "").strip().lower()
        value = (ep.text or "").strip()
        if not value:
            continue
        if system == "xmltv_ns":
            nums = re.findall(r"\d+", value)
            if len(nums) >= 2:
                season = int(nums[0]) + 1
                episode = int(nums[1]) + 1
                return normalize_season_ep_from_numbers(season, episode)
        se = normalize_season_ep(value)
        if se:
            return se
    return None

def infer_media_type_from_desc(desc, categories=None):
    d = normalize_text(desc)
    tv_hints = ["temporada", "episodio", "capitulo", "serie", "novela", "reality", "miniserie"]
    movie_hints = ["pelicula", "film", "largometraje", "cine", "documental"]
    if categories:
        cats = [normalize_text(c) for c in categories]
        if any(c == "serie" for c in cats):
            return "tv"
        if any(c == "pelicula" for c in cats):
            return "movie"
    tv_score = sum(1 for w in tv_hints if w in d)
    movie_score = sum(1 for w in movie_hints if w in d)
    if tv_score > movie_score:
        return "tv"
    if movie_score > tv_score:
        return "movie"
    return None

def pick_best_localized_text(elem, tag, prefer_latam=False):
    elems = elem.findall(tag)
    if not elems:
        return ""
    candidates = []
    for e in elems:
        text = (e.text or "").strip()
        if not text:
            continue
        lang = norm_lang(e.get("lang"))
        candidates.append((lang, text))
    if not candidates:
        return ""
    if prefer_latam:
        priority = ["es-419", "es-mx", "es-ar", "es-co", "es-cl", "es-pe", "es-us", "es", ""]
    else:
        priority = ["en", "en-us", ""]
    for wanted in priority:
        for lang, text in candidates:
            if lang == wanted:
                return text
    return candidates[0][1]

def has_spanish_variant(elem, tag):
    for e in elem.findall(tag):
        if not (e.text or "").strip():
            continue
        if norm_lang(e.get("lang")) in SPANISH_TITLE_LANGS:
            return True
    return False

def detect_sequel_marker(text):
    if not text:
        return None
    norm = normalize_text(text)
    patterns = [
        r"\b(?:parte|part)\s+(2|3|4|5|6|7|8|9|ii|iii|iv|v|vi|vii|viii|ix|x)\b",
        r"\b(2|3|4|5|6|7|8|9|ii|iii|iv|v|vi|vii|viii|ix|x)\b$",
        # Marcador de secuela en medio del título: "Blade II Cazador de Vampiros",
        # "Misión imposible 2 Protocolo Fantasma"... (se excluyen v y x sueltos)
        r"\b(2|3|4|5|6|7|8|9|ii|iii|iv|vi|vii|viii|ix)\b",
    ]
    for pattern in patterns:
        m = re.search(pattern, norm, re.IGNORECASE)
        if m:
            return m.group(1).lower()
    return None

def strip_se_from_title(text):
    if not text:
        return ""
    out = " ".join(text.strip().split())
    patterns = [
        r"\s+\|\s+S\d{1,4}\s*E\d{1,4}\s*$",
        r"\s+\(S\d{1,4}\s*E\d{1,4}\)\s*$",
        r"\s+S\d{1,4}\s*E\d{1,4}\s*$",
        r"\s+-\s+S\d{1,4}\s*E\d{1,4}\s*$",
        r"^\s*S\d{1,4}\s*E\d{1,4}\s*[-:]\s*",
        # colas tipo '... Temporada 3. Episodio 09'
        r"\s*[.,;:|\-–—]*\s*Temporada\s*\d+\s*[.,;:]?\s*Episodio\s*\d+\s*$",
        r"\s*[.,;:|\-–—]*\s*Temp\.?\s*\d+\s*[.,;:]?\s*Ep\.?\s*\d+\s*$",
        r"\s*[.,;:|\-–—]*\s*Season\s*\d+\s*[.,;:]?\s*Episode\s*\d+\s*$",
    ]
    for pat in patterns:
        out = re.sub(pat, "", out, flags=re.IGNORECASE).strip()
    return out

def extract_english_title(elem, min_words=1):
    """Extrae el título en inglés del EPG para usarlo SOLO como query de
    búsqueda en la rama inglesa de get_tmdb_data. Filtra los genéricos de
    EPG que nunca son títulos reales y las palabras de una sola letra;
    la comparación es sin acentos ni mayúsculas ('Acción' == 'accion')."""
    for t in elem.findall("title"):
        lang = norm_lang(t.get("lang"))
        if not lang.startswith("en"):
            continue
        text = (t.text or "").strip()
        norm = strip_accents(text.lower())
        words = text.split()
        if (text and norm not in EN_TITLE_JUNK
                and len(words) >= min_words
                and all(len(w) >= 2 for w in words)):
            return text
    return None

# Genéricos de EPG que jamás son títulos reales (géneros ES que mi.tv mete
# como <title lang="en"> + genéricos EN). Sin acentos, en minúsculas.
EN_TITLE_JUNK = {strip_accents(w.lower()) for w in {
    "comedia", "drama", "terror", "accion", "suspenso", "romance",
    "aventura", "ciencia ficción", "serie", "película", "pelicula",
    "documental", "erótica", "animación", "c.ficción", "familiar",
    "biográfico", "romántica", "musical", "western", "thriller", "bélica",
    "movie", "film", "series", "special", "especial", "episode",
    "episodio", "premiere", "estreno", "repeat", "rerun",
    "live", "news", "noticias", "music", "musica", "video",
    "concert", "concierto", "shorts", "cinema", "theater",
    "theatre", "award", "awards", "classic", "unknown", "tba",
    "title", "titulo", "test",
}}

# =========================
# TMDB
# =========================

def extract_candidate_year(item):
    date_str = item.get("release_date") or item.get("first_air_date") or ""
    if re.match(r"^\d{4}-\d{2}-\d{2}$", date_str):
        return date_str[:4]
    return None

# Estado global de TMDB (cortacircuitos + estadísticas)

_TMDB_STATE = {
    "disabled_reason": None,   # None = habilitado; str = motivo del corte
    "consecutive_errors": 0,   # fallos transitorios consecutivos (5xx/red)
}

TMDB_STATS = {
    "requests": 0, "200": 0, "404": 0, "401": 0,
    "429": 0, "5xx": 0, "error_red": 0,
}


def _tmdb_enabled():
    return _TMDB_STATE["disabled_reason"] is None


def _tmdb_record_success():
    _TMDB_STATE["consecutive_errors"] = 0


def _tmdb_record_failure(reason):
    """Cuenta un fallo transitorio (5xx/red tras los reintentos de
    urllib3). Tras BREAKER_LIMIT consecutivos se apaga TMDB el resto de
    la corrida con UN solo mensaje (antes: miles de timeouts silenciosos
    de 15s+ que alargaban la corrida horas)."""
    _TMDB_STATE["consecutive_errors"] += 1
    if _TMDB_STATE["consecutive_errors"] >= TMDB_BREAKER_LIMIT and _tmdb_enabled():
        _tmdb_disable(
            f"{TMDB_BREAKER_LIMIT} fallos consecutivos de TMDB ({reason}); "
            "se omite TMDB el resto de esta corrida"
        )


def _tmdb_disable(reason):
    if _TMDB_STATE["disabled_reason"] is None:
        _TMDB_STATE["disabled_reason"] = reason
        print(f"TMDB DESHABILITADO: {reason}", flush=True)


def print_tmdb_stats():
    if TMDB_STATS["requests"] or _TMDB_STATE["disabled_reason"]:
        print(f"TMDB peticiones: {TMDB_STATS['requests']} "
              f"(200: {TMDB_STATS['200']}, 404 cacheados como negativos: {TMDB_STATS['404']}, "
              f"429: {TMDB_STATS['429']}, 5xx: {TMDB_STATS['5xx']}, "
              f"error red: {TMDB_STATS['error_red']}, 401: {TMDB_STATS['401']})", flush=True)
    if _TMDB_STATE["disabled_reason"]:
        print(f"TMDB cortacircuitos activo: {_TMDB_STATE['disabled_reason']}", flush=True)


def _tmdb_fetch(url, params):
    """GET a TMDB. Devuelve (estado, json|None) con estado en:
      'ok'        -> 200 con JSON válido
      'absent'    -> 404: el recurso no existe; definitivo y cacheable
      'fatal'     -> 401: key inválida; apaga TMDB el resto de la corrida
      'transient' -> 429/5xx/red: no se cachea; cuenta para el cortacircuitos
    """
    TMDB_STATS["requests"] += 1
    try:
        r = SESSION.get(url, params=params, timeout=API_TIMEOUT)
    except Exception as e:
        TMDB_STATS["error_red"] += 1
        _tmdb_record_failure(f"error de red: {e}")
        return "transient", None
    code = r.status_code
    if code == 200:
        TMDB_STATS["200"] += 1
        _tmdb_record_success()
        try:
            return "ok", r.json()
        except Exception:
            TMDB_STATS["error_red"] += 1
            _tmdb_record_failure("JSON inválido con HTTP 200")
            return "transient", None
    if code == 404:
        # Respuesta sana y definitiva: no es fallo ni es transitorio.
        TMDB_STATS["404"] += 1
        _tmdb_record_success()
        return "absent", None
    if code == 401:
        TMDB_STATS["401"] += 1
        _tmdb_disable("HTTP 401: API key inválida o revocada")
        return "fatal", None
    if code == 429:
        TMDB_STATS["429"] += 1
    elif code >= 500:
        TMDB_STATS["5xx"] += 1
    _tmdb_record_failure(f"HTTP {code}")
    return "transient", None


def tmdb_search_multi(query, language, year=None):
    if not TMDB_API_KEY or not _tmdb_enabled():
        return None
    cache_key = f"tmdb_search:{normalize_text(query)}:{language}:{year or ''}"
    # se respeta el null cacheado (búsqueda ya hecha sin resultados)
    entry = cache_get_entry(cache_key)
    if entry is not None:
        return entry["data"]
    url = "https://api.themoviedb.org/3/search/multi"
    params = {"api_key": TMDB_API_KEY, "query": query, "language": language}
    if year:
        params["year"] = year
    state, data = _tmdb_fetch(url, params)
    if state == "ok":
        cache_set(cache_key, data)
        return data
    if state == "absent":
        # 404 es definitivo: se cachea el vacío con TTL de negativos
        cache_set(cache_key, {"results": []}, TMDB_NEGATIVE_TTL_SECONDS)
        return {"results": []}
    # 'fatal' (401; cortacircuitos ya activado) o 'transient' (429/5xx/red):
    # NO se cachea (reintento la próxima vez)
    return None

def tmdb_get_localized_details(tmdb_id, media_type, prefer_latam=False):
    if not TMDB_API_KEY or not tmdb_id or media_type not in ("movie", "tv"):
        return None, None
    # 404 en /movie/{id} o /tv/{id}: id inválido, definitivo para todos los idiomas
    absent_key = f"tmdb_details_absent:{media_type}:{tmdb_id}"
    if cache_get_entry(absent_key) is not None:
        return None, None
    if prefer_latam:
        lang_chain = ["es-MX", "es-419", "es-AR", "es-CO", "es-CL", "es-PE", "es-US", "es"]
    else:
        lang_chain = ["en-US", "en"]
    for lang in lang_chain:
        cache_key = f"tmdb_details:{media_type}:{tmdb_id}:{lang}"
        # null cacheado: ese idioma no tiene traducción
        entry = cache_get_entry(cache_key)
        if entry is not None:
            if entry["data"]:
                return entry["data"]["title"], entry["data"]["overview"]
            continue
        if not _tmdb_enabled():
            break
        url = f"https://api.themoviedb.org/3/{media_type}/{tmdb_id}"
        params = {"api_key": TMDB_API_KEY, "language": lang}
        state, data = _tmdb_fetch(url, params)
        if state == "ok":
            title = (data.get("title") or data.get("name") or "").strip()
            overview = (data.get("overview") or "").strip()
            if title:
                result = {"title": title, "overview": overview}
                cache_set(cache_key, result)
                return title, overview
            # 200 sin título: ese idioma no tiene traducción (definitivo)
            cache_set(cache_key, None)
            continue
        if state == "absent":
            # Id muerto: definitivo para TODOS los idiomas, no transitorio
            cache_set(absent_key, True, TMDB_NEGATIVE_TTL_SECONDS)
            return None, None
        # 'fatal' (cortacircuitos ya activado) o 'transient': no cachear;
        # con TMDB apagado se abandona el bucle directamente
    return None, None

def _get_season_episode_map(tmdb_id, season, lang, focus_episode=None):
    """Mapa de episodios de una temporada en un idioma (una petición por
    temporada, no una por episodio). focus_episode fuerza como mucho UN
    refresco diario cuando el mapa cacheado no puede servir ese episodio.
    Devuelve (mapa, estado) con estado en {'ok', 'absent', 'error'}:
    'absent' = la temporada no existe o no tiene episodios (definitivo);
    'error' = fallo transitorio o TMDB apagado (no se cachea)."""
    absent_key = f"tmdb_season_absent:{tmdb_id}:{season}"
    if cache_get_entry(absent_key) is not None:
        return {}, "absent"
    key = f"tmdb_season_map:{tmdb_id}:{season}:{lang}"
    entry = cache_get_entry(key)
    if entry is not None and isinstance(entry["data"], dict):
        season_map = entry["data"]
        try:
            age = now_ts() - int(entry["ts"])
        except Exception:
            age = TMDB_SEASON_MAP_REVALIDATE_SECONDS + 1
        servable = (
            focus_episode is None
            or (focus_episode in season_map and season_map[focus_episode].get("name"))
        )
        if servable or age <= TMDB_SEASON_MAP_REVALIDATE_SECONDS:
            return season_map, "ok"
        # mapa rancio que no sirve la consulta -> refrescar UNA vez
    if not _tmdb_enabled():
        return {}, "error"
    url = f"https://api.themoviedb.org/3/tv/{tmdb_id}/season/{season}"
    params = {"api_key": TMDB_API_KEY, "language": lang}
    state, data = _tmdb_fetch(url, params)
    if state == "absent":
        # La temporada no existe: 404 definitivo, independiente del idioma
        cache_set(absent_key, True, TMDB_NEGATIVE_TTL_SECONDS)
        return {}, "absent"
    if state != "ok":
        return {}, "error"
    season_map = {}
    for ep in (data.get("episodes") or []):
        num = ep.get("episode_number")
        if not isinstance(num, int):
            continue
        season_map[num] = {
            "name": (ep.get("name") or "").strip(),
            "overview": (ep.get("overview") or "").strip(),
            "air_date": ep.get("air_date") or "",
        }
    cache_set(key, season_map)
    if not season_map:
        # Temporada SIN datos de episodios en TMDB (típico en
        # telenovelas/documentales): negativo definitivo también
        cache_set(absent_key, True, TMDB_NEGATIVE_TTL_SECONDS)
        return {}, "absent"
    return season_map, "ok"


def tmdb_get_episode_details(tmdb_id, season, episode, prefer_latam=False):
    """Nombre/sinopsis de un episodio vía mapa de temporada. Devuelve
    (nombre, sinopsis) o (None, None): vía rápida legada por episodio,
    existencia decidida por el mapa del primer idioma (un episodio
    ausente lo es en todos) y nombre buscado idioma por idioma."""
    if not TMDB_API_KEY or not tmdb_id or season is None or episode is None:
        return None, None
    if prefer_latam:
        lang_chain = ["es-MX", "es-419", "es-AR", "es-CO", "es-CL", "es-PE", "es-US", "es"]
    else:
        lang_chain = ["en-US", "en"]

    # --- 1. vía rápida legada -------------------------------------------
    for lang in lang_chain:
        legacy = cache_get_entry(f"tmdb_episode:{tmdb_id}:{season}:{episode}:{lang}")
        if legacy is not None and legacy["data"]:
            return legacy["data"]["name"], legacy["data"]["overview"]

    # --- 2. existencia, decidida por el mapa del primer idioma ----------
    first_map, state = _get_season_episode_map(tmdb_id, season, lang_chain[0],
                                               focus_episode=episode)
    if state == "absent":
        # la temporada no existe o no tiene episodios: definitivo
        return None, None
    if state == "error":
        # Fallo transitorio o TMDB apagado: sin cachear, como antes
        return None, None
    if episode not in first_map:
        # episodio ausente en un mapa ya revalidado: definitivo; no se
        # adivinan renumeraciones (sería un falso positivo)
        return None, None

    # --- 3. existe: buscar nombre idioma por idioma ----------------------
    for idx, lang in enumerate(lang_chain):
        if idx == 0:
            season_map = first_map
        else:
            season_map, state = _get_season_episode_map(tmdb_id, season, lang,
                                                        focus_episode=episode)
            if state != "ok" or episode not in season_map:
                continue
        ep_data = season_map.get(episode) or {}
        name = (ep_data.get("name") or "").strip()
        overview = (ep_data.get("overview") or "").strip()
        if name:
            # la clave legada por episodio se mantiene viva (compatibilidad)
            cache_set(f"tmdb_episode:{tmdb_id}:{season}:{episode}:{lang}",
                      {"name": name, "overview": overview})
            return name, overview
    return None, None

def _score_tmdb_item(item, title, desc, year, expected_type, source_sequel, ambiguous_title,
                    date_year=None):
    candidate_title = (item.get("title") or item.get("name") or "").strip()
    candidate_original = (item.get("original_title") or item.get("original_name") or "").strip()
    overview = item.get("overview") or ""
    candidate_year = extract_candidate_year(item)
    title_ratio = max(text_similarity(title, candidate_title), text_similarity(title, candidate_original))
    desc_ratio = overlap_score(desc, overview) if desc and overview else 0.0
    min_title_ratio = 0.78 if ambiguous_title else 0.58

    try:
        votes = int(item.get("vote_count") or 0)
    except (TypeError, ValueError):
        votes = 0
    try:
        popularity = float(item.get("popularity") or 0)
    except (TypeError, ValueError):
        popularity = 0.0

    # con año conocido del programa, un candidato sin fecha de estreno se rechaza
    if (year or date_year) and not candidate_year:
        return None

    # veto duro de <date> SOLO para películas (en series suele ser el año
    # de temporada); tv solo recibe el malus suave de abajo
    if date_year and candidate_year and item.get("media_type") == "movie":
        try:
            if abs(int(date_year) - int(candidate_year)) > 1:
                return None
        except (TypeError, ValueError):
            pass

    # sin fecha + 0 votos + título TODO EN MAYÚSCULAS = entrada vandalizada
    if (not candidate_year and votes == 0 and candidate_title
            and candidate_title.isupper()
            and sum(1 for c in candidate_title if c.isalpha()) >= 4):
        return None

    # patrón 'Título original, subtítulo español': solo con año EXACTO,
    # tokens del candidato contenidos en el título del EPG, candidato
    # creíble (>=1 voto o popularity >= 1.0) y title_ratio >= 0.35
    subtitle_pattern = False
    if (year or date_year) and candidate_year and title_ratio >= 0.35:
        try:
            exact_year = (int(year) == int(candidate_year)) if year else False
        except (TypeError, ValueError):
            exact_year = (str(year) == str(candidate_year)) if year else False
        if not exact_year and date_year:
            try:
                exact_year = int(date_year) == int(candidate_year)
            except (TypeError, ValueError):
                exact_year = str(date_year) == str(candidate_year)
        if exact_year:
            cand_tokens = token_set(candidate_title)
            if cand_tokens and cand_tokens.issubset(token_set(title)):
                if votes >= 1 or popularity >= 1.0:
                    subtitle_pattern = True

    if title_ratio < min_title_ratio and not subtitle_pattern:
        return None
    if not subtitle_pattern:
        if desc and overview:
            if title_ratio < 0.93 and desc_ratio < 0.18:
                return None
            if ambiguous_title and desc_ratio < 0.12:
                return None
        elif ambiguous_title and desc:
            return None
            # banda marginal de título [0.58, 0.72): exige año exacto
        if not ambiguous_title and 0.58 <= title_ratio < 0.72:
            year_exact = bool(year and candidate_year and str(year) == str(candidate_year))
            if not year_exact and date_year and candidate_year:
                year_exact = str(date_year) == str(candidate_year)
            if not year_exact:
                return None
    if year and candidate_year:
        try:
            if abs(int(year) - int(candidate_year)) > 1:
                return None
        except Exception:
            pass
    candidate_sequel = detect_sequel_marker(candidate_title) or detect_sequel_marker(candidate_original)
    score = 0.0
    score += title_ratio * 8.0
    score += desc_ratio * 9.0
    if normalize_text(title) == normalize_text(candidate_title):
        score += 4.0
    if normalize_text(title) == normalize_text(candidate_original):
        score += 3.0
    if expected_type and item.get("media_type") == expected_type:
        score += 2.0
    elif expected_type and item.get("media_type") != expected_type:
        score -= 2.5
    if year and candidate_year:
        if str(year) == str(candidate_year):
            score += 1.5
        else:
            score -= 1.0
    elif date_year and candidate_year:
        # <date> en tv solo da bono/malus suave (año de temporada)
        if str(date_year) == str(candidate_year):
            score += 1.5
        else:
            score -= 1.0
    if source_sequel is None and candidate_sequel is not None:
        score -= 5.0
    elif source_sequel is not None and candidate_sequel is not None:
        if source_sequel == candidate_sequel:
            score += 1.5
        else:
            score -= 7.0
    if subtitle_pattern:
        # bono del patrón subtítulo (señales independientes coinciden)
        score += 2.0
    popularity = item.get("popularity") or 0
    try:
        score += min(float(popularity) / 2000.0, 0.15)
    except Exception:
        pass
    return score

def _build_tmdb_result(best_item, prefer_latam, season=None, episode=None):
    result = {
        "type": best_item.get("media_type"),
        "year": extract_candidate_year(best_item),
        "id": best_item.get("id"),
        "canonical_title": (best_item.get("title") or best_item.get("name") or "").strip() or None,
            # el título original es alias clave para la adopción canónica
        "original_title": (best_item.get("original_title") or best_item.get("original_name") or "").strip() or None,
        "match_score": 0.0
    }
    loc_title, loc_overview = tmdb_get_localized_details(result["id"], result["type"], prefer_latam)
    if loc_title:
        result["localized_title"] = loc_title
        result["localized_overview"] = loc_overview
    if result["type"] == "tv" and season is not None and episode is not None:
        ep_name, ep_overview = tmdb_get_episode_details(result["id"], season, episode, prefer_latam)
        if ep_name:
            result["episode_name"] = ep_name
        if ep_overview:
            result["episode_overview"] = ep_overview
    return result

def _prefer_candidate(sc, item, best_score, best_item):
    """Desempate determinista entre candidatos de TMDB: a puntuación
    IGUAL se prefiere el candidato con fecha de estreno y, si ambos la
    tienen, el de más votos. Solo reordena empates exactos."""
    if best_item is None:
        return True
    if abs(sc - best_score) > 1e-9:
        return sc > best_score
    item_has_date = bool(extract_candidate_year(item))
    best_has_date = bool(extract_candidate_year(best_item))
    if item_has_date != best_has_date:
        return item_has_date
    try:
        return int(item.get("vote_count") or 0) > int(best_item.get("vote_count") or 0)
    except (TypeError, ValueError):
        return False

def get_tmdb_data(title, desc="", subtitle="", year=None, prefer_latam=False,
                  season=None, episode=None, english_title=None, date_year=None):
    if not TMDB_API_KEY or not title:
        return None
    # el año de <date> se marca en la clave para no colisionar con las
    # entradas cacheadas sin esa evidencia
    # cambian ni se invalidan.
    year_key = str(year or "")
    if date_year:
        year_key += f"[d{date_year}]"
    cache_key = (f"tmdb_v4:{normalize_text(title)}:{normalize_text(english_title or '')}:"
                 f"{year_key}:{season or ''}:{episode or ''}:{'latam' if prefer_latam else 'eng'}")
    # se respeta la decisión null cacheada (evita recomputar cada aparición)
    entry = cache_get_entry(cache_key)
    if entry is not None:
        return entry["data"]

    expected_type = infer_media_type_from_desc(desc)
    source_sequel = detect_sequel_marker(title)
    ambiguous_title = is_ambiguous_title(title)
    search_ok = False  # ¿alguna búsqueda obtuvo respuesta real de la API?

    if english_title:
        data = tmdb_search_multi(english_title, "en-US", year=year)
        if data is not None:
            search_ok = True
        if data and data.get("results"):
            best_item = None
            best_score = -999.0
            for item in data["results"][:10]:
                if item.get("media_type") not in ("movie", "tv"):
                    continue
                sc = _score_tmdb_item(item, title, desc, year, expected_type, source_sequel,
                                       ambiguous_title, date_year=date_year)
                if sc is not None and _prefer_candidate(sc, item, best_score, best_item):
                    best_score = sc
                    best_item = item
            if best_item and best_score >= 5.5:
                result = _build_tmdb_result(best_item, prefer_latam, season, episode)
                result["match_score"] = round(best_score, 3)
                cache_set(cache_key, result)
                return result

    search_lang = "es-MX" if prefer_latam else "en-US"
    data = tmdb_search_multi(title, search_lang, year=year)
    if data is not None:
        search_ok = True
    if data and data.get("results"):
        best_item = None
        best_score = -999.0
        for item in data["results"][:10]:
            if item.get("media_type") not in ("movie", "tv"):
                continue
            sc = _score_tmdb_item(item, title, desc, year, expected_type, source_sequel,
                                 ambiguous_title, date_year=date_year)
            if sc is not None and _prefer_candidate(sc, item, best_score, best_item):
                best_score = sc
                best_item = item
        if best_item and best_score >= 5.5:
            result = _build_tmdb_result(best_item, prefer_latam, season, episode)
            result["match_score"] = round(best_score, 3)
            cache_set(cache_key, result)
            return result

    # FALLBACK: búsqueda sin signos de puntuación
    fallback_query = re.sub(r'[^\w\s]', ' ', title)
    fallback_query = re.sub(r'\s+', ' ', fallback_query).strip()
    if fallback_query and normalize_text(fallback_query) != normalize_text(title):
        data = tmdb_search_multi(fallback_query, search_lang, year=year)
        if data is not None:
            search_ok = True
        if data and data.get("results"):
            best_item = None
            best_score = -999.0
            for item in data["results"][:10]:
                if item.get("media_type") not in ("movie", "tv"):
                    continue
                sc = _score_tmdb_item(item, title, desc, year, expected_type, source_sequel,
                                     ambiguous_title, date_year=date_year)
                if sc is not None and _prefer_candidate(sc, item, best_score, best_item):
                    best_score = sc
                    best_item = item
            if best_item and best_score >= 5.5:
                result = _build_tmdb_result(best_item, prefer_latam, season, episode)
                result["match_score"] = round(best_score, 3)
                cache_set(cache_key, result)
                return result

    # 'null' solo se cachea si la API respondió (search_ok);
    # un fallo de red no es una decisión
    if search_ok:
        cache_set(cache_key, None)
    return None

# Subtítulos/nombres de episodio genéricos que NUNCA corroboran un match
# de TVMaze: son marcadores de hueco, no contenido real.
TVMAZE_JUNK_EP_TITLES = EN_TITLE_JUNK | {
    "tba", "tbd", "pilot", "piloto", "finale", "final", "series finale",
    "season finale", "gran final", "final de temporada", "encore", "rerun",
    "repeat", "repetición", "new", "new episode", "episode 1", "episode 2",
    "episode one", "episode two", "episodio 1", "episodio 2",
    "not yet announced", "coming soon", "sin titulo",
}

def is_junk_ep_title(text):
    """True si el texto es un marcador genérico de hueco ('TBA', 'Pilot', ...)."""
    if not text or not (text or "").strip():
        return True
    norm = strip_accents(" ".join((text or "").lower().split())).strip(" .!¡?¿'")
    return norm in TVMAZE_JUNK_EP_TITLES

def get_tvmaze_episode(show_name, air_date, desc="", subtitle="", year=None, english_title=None):
    cache_key = f"tvmaze_v4:{normalize_text(show_name)}:{air_date}:{year or ''}:{english_title or ''}"
    # se respeta la decisión null cacheada (show+fecha ya buscado)
    c_entry = cache_get_entry(cache_key)
    if c_entry is not None:
        return c_entry["data"]
    query = english_title if english_title else show_name
    try:
        r_show = SESSION.get("https://api.tvmaze.com/search/shows", params={"q": query}, timeout=API_TIMEOUT)
        if r_show.status_code != 200:
            # fallo transitorio (429/5xx): NO cachear, reintentar luego
            return None
        results = r_show.json() or []
        if not results:
            # 200 sin shows: definitivo
            cache_set(cache_key, None)
            return None
        best_episode = None
        best_score = -999.0
        for entry in results[:5]:
            show = entry.get("show") or {}
            show_title = (show.get("name") or "").strip()
            if not show_title:
                continue
            show_id = show.get("id")

            # piso de similitud del show (los hermanos de título extendido
            # no pueden ser rescatados por el bono de subtítulo)
            show_sim = text_similarity(show_name, show_title)
            if show_sim < 0.45:
                continue

            dates_to_try = [air_date]
            try:
                d = datetime.strptime(air_date, "%Y-%m-%d")
                dates_to_try.append((d - timedelta(days=1)).strftime("%Y-%m-%d"))
                dates_to_try.append((d + timedelta(days=1)).strftime("%Y-%m-%d"))
            except Exception:
                pass
            dates_to_try = list(dict.fromkeys(dates_to_try))
            
            episodes = []
            for candidate_date in dates_to_try:
                r_ep = SESSION.get(f"https://api.tvmaze.com/shows/{show_id}/episodesbydate", params={"date": candidate_date}, timeout=API_TIMEOUT)
                if r_ep.status_code == 200:
                    episodes = r_ep.json() or []
                    if episodes:
                        break
            
            for ep in episodes:
                ep_name = (ep.get("name") or "").strip()
                ep_summary = strip_html_tags(ep.get("summary") or "")
                ep_score = show_sim * 8.0
                # el subtítulo solo corrobora si AMBOS lados son títulos
                # reales (ni 'TBA'/'Pilot' ni marcadores de hueco)
                if (subtitle and ep_name
                        and not is_junk_ep_title(subtitle)
                        and not is_junk_ep_title(ep_name)):
                    ep_score += text_similarity(subtitle, ep_name) * 3.0
                if ep_score > best_score:
                    best_score = ep_score
                    best_episode = {
                        "season": ep.get("season"),
                        "episode": ep.get("number"),
                        "name": ep_name,
                        "summary": ep_summary,
                        "show_id": show_id,
                        "show_name": show_title,
                        "match_score": round(ep_score, 3)
                    }
        if best_episode and best_score < 5.0:
            best_episode = None
        cache_set(cache_key, best_episode)
        return best_episode
    except Exception as e:
        print(f"Error TVMaze: {e}", flush=True)
    # fallo transitorio: NO se cachea (evita envenenar 5 días)
    return None

# =========================
# PROCESAMIENTO PRINCIPAL
# =========================

def split_episode_title_from_desc(desc_text):
    if not desc_text:
        return None, desc_text
    text = desc_text.replace("\r\n", "\n").replace("\r", "\n").strip()
    first_line, sep, rest = text.partition("\n")
    se = normalize_season_ep(first_line.strip())
    if not se:
        return None, text
    ep_title = strip_se_from_title(first_line.strip())
    if not ep_title or len(ep_title) < 3:
        return None, text
    if len(ep_title) > 100 or len(ep_title.split()) > 12:
        return None, text
    return ep_title, rest.strip() if sep else ""

def strip_leading_se_from_text(text):
    if not text:
        return ""
    text = text.strip()
    return re.sub(r"^[SsTt]\d{1,2}\s*[Ee]\d{1,2}\s*[-:]\s*", "", text).strip()

def strip_leading_se_from_desc(desc_text):
    if not desc_text:
        return ""
    text = desc_text.replace("\r\n", "\n").replace("\r", "\n")
    lines = text.splitlines()
    if lines:
        first_line = lines[0].strip()
        se_pattern = r'^\s*(?:S\d{1,2}\s*E\d{1,2}|T\d{1,2}\s*E\d{1,2}|Temp\.\s*\d+\s*Ep\.\s*\d+|Temporada\s*\d+\s*Episodio\s*\d+|Season\s*\d+\s*Episode\s*\d+)\s*[-–—:]\s*'
        if re.search(se_pattern, first_line, re.IGNORECASE):
            return "\n".join(lines[1:]).strip()
    return text

def first_line(text):
    if not text:
        return ""
    return text.replace("\r\n", "\n").replace("\r", "\n").split("\n", 1)[0].strip()

def strip_html_tags(text):
    if not text:
        return ""
    text = re.sub(r"<[^>]+>", " ", text)
    text = text.replace("&nbsp;", " ")
    return " ".join(text.split()).strip()

def apply_title_case_overrides(title):
    key = normalize_text(title)
    return TITLE_CASE_OVERRIDES.get(key, title)

def apply_known_brand_casing(title):
    """Restaura grafías de marcas conocidas tras la capitalización genérica."""
    if not title:
        return title
    # Nombre oficial del patrocinador del Peach Bowl.
    title = re.sub(r"\bchick[\s-]*fil[\s-]*a\b", "Chick-fil-A", title, flags=re.IGNORECASE)
    # Identificador de señal: FOX 5, no Fox 5.
    title = re.sub(r"\bfox(?=\s+\d)", "FOX", title, flags=re.IGNORECASE)
    return title

def apply_title_text_corrections(title):
    """Aplica únicamente correcciones ortográficas completas y verificadas."""
    if not title:
        return title
    return TITLE_TEXT_CORRECTIONS.get(normalize_text(title), title)

def normalize_editorial_title(title, use_spanish=False, clean_spacing=True):
    """Aplica el Title Case editorial también a títulos ya medio capitalizados.

    force_all=False conserva grafías internas deliberadas (iCarly, eBay,
    McEnroe); las palabras normales se vuelven a evaluar siempre, de modo que
    'Un amigo abominable' y 'La Noche De La...' no dependan del proveedor.
    """
    if not title:
        return title
    title = smart_title_case(
        title, use_spanish=use_spanish, force_all=False,
        clean_spacing=clean_spacing
    )
    title = fix_unit_start_caps(title)
    title = apply_title_case_overrides(title)
    title = apply_known_brand_casing(title)
    title = fix_literary_casing(title, use_spanish=use_spanish)
    title = apply_title_text_corrections(title)
    return title

def is_ambiguous_title(title):
    tokens = [t for t in normalize_text(title).split() if len(t) > 2]
    return len(tokens) <= 2

def format_season_episode_display(se_text, use_spanish=False):
    if not se_text:
        return None
    m = re.match(r"^\s*S(\d{2,4})\s*E(\d{1,4})\s*$", se_text, flags=re.IGNORECASE)
    if not m:
        return se_text
    season = int(m.group(1))
    episode = int(m.group(2))
    if use_spanish:
        return f"Temp. {season} Ep. {episode}"
    return f"Season {season} Episode {episode}"

def remove_episode_title_from_series_title(title_text, subtitle_text=""):
    if not title_text:
        return ""
    base = " ".join(title_text.strip().split())
    subtitle = " ".join((subtitle_text or "").strip().split())
    if not subtitle:
        return base
    norm_sub = normalize_text(subtitle)

    separators = [":", "|", "-", "–", "—"]
    for sep in separators:
        if sep in base:
            left, right = base.rsplit(sep, 1)
            if normalize_text(right.strip()) == norm_sub and len(left.strip()) > 0:
                return left.strip()

    if "-" in base:
        left, right = base.rsplit("-", 1)
        if normalize_text(right.strip()) == norm_sub and len(left.strip()) > 0:
            return left.strip()

    return base

def process_programme(elem, start_time_str, prefer_latam=False,
                      spanish_season_episode_format=False, tvmaze_authoritative=False):
    spanish_title = pick_best_localized_text(elem, "title", prefer_latam=True)
    english_title = extract_english_title(elem)

    raw_title = spanish_title if spanish_title else pick_best_localized_text(elem, "title", prefer_latam=False)
    raw_subtitle = pick_best_localized_text(elem, "sub-title", prefer_latam=prefer_latam)
    raw_desc = pick_best_localized_text(elem, "desc", prefer_latam=prefer_latam)

    xml_has_spanish_title = has_spanish_variant(elem, "title")

    clean_title, has_new = extract_new_marker(raw_title)
    clean_title, year_regex = extract_year_regex(clean_title)

    se_title = extract_se_regex(clean_title)
    se_desc = extract_se_regex(raw_desc)
    se_xml = extract_xmltv_episode_num(elem)
    final_se = se_title or se_desc or se_xml

    base_title = strip_se_from_title(clean_title)
    subtitle_hint = strip_leading_se_from_text(raw_subtitle or "").strip()
    base_title = remove_episode_title_from_series_title(base_title, subtitle_hint)

    # tras los strips: sin separadores huérfanos al inicio ni base vacía
    base_title = re.sub(r"^[\s:|\-–—,;]+", "", base_title).strip()
    if not base_title:
        fallback_base = strip_leading_se_from_text(clean_title or raw_title or "").strip()
        base_title = re.sub(r"^[\s:|\-–—,;]+", "", fallback_base).strip()

    image_year = extract_year_from_image(elem)
    # <date> como evidencia de año, aparte del año estricto (en series
    # suele ser el año de temporada)
    date_year = extract_year_from_date(elem)
    final_year = year_regex or image_year
    final_title = base_title

    tmdb_season = None
    tmdb_episode = None
    if final_se:
        m = re.match(r"^S(\d{2})\s*E(\d{2})\s*$", final_se, re.IGNORECASE)
        if m:
            tmdb_season = int(m.group(1))
            tmdb_episode = int(m.group(2))

    should_translate = prefer_latam and not xml_has_spanish_title

    tmdb_data = get_tmdb_data(
        final_title if final_title else raw_title,
        desc=raw_desc,
        subtitle=subtitle_hint,
        year=final_year,
        prefer_latam=prefer_latam,
        season=tmdb_season,
        episode=tmdb_episode,
        english_title=english_title,
        date_year=date_year
    )

    canonical_title = None
    tvmaze_data = None
    preferred_subtitle = None
    preferred_desc = None
    tvmaze_title_applied = False

    if tmdb_data:
        loc_title = (tmdb_data.get("localized_title") or "").strip()
        canon_from_tmdb = (tmdb_data.get("canonical_title") or "").strip()

        if loc_title and (should_translate or prefer_latam):
            final_title = loc_title
            canonical_title = loc_title
        elif canon_from_tmdb and (should_translate or prefer_latam):
            if text_similarity(final_title, canon_from_tmdb) > 0.4:
                final_title = canon_from_tmdb
                canonical_title = canon_from_tmdb
        elif canon_from_tmdb:
            canonical_title = canon_from_tmdb

        ep_overview = tmdb_data.get("episode_overview") or ""
        loc_overview = tmdb_data.get("localized_overview") or ""
        if ep_overview:
            preferred_desc = ep_overview
        elif loc_overview:
            preferred_desc = loc_overview

        if tmdb_data.get("type") == "tv":
            ep_name = tmdb_data.get("episode_name") or ""
            if ep_name and not preferred_subtitle:
                preferred_subtitle = ep_name

    if not final_year and tmdb_data and tmdb_data.get("year"):
        final_year = tmdb_data.get("year")

    # TVMaze solo para canales autoritativos
    should_try_tvmaze = tvmaze_authoritative and ((tmdb_data and tmdb_data.get("type") == "tv") or final_se)
    if should_try_tvmaze:
        try:
            air_date = datetime.strptime(start_time_str[:8], "%Y%m%d").strftime("%Y-%m-%d")
            query_title = final_title or base_title
            tvmaze_data = get_tvmaze_episode(
                query_title, air_date,
                desc=raw_desc, subtitle=subtitle_hint, year=final_year,
                english_title=english_title
            )
            if not final_se and tvmaze_data and tvmaze_data.get("season") is not None:
                final_se = normalize_season_ep_from_numbers(
                    tvmaze_data["season"], tvmaze_data["episode"]
                )
            if tvmaze_authoritative and tvmaze_data and not tvmaze_title_applied:
                show_name = (tvmaze_data.get("show_name") or "").strip()
                if show_name:
                    final_title = show_name
                    canonical_title = show_name
                    tvmaze_title_applied = True
                ep_name = (tvmaze_data.get("name") or "").strip()
                # no aplicar el ep de TVMaze si es basura ('TBA', 'Pilot')
                # o si su S/E contradice el S/E ya conocido
                tvmaze_se = normalize_season_ep_from_numbers(
                    tvmaze_data.get("season"), tvmaze_data.get("episode"))
                se_consistent = (not final_se) or (not tvmaze_se) or (final_se == tvmaze_se)
                if ep_name and se_consistent and not is_junk_ep_title(ep_name):
                    preferred_subtitle = ep_name
                    ep_sum = strip_html_tags(tvmaze_data.get("summary") or "")
                    if ep_sum:
                        preferred_desc = ep_sum
        except ValueError:
            pass

    if not tmdb_data and not tvmaze_data:
        final_title = base_title or clean_title or raw_title
        preferred_subtitle = raw_subtitle or None
        preferred_desc = raw_desc or None

    # --- CAPITALIZACIÓN EDITORIAL FINAL ---
    use_spanish = prefer_latam or xml_has_spanish_title
    # Se normalizan TODOS los títulos, incluso los que llegan con mezcla de
    # mayúsculas/minúsculas. El modo no-forzado conserva grafías internas
    # legítimas (iCarly, eBay, McEnroe) sin dejar intactas palabras funcionales
    # mal capitalizadas.
    final_title = normalize_editorial_title(
        final_title,
        use_spanish=use_spanish,
        clean_spacing=not bool(tmdb_data or tvmaze_data),
    )

    # metadatos del registro canónico transversal
    meta = {
        "match_key": None,
        "base": final_title,
        "base_norm": normalize_text(final_title),
        "se_display": None,
        # La identidad canónica es transversal: el idioma/fuente solo sirve
        # para elegir el título preferido, no para crear registros separados.
        "bucket": "latam" if prefer_latam else "eng",  # compatibilidad/debug
        "locale_priority": 0 if (prefer_latam or xml_has_spanish_title) else 1,
        "year": final_year,
        "se_key": final_se or None,
        "has_new": bool(has_new),
        "alias_norms": {normalize_text(final_title)} if final_title else set(),
    }
    if tmdb_data:
        meta["match_key"] = f"{tmdb_data.get('type')}:{tmdb_data.get('id')}"
        for alias_title in (tmdb_data.get("canonical_title"),
                            tmdb_data.get("localized_title"),
                            tmdb_data.get("original_title")):
            if alias_title:
                meta["alias_norms"].add(normalize_text(alias_title))
    if tvmaze_data and tvmaze_data.get("show_name"):
        if not meta["match_key"]:
            meta["match_key"] = f"tvmaze:{tvmaze_data.get('show_id')}"
        meta["alias_norms"].add(normalize_text(tvmaze_data["show_name"]))

    display_title = final_title
    is_series = bool(final_se) or (tmdb_data and tmdb_data.get("type") == "tv")
    if final_se:
        display_se = format_season_episode_display(final_se, use_spanish=spanish_season_episode_format)
        meta["se_display"] = display_se
        if final_title:
            display_title += f" | {display_se}"
        else:
            display_title = display_se or final_title
    if has_new:
        display_title += NEW_DISPLAY_MARKER

    return display_title, is_series, preferred_subtitle, preferred_desc, meta

# =========================
# REGISTRO CANÓNICO TRANSVERSAL
# =========================
# El nombre aprobado reina: una misma obra muestra UN solo título en toda
# la guía, sin separar por idioma/mercado. La adopción exige alias EXACTO y
# una única identidad; sin ID verificable solo se armoniza el casing literal.

def _update_only_title_text(elem, new_title):
    """Reescribe el texto del <title> conservando sus atributos (lang)."""
    for t in elem.findall("title"):
        t.text = new_title
        return True
    return False


def apply_canonical_registry(pairs):
    """Unifica títulos a escala global para [(elem, meta), ...].

    Prioridad de identidad:
      1) ID estable de TMDB/TVMaze, sin partición por idioma/mercado.
      2) Alias textual EXACTO solo cuando conduce a una única identidad.
      3) Si no hay identidad verificable, únicamente unifica el casing de
         literales equivalentes tras normalize_text; no adivina traducciones.

    Para una misma obra, un título español/LATAM validado prevalece sobre el
    inglés si ambos están disponibles. Si no existe, se conserva el mejor
    título de los registros restantes mediante mayoría determinista.
    """
    metas = [m for _, m in pairs]

    def locale_rank(meta):
        try:
            return int(meta.get("locale_priority", 1))
        except (TypeError, ValueError):
            return 1

    def choose_preferred(counter):
        """counter[(priority, display)] = occurrences -> one deterministic title."""
        if not counter:
            return None
        best_priority = min(priority for priority, _ in counter)
        title_counts = Counter()
        for (priority, display), amount in counter.items():
            if priority == best_priority:
                title_counts[display] += amount
        return sorted(title_counts.items(), key=lambda item: (-item[1], item[0]))[0][0]

    # --- 1) Un único título canónico por ID, en TODOS los mercados ---
    counts = defaultdict(Counter)
    for m in metas:
        match_key = m.get("match_key")
        base = (m.get("base") or "").strip()
        if match_key and base:
            counts[match_key][(locale_rank(m), base)] += 1

    canon = {match_key: choose_preferred(counter)
             for match_key, counter in counts.items()}

    # --- 2) Índice de alias exacto -> conjunto de IDs (no de títulos) ---
    # Si un mismo alias pertenece a dos películas distintas, no se adopta.
    alias_index = defaultdict(set)
    for m in metas:
        match_key = m.get("match_key")
        if not match_key:
            continue
        for alias in m.get("alias_norms") or ():
            if alias:
                alias_index[alias].add(match_key)
        base_norm = m.get("base_norm") or normalize_text(m.get("base") or "")
        if base_norm:
            alias_index[base_norm].add(match_key)

    # --- 3) Adopción de títulos sin match, solo si el alias apunta a un ID único ---
    adopt = {}
    adopt_ids = {}
    for i, m in enumerate(metas):
        if m.get("match_key"):
            continue
        base_norm = m.get("base_norm") or normalize_text(m.get("base") or "")
        if not base_norm:
            continue
        candidate_ids = alias_index.get(base_norm, set())
        if len(candidate_ids) == 1:
            only_id = next(iter(candidate_ids))
            if canon.get(only_id):
                adopt[i] = canon[only_id]
                adopt_ids[i] = only_id

    def episode_identity(index, meta):
        if meta.get("match_key"):
            return ("id", meta.get("match_key"))
        if index in adopt_ids:
            return ("id", adopt_ids[index])
        return ("title", meta.get("base_norm") or normalize_text(meta.get("base") or ""),
                str(meta.get("year") or ""))

    # --- 4) Unificar el formato del indicador de temporada/episodio ---
    # La serie/obra y el S/E deben coincidir para compartir el mismo sufijo.
    episode_formats = defaultdict(Counter)
    for i, m in enumerate(metas):
        se_key = m.get("se_key")
        se_display = m.get("se_display")
        if not se_key or not se_display:
            continue
        identity = episode_identity(i, m)
        episode_formats[(identity, se_key)][(locale_rank(m), se_display)] += 1

    canonical_episode_format = {
        key: choose_preferred(counter)
        for key, counter in episode_formats.items()
    }
    for i, m in enumerate(metas):
        se_key = m.get("se_key")
        if not se_key:
            continue
        identity = episode_identity(i, m)
        chosen = canonical_episode_format.get((identity, se_key))
        if chosen:
            m["se_display"] = chosen

    # --- 5) Una forma de casing por literal, también entre idiomas/fuentes ---
    eff_base = {}
    form_total = defaultdict(Counter)
    form_approved = defaultdict(set)
    for i, m in enumerate(metas):
        if m.get("match_key"):
            effective = canon.get(m.get("match_key"))
        elif i in adopt:
            effective = adopt[i]
        else:
            effective = None
        if not effective:
            effective = m.get("base") or ""
        eff_base[i] = effective
        norm = normalize_text(effective)
        if not norm:
            continue
        form_total[norm][effective] += 1
        if m.get("match_key") or i in adopt:
            form_approved[norm].add(effective)

    form_target = {}
    for norm, counter in form_total.items():
        if len(counter) <= 1:
            continue
        approved = {form for form in counter if form in form_approved.get(norm, set())}
        pool = approved or set(counter)
        form_target[norm] = sorted(pool, key=lambda form: (-counter[form], form))[0]

    # --- 6) Reescrituras finales del título XMLTV ---
    stats = Counter()
    for i, (elem, m) in enumerate(pairs):
        if m.get("match_key"):
            target_by_identity = canon.get(m.get("match_key"))
        elif i in adopt:
            target_by_identity = adopt[i]
        else:
            target_by_identity = None

        effective = target_by_identity or eff_base.get(i) or m.get("base")
        winner = form_target.get(normalize_text(effective)) if effective else None
        target = winner or target_by_identity

        # El sufijo se reconstruye desde los metadatos para que el formato
        # canónico de episodio elegido arriba se aplique a todos los canales.
        if target and target != m.get("base"):
            if winner and winner != effective:
                stats["forma_unificada"] += 1
            elif m.get("match_key"):
                stats["unificados_por_obra"] += 1
            elif i in adopt:
                stats["adopciones_sin_match"] += 1
            else:
                stats["casing_unificado"] += 1
            m["base"] = target
            m["base_norm"] = normalize_text(target)

        display_base = target or m.get("base") or ""
        suffix = f" | {m['se_display']}" if m.get("se_display") else ""
        marker = NEW_DISPLAY_MARKER if m.get("has_new") else ""
        display = f"{display_base}{suffix}{marker}".strip()
        current = next((t.text or "" for t in elem.findall("title")), "")
        if display and display != current:
            _update_only_title_text(elem, display)
            if suffix and m.get("se_display"):
                stats["formato_episodio_unificado"] += 1

    # --- 7) Rededuplicación en contexto de la misma señal tras unificar ---
    final_pairs = []
    seen = defaultdict(list)
    for elem, m in pairs:
        sig = channel_signal_key(elem.get("channel") or "")
        start = elem.get("start", "")
        stop = elem.get("stop", "")
        title = next(((t.text or "").strip() for t in elem.findall("title")), "")
        if is_duplicate_programme(sig, start, stop, title, seen):
            stats["dedup_post_canonico"] += 1
            continue
        start_dt, _ = parse_datetime_from_xmltv(start)
        stop_dt, _ = parse_datetime_from_xmltv(stop)
        seen[sig].append((start_dt, stop_dt, title, normalize_text(title), start, stop))
        final_pairs.append((elem, m))

    return final_pairs, stats

# =========================
# Funciones de XML auxiliares
# =========================

def clone_element(elem):
    return ET.fromstring(ET.tostring(elem, encoding="utf-8"))

def replace_all_title_elements(elem, new_title, prefer_latam=False):
    new_title = strip_invisible_marks(new_title or "")
    for t in elem.findall("title"):
        elem.remove(t)
    new_title_elem = ET.Element("title")
    new_title_elem.text = new_title
    if prefer_latam:
        new_title_elem.set("lang", "es")
    elem.insert(0, new_title_elem)

def set_or_replace_subtitle(elem, subtitle_text, prefer_latam=False):
    for s in list(elem.findall("sub-title")):
        elem.remove(s)
    if REMOVE_SUBTITLE_ENTIRELY or not subtitle_text:
        return
    new_sub = ET.Element("sub-title")
    new_sub.text = strip_invisible_marks(subtitle_text or "")
    if prefer_latam:
        new_sub.set("lang", "es")
    title_index = 0
    for i, child in enumerate(list(elem)):
        if child.tag == "title":
            title_index = i
            break
    elem.insert(title_index + 1, new_sub)

def set_or_replace_desc(elem, desc_text, prefer_latam=False):
    for d in list(elem.findall("desc")):
        elem.remove(d)
    if not desc_text:
        return
    new_desc = ET.Element("desc")
    new_desc.text = strip_invisible_marks(desc_text or "")
    if prefer_latam:
        new_desc.set("lang", "es")
    children = list(elem)
    insert_index = len(children)
    for i, child in enumerate(children):
        if child.tag in ("sub-title", "title"):
            insert_index = i + 1
    elem.insert(insert_index, new_desc)

def normalize_subtitle_and_desc(elem, prefer_latam, is_series, preferred_subtitle, preferred_desc):
    current_subtitle = preferred_subtitle if preferred_subtitle else pick_best_localized_text(elem, "sub-title", prefer_latam=prefer_latam)
    current_desc = preferred_desc if preferred_desc else pick_best_localized_text(elem, "desc", prefer_latam=prefer_latam)
    current_desc = strip_html_tags(current_desc or "")
    extracted_ep_title = None
    cleaned_desc = current_desc
    ep_title_from_desc, desc_without_ep_title = split_episode_title_from_desc(current_desc)
    if ep_title_from_desc:
        extracted_ep_title = ep_title_from_desc
        cleaned_desc = desc_without_ep_title
    cleaned_desc = strip_leading_se_from_desc(cleaned_desc)
    chosen_subtitle = current_subtitle.strip() if current_subtitle else ""
    if not chosen_subtitle and extracted_ep_title:
        chosen_subtitle = extracted_ep_title
    chosen_subtitle = strip_leading_se_from_text(chosen_subtitle).strip()
    if chosen_subtitle and prefer_latam:
        chosen_subtitle = smart_title_case(chosen_subtitle, use_spanish=True, force_all=True, clean_spacing=True)
    if chosen_subtitle:
        chosen_subtitle = fix_subtitle_baseline(chosen_subtitle)
        chosen_subtitle = fix_literary_casing(chosen_subtitle, use_spanish=prefer_latam)
    set_or_replace_subtitle(elem, chosen_subtitle, prefer_latam)
    if is_series and chosen_subtitle:
        first = first_line(cleaned_desc)
        if normalize_text(first) != normalize_text(chosen_subtitle):
            cleaned_desc = f"{chosen_subtitle}\n{cleaned_desc}"
    set_or_replace_desc(elem, cleaned_desc, prefer_latam)

def normalize_episode_num_elements(elem):
    if FORCE_SEASON_EPISODE_IN_TITLE_ONLY:
        for ep in list(elem.findall("episode-num")):
            elem.remove(ep)

# =========================
# FUNCIÓN DE DEDUPLICACIÓN (NUEVA)
# =========================

def parse_datetime_from_xmltv(ts_str):
    """Interpreta timestamps XMLTV conservando su zona horaria.

    Los timestamps con offset se convierten a UTC (datetime aware).
    Los que no incluyen offset permanecen naive; no se comparan entre sí
    con timestamps aware porque no existe una zona horaria verificable.
    """
    if not ts_str:
        return None, ts_str
    value = str(ts_str).strip()
    m = re.match(r"^(\d{14})(?:\s*([+-]\d{4}))?$", value)
    if not m:
        return None, ts_str
    try:
        dt = datetime.strptime(m.group(1), "%Y%m%d%H%M%S")
        offset_text = m.group(2)
        if offset_text:
            offset_dt = datetime.strptime(offset_text, "%z")
            dt = dt.replace(tzinfo=offset_dt.tzinfo).astimezone(timezone.utc)
        return dt, None
    except ValueError:
        return None, ts_str


def is_duplicate_programme(channel_id, start_str, stop_str, title, written_by_channel):
    """
    Detecta duplicados de título solo cuando existe una comparación temporal
    válida: mismo sistema temporal (ambos con offset o ambos sin offset) y
    solapamiento >= 80% de la duración más corta. Si la base temporal no es
    comparable, solo admite igualdad exacta de start/stop.
    """
    stored_list = written_by_channel.get(channel_id)
    if not stored_list:
        return False

    new_norm = normalize_text(title)
    new_start_dt, _ = parse_datetime_from_xmltv(start_str)
    new_stop_dt, _ = parse_datetime_from_xmltv(stop_str)
    new_has_dt = new_start_dt is not None and new_stop_dt is not None

    for stored in stored_list:
        (
            stored_start_dt, stored_stop_dt, stored_raw_title,
            stored_norm_title, stored_start_str, stored_stop_str
        ) = stored

        if new_norm != stored_norm_title:
            if overlap_score(title, stored_raw_title) < 0.95:
                continue

        if (new_has_dt and stored_start_dt is not None
                and stored_stop_dt is not None):
            new_aware = new_start_dt.tzinfo is not None
            stored_aware = stored_start_dt.tzinfo is not None
            stop_aware = new_stop_dt.tzinfo is not None
            stored_stop_aware = stored_stop_dt.tzinfo is not None

            # No mezclar hora local sin zona con instantes absolutos UTC.
            if not (new_aware == stored_aware == stop_aware == stored_stop_aware):
                if start_str == stored_start_str and stop_str == stored_stop_str:
                    return True
                continue

            if new_stop_dt <= new_start_dt or stored_stop_dt <= stored_start_dt:
                continue

            overlap_start = max(new_start_dt, stored_start_dt)
            overlap_end = min(new_stop_dt, stored_stop_dt)
            if overlap_end <= overlap_start:
                continue

            overlap_duration = (overlap_end - overlap_start).total_seconds()
            dur1 = (new_stop_dt - new_start_dt).total_seconds()
            dur2 = (stored_stop_dt - stored_start_dt).total_seconds()
            min_duration = min(dur1, dur2)
            if min_duration > 0 and overlap_duration / min_duration >= 0.80:
                return True
            continue

        if start_str == stored_start_str and stop_str == stored_stop_str:
            return True

    return False


def reconcile_programme_channel_references(channels, programme_pairs):
    """Asegura que cada <programme channel> apunte a un <channel id> real.

    Si el ID de un programa difiere solo por el namespace de la misma señal,
    se remapea únicamente cuando existe UN solo canal de salida candidato.
    Si no hay candidato o hay ambigüedad, el programa se omite en vez de
    publicar una referencia huérfana o elegir una región arbitrariamente.
    """
    output_ids = {
        (ch.get("id") or "").strip()
        for ch in channels
        if (ch.get("id") or "").strip()
    }
    ids_by_signal = defaultdict(set)
    for ch_id in output_ids:
        ids_by_signal[channel_signal_key(ch_id)].add(ch_id)

    reconciled = []
    stats = Counter()

    for elem, meta in programme_pairs:
        programme_id = (elem.get("channel") or "").strip()
        if programme_id in output_ids:
            reconciled.append((elem, meta))
            continue

        candidates = ids_by_signal.get(channel_signal_key(programme_id), set())
        if len(candidates) == 1:
            elem.set("channel", next(iter(candidates)))
            stats["referencias_canal_reconciliadas"] += 1
            reconciled.append((elem, meta))
        else:
            stats["programas_sin_canal_valido_omitidos"] += 1

    return reconciled, stats


# =========================
# MAIN
# =========================

def download_xml(url, output_path):
    print(f"Descargando: {url}", flush=True)
    with SESSION.get(url, stream=True, timeout=DOWNLOAD_TIMEOUT) as r:
        r.raise_for_status()
        if url.lower().endswith(".gz"):
            with gzip.GzipFile(fileobj=r.raw) as gz:
                with open(output_path, "wb") as f:
                    for chunk in iter(lambda: gz.read(1024 * 1024), b""):
                        f.write(chunk)
        else:
            with open(output_path, "wb") as f:
                for chunk in r.iter_content(chunk_size=1024 * 1024):
                    if chunk:
                        f.write(chunk)

def main():
    print("Iniciando script enriquecido v3.2...", flush=True)
    if not TMDB_API_KEY:
        print("AVISO: TMDB_API_KEY no configurada (export TMDB_API_KEY=...); "
              "la guia se genera SIN enriquecimiento TMDB.", flush=True)
    if not os.path.exists(CHANNELS_FILE):
        print("Error: No existe channels.txt", flush=True)
        return
    with open(CHANNELS_FILE, "r", encoding="utf-8-sig") as f:
        allowed_channels = {line.strip() for line in f if line.strip()}
    if not allowed_channels:
        print("Error: channels.txt vacío", flush=True)
        return
    allowed_canonical = {canonical_channel_id(ch) for ch in allowed_channels}
    # matching por identidad de señal: unifica escrituras de la misma
    # señal y evita señales muertas por asimetría de escritura
    allowed_signals = {channel_signal_key(ch) for ch in allowed_channels}

    channel_source_assigned = {}

    good_sources = set()
    for sources in CHANNEL_SOURCE_RULES.values():
        for s in sources:
            good_sources.add(s)

    CHANNEL_ID_ALIASES = {}
    print("Analizando fuentes priorizadas...", flush=True)
    for url in good_sources:
        if url not in EPG_URLS:
            continue
        try:
            download_xml(url, TEMP_INPUT)
            context = ET.iterparse(TEMP_INPUT, events=("start", "end"))
            _, root = next(context)
            for event, elem in context:
                if event != "end":
                    continue
                if elem.tag == "channel":
                    real_id = elem.get("id")
                    if real_id:
                        real_sig = channel_signal_key(real_id)
                        for user_id in allowed_channels:
                            if real_sig == channel_signal_key(user_id):
                                CHANNEL_ID_ALIASES.setdefault(real_id, []).append(user_id)
                                print(f"  -> Match validado: '{real_id}' == '{user_id}'", flush=True)
                    root.remove(elem)
                elif elem.tag == "programme":
                    root.remove(elem)
            del context
            if os.path.exists(TEMP_INPUT):
                os.remove(TEMP_INPUT)
        except Exception as e:
            print(f"Error escaneando fuente {url}: {e}", flush=True)

    # estructura por señal para deduplicación
    written_programmes_by_channel = defaultdict(list)  # canal -> lista de tuplas (start_dt, stop_dt, raw_title, norm_title, start_str, stop_str)
    written_channels = set()

    # los programas se bufalizan para aplicar el registro canónico
    # transversal antes de serializar
    buffered_channels = []
    buffered_programmes = []  # [(elem_clon, meta), ...]

    try:
        for idx, url in enumerate(EPG_URLS, start=1):
            processed_programmes = 0
            prefer_latam = is_latam_feed(url)
            spanish_se_format = use_spanish_season_episode_format(url)
            try:
                print(f"[{idx}/{len(EPG_URLS)}] Fuente: {url}", flush=True)
                download_xml(url, TEMP_INPUT)
                context = ET.iterparse(TEMP_INPUT, events=("start", "end"))
                _, root = next(context)
                for event, elem in context:
                    if event != "end":
                        continue
                    if elem.tag == "channel":
                        ch_id = elem.get("id")
                        canonical_ch_id = canonical_channel_id(ch_id)
                        sig_key = channel_signal_key(ch_id)
                        # la guardia y el bloqueo son por señal; el ID de
                        # salida sigue siendo el canónico
                        if (sig_key in allowed_signals
                                and is_source_allowed_for_channel(ch_id, url)
                                and sig_key not in written_channels):
                            if sig_key not in channel_source_assigned:
                                channel_source_assigned[sig_key] = url
                            if channel_source_assigned[sig_key] != url:
                                root.remove(elem)
                                continue
                            channel_elem = clone_element(elem)
                            channel_elem.set("id", canonical_ch_id)
                            buffered_channels.append(channel_elem)
                            written_channels.add(sig_key)
                        root.remove(elem)
                    elif elem.tag == "programme":
                        processed_programmes += 1
                        if processed_programmes % 5000 == 0:
                            print(f"Procesando... {processed_programmes} programas", flush=True)
                        ch_id = elem.get("channel")
                        canonical_ch_id = canonical_channel_id(ch_id)
                        sig_key = channel_signal_key(ch_id)
                        # matching por señal (no por string canónico)
                        if sig_key in allowed_signals and is_source_allowed_for_channel(ch_id, url):
                            if sig_key not in channel_source_assigned:
                                channel_source_assigned[sig_key] = url
                            if channel_source_assigned[sig_key] != url:
                                root.remove(elem)
                                continue
                            start = elem.get("start", "")
                            stop = elem.get("stop", "")
                            tvmaze_auth = should_use_tvmaze_authoritative(url, ch_id)
                            new_title, is_series, pref_sub, pref_desc, prog_meta = process_programme(
                                elem, start,
                                prefer_latam=prefer_latam,
                                spanish_season_episode_format=spanish_se_format,
                                tvmaze_authoritative=tvmaze_auth,
                            )
                            replace_all_title_elements(elem, new_title, prefer_latam)
                            normalize_subtitle_and_desc(elem, prefer_latam, is_series, pref_sub, pref_desc)
                            normalize_episode_num_elements(elem)

                            # Aplicar el offset UNA sola vez y deduplicar con
                            # los mismos tiempos que finalmente se serializan.
                            apply_channel_offset(elem)
                            adjusted_start = elem.get("start", "")
                            adjusted_stop = elem.get("stop", "")
                            start_dt, _ = parse_datetime_from_xmltv(adjusted_start)
                            stop_dt, _ = parse_datetime_from_xmltv(adjusted_stop)

                            # No publicar timestamps ilegibles ni intervalos
                            # de duración cero/negativa.
                            comparable_basis = (
                                start_dt is not None
                                and stop_dt is not None
                                and ((start_dt.tzinfo is None) == (stop_dt.tzinfo is None))
                            )
                            if not comparable_basis:
                                print(
                                    f"AVISO: programa omitido por timestamp inválido: "
                                    f"canal={ch_id!r}, título={new_title!r}",
                                    flush=True
                                )
                                root.remove(elem)
                                continue
                            if stop_dt <= start_dt:
                                print(
                                    f"AVISO: programa omitido por duración no positiva: "
                                    f"canal={ch_id!r}, título={new_title!r}, "
                                    f"start={adjusted_start!r}, stop={adjusted_stop!r}",
                                    flush=True
                                )
                                root.remove(elem)
                                continue

                            cloned = clone_element(elem)
                            cloned.set("channel", canonical_ch_id)

                            # Deduplicación con los tiempos ya ajustados.
                            if not is_duplicate_programme(
                                sig_key, adjusted_start, adjusted_stop,
                                new_title, written_programmes_by_channel
                            ):
                                new_norm = normalize_text(new_title)
                                written_programmes_by_channel[sig_key].append(
                                    (start_dt, stop_dt, new_title, new_norm,
                                     adjusted_start, adjusted_stop)
                                )
                                buffered_programmes.append((cloned, prog_meta))
                            # Si es duplicado, se omite.
                        root.remove(elem)
                del context
                print(f"Fuente terminada: {url.split('/')[-1]}", flush=True)
            except Exception as e:
                print(f"Error en fuente {url}: {e}", flush=True)
            finally:
                if os.path.exists(TEMP_INPUT):
                    os.remove(TEMP_INPUT)
                # guardar el caché tras cada fuente
                save_cache()
    finally:
        # Último punto de control (si algo falló dentro del bucle igualmente
        # se conserva lo aprendido hasta el último save_cache por fuente).
        save_cache()

    # registro canónico transversal + re-dedup
    final_pairs, reg_stats = apply_canonical_registry(buffered_programmes)

    # Última barrera de integridad: ningún programa puede apuntar a un ID
    # ausente en la lista de <channel>. No se fusionan regiones ambiguas.
    final_pairs, ref_stats = reconcile_programme_channel_references(
        buffered_channels, final_pairs
    )
    reg_stats.update(ref_stats)

    print("Escribiendo y comprimiendo...", flush=True)
    with open(TEMP_OUTPUT, "wb") as out_f:
        out_f.write(b'<?xml version="1.0" encoding="UTF-8"?>\n<tv>\n')
        for channel_elem in buffered_channels:
            out_f.write(ET.tostring(channel_elem, encoding="utf-8"))
            out_f.write(b"\n")
        for elem, _meta in final_pairs:
            out_f.write(ET.tostring(elem, encoding="utf-8"))
            out_f.write(b"\n")
        out_f.write(b"</tv>\n")

    with open(TEMP_OUTPUT, "rb") as f_in:
        with gzip.open(OUTPUT_FILE, "wb") as f_out:
            f_out.writelines(f_in)
    if os.path.exists(TEMP_OUTPUT):
        os.remove(TEMP_OUTPUT)

    total_written = len(final_pairs)
    print(f"Proceso completado: {OUTPUT_FILE} | canales: {len(written_channels)} | programas: {total_written}", flush=True)
    print(f"Registro canónico: {dict(reg_stats)}", flush=True)
    # resumen de peticiones TMDB de la corrida
    print_tmdb_stats()

def apply_channel_offset(elem):
    ch_id = canonical_channel_id(elem.get("channel"))
    offset = CHANNEL_TIME_OFFSETS.get(ch_id, 0)
    if not offset:
        return
    for attr in ("start", "stop"):
        val = elem.get(attr)
        if val:
            m = re.match(r"^(\d{14})(?:\s*([+-]\d{4}))?$", val)
            if m:
                dt = datetime.strptime(m.group(1), "%Y%m%d%H%M%S") + timedelta(minutes=offset)
                tz = m.group(2)
                new_val = f"{dt.strftime('%Y%m%d%H%M%S')} {tz}" if tz else dt.strftime("%Y%m%d%H%M%S")
                elem.set(attr, new_val)

def is_source_allowed_for_channel(channel_id, source_url):
    allowed = CHANNEL_SOURCE_RULES.get(canonical_channel_id(channel_id))
    if not allowed:
        return True
    return source_url in allowed

if __name__ == "__main__":
    main()
