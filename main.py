import requests
import gzip
import xml.etree.ElementTree as ET
import re
import os
import json
import time
import unicodedata
from difflib import SequenceMatcher
from datetime import datetime, timedelta
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from collections import defaultdict, Counter  # NUEVO: defaultdict para almacenar por canal; Counter para el registro canónico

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
USER_AGENT = "xmltv-title-normalizer/3.1-Universal"

# ----------------------------------------------------------------------
# CORRECCIÓN 17 (anti-tormenta HTTP: taxonomía de estados de TMDB).
# Antes, CUALQUIER estado distinto de 200 se trataba como 'transitorio':
# no se cacheaba nada y se reintentaba en la próxima corrida, idioma por
# idioma. Un episodio que TMDB no tiene (telenovelas sin datos por
# episodio, numeración absoluta del feed, temporadas que el feed conoce
# pero TMDB aún no) devolvía 404 una y otra vez: hasta 8 peticiones por
# programa en CADA corrida, para siempre ('un montón de TMDB episode
# HTTP 404'). Verificado contra la API real: el 404 de TMDB es DEFINITIVO
# (body: success=false, status_code=34, 'The resource you requested
# could not be found') e INDEPENDIENTE DEL IDIOMA (un episodio ausente
# da 404 igual en es-MX, es-419, en-US...), así que reintentar los 8
# idiomas era puro desperdicio. Tres políticas nuevas:
#   * NEGATIVE_TTL: los negativos por 404 viven 2 días (no 5) para que
#     un episodio/temporada que TMDB agregue después se recupere pronto
#     (frescura de series al aire preservada) sin re-pedir cada corrida.
#   * SEASON_MAP_REVALIDATE: el mapa de episodios de una temporada se
#     refresca a lo sumo UNA vez por día cuando la consulta no puede
#     servirse del mapa cacheado (episodio ausente o sin nombre).
#   * BREAKER_LIMIT: N fallos transitorios CONSECUTIVOS (5xx/red, tras
#     los reintentos de urllib3) apagan TMDB el resto de la corrida: sin
#     esto una caída de la API alarga la corrida horas con timeouts.
# ----------------------------------------------------------------------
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
    "y", "e", "o", "u", "ni", "pero", "mas", "más",
    "el", "la", "los", "las", "lo",
    "un", "una", "unos", "unas",
    "vs", "v"
}

ENGLISH_MINOR_WORDS = {
    "a", "an", "the", "and", "but", "or", "nor", "for", "so", "yet",
    "at", "by", "in", "of", "on", "to", "vs", "v",
    "as", "if", "than", "that", "this", "with", "without",
    "from", "into", "over", "under", "after", "before", "between",
    # 'en' es palabra española ("en Domingo") y aparece en títulos latinos
    # de feeds US (Telemundo): se respeta en minúscula; en inglés no existe
    # como palabra suelta, así que no puede causar falsos positivos.
    "en",
    # CORRECCIÓN 20: los VERBOS (am/is/are/was/were/be/been/being) y la
    # partícula 'up' YA NO son minor words: AP/Chicago los capitalizan
    # ('Life Is Beautiful', 'Keeping Up with the Kardashians', 'Standing
    # Up to Russia'). Evidencia de replay: 'Are'/'Being'/'Be'/'Up' se
    # de-capitalizaban por error al detectar el segmento como inglés.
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
    # Numerales romanos de secuelas (Blade II, Rocky V, El Padrino III...):
    # como tokens TODO-MAYÚSCULAS deben conservarse, no recapitalizarse a 'Ii'/'Iv'
    "II", "III", "IV", "VI", "VII", "VIII", "IX",
    "XI", "XII", "XIII", "XIV", "XV", "XVI", "XVII", "XVIII", "XIX", "XX",
    "V", "X",
}

# Versión en minúsculas para consulta rápida (preserva siglas en smart_title_case)
KNOWN_ACRONYMS_LOWER = {a.lower() for a in KNOWN_ACRONYMS}

# ======================================================================
# CORRECCIÓN 20: CAPITALIZACIÓN LITERARIA TRANSVERSAL
# La auditoría de la guia generada (2026-12-28) detectó 8 clases de fallo:
#   C20-1  TMDB es-419 entrega títulos con conectores cortos en mayúscula
#          ('La Vida Secreta De Tus Mascotas 2', 'Sicario: El Día Del
#          Soldado', 'Una Navidad De Locos') y CORRECCIÓN 17 los respetaba
#          tal cual -> pasan rotos a la guía.
#   C20-2  Títulos/sub-títulos INGLESES casados con la lista de minor words
#          ESPAÑOLA (canal latam o feed es): 'King On Screen',
#          'Glory Of Love', 'Cocaine In The Clothes', 'A Lie To Die For',
#          'World Of Free Sports (T2026): ...'.
#   C20-3  Numerales romanos desconocidos recapitalizados por force_all:
#          'Sterling y Lolo Wood LXXXIV' -> 'Lxxxiv' (mx.mtv); 'CV directo'
#          -> 'Cv Directo'. Los ya listados (II..XX) sí se conservaban.
#   C20-4  Sigla+dígito recapitalizada: 'NBC4 News' -> 'Nbc4 News',
#          'ABC7 Monday Night PostGame' -> 'Abc7 ...', 'GMA3', 'PIX11',
#          'MS70' (grade numismático).
#   C20-5  Siglas faltantes en la lista: 'PGA TOUR SEASON IN REVIEW' ->
#          'Pga Tour ...' (PGA no estaba); 'GP de Azerbaiyán' -> 'Gp ...'.
#   C20-6  Tokens TODO-MAYÚSCULAS con punto conservados a ciegas por la regla
#          de apóstrofe/punto: '48 HRS.' salió igual (oficial: '48 Hrs.').
#   C20-7  Apellidos escoceses/irlandeses: 'JOHN MCENROE' -> 'Mcenroe'
#          (correcto: 'McEnroe'); force_all además destruiría un 'McEnroe'
#          ya bien puesto en el fuente.
#   C20-8  Sub-títulos TMDB con marcas invisibles FSI/PDI (\u2068\u2069) que
#          bloquean la mayúscula inicial ('\u2068el Retrato\u2069') y nombres
#          de episodio TODO-minúsculas con 'i' inglesa ('i went to prison
#          at 15, i did not assault that officer').
# Además: 'Fox 5 ...' vs 'FOX 5 ...' conviven en el mismo canal (epgus)
# -> se alinea a la forma de marca dominante.
# ======================================================================

# Siglas faltantes con evidencia en la guía o de uso seguro (ninguna es
# palabra común en español ni inglés).
KNOWN_ACRONYMS |= {
    "NASA", "PGA", "GP", "F1", "NCAA", "PBS", "TSN", "MI5", "MI6",
    "NASCAR", "MLS", "AEW", "PBR", "UEFA", "FIFA",
    "EST", "EDT", "CST", "CDT", "MST", "MDT", "PST", "PDT",
    "CEO", "CFO", "COO", "NGO", "MVP", "POV", "GDP", "EU",
}
KNOWN_ACRONYMS_LOWER = {a.lower() for a in KNOWN_ACRONYMS}

# Tokens TODO-MAYÚSCULAS con forma estilizada oficial (camelCase interno)
STYLIZED_TOKENS = {
    "motogp": "MotoGP",
    "macgyver": "MacGyver",
    "macgruber": "MacGruber",
}

# Marca + número: 'Fox 5' -> 'FOX 5' (el fuente mezcla ambas grafías en el
# mismo canal; la de marca es la mayoritaria en epgus)
BRAND_NUMBER_TOKENS = {"fox": "FOX"}

# Prefijos de sigla válidos ante dígitos (NBC4, ABC7, ESPN2, GMA3, PIX11, MS70)
ACRONYM_DIGIT_PREFIXES = KNOWN_ACRONYMS_LOWER | {"gma", "pix", "ms"}

# Mayúsculas que son numerales romanos válidos PERO también palabras reales:
# jamás se conservan como sigla ('MI VIDA' -> 'Mi Vida', no 'MI Vida')
ROMAN_WORD_EXCLUDES = {
    "mi", "di", "id", "li", "vi", "xi", "liv", "civ", "div", "mix",
}

# Continuación de apellido tras 'De/Del': protege 'De Niro', 'Del Toro',
# 'De Minaur'... de la corrección de conectores ('de' minúscula).
SURNAME_CONTINUATIONS = {
    "niro", "toro", "pablo", "minaur", "ravin", "armas", "cruz", "hoya",
    "fuente", "jesus", "jesús", "león", "leon", "grasse", "palma", "vito",
    "jong", "ligt", "gea", "bruyne", "piero", "potro", "zerbi",
    "laurentiis", "havilland", "delorean",
}

# Palabras funcionales SOLO para detectar el idioma de un segmento de título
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

# Marcas invisibles de bidi/aislamiento (FSI/PDI/LRM/RLM...) que TMDB arrastra
# en nombres de episodio ('El Tráfico'): rompen la capitalización inicial
# y ensucian el texto de la guía
INVISIBLE_MARKS_RE = re.compile(r"[\u200e\u200f\u202a-\u202e\u2066-\u2069\ufeff]")

# Conectores CORTOS (<=3 letras) que van en minúscula en medio del título en
# TODA norma seria (RAE, AP, Chicago, BBC). Los 4+ letras ('Over', 'Under',
# 'From', 'That'...) quedan fuera: AP los capitaliza y son oficiales
# ('Homes Under the Hammer', 'Keeping Up with the Kardashians').
# Los artículos el/la/los/las/lo quedan fuera: 'El Chavo', 'El Salvador',
# 'La Liga', 'La La Land' son nombre propio con artículo.
# 'up' queda fuera: partícula frásica oficial ('Keeping Up...').
# 'so'/'yet' fuera: adverbio ('Why So Serious?'). Verbos (is/was/...)
# fuera: AP los capitaliza ('Life Is Beautiful').
SHORT_MINOR_SURGICAL_ES = {
    "de", "del", "al", "en", "con", "sin", "por", "a", "y", "e", "o", "u",
    "un", "una", "vs",
}
SHORT_MINOR_SURGICAL_EN = {
    "a", "an", "the", "and", "but", "or", "nor", "for", "as", "at", "by",
    "in", "of", "on", "to", "if", "vs", "en",
}

CHANNEL_TIME_OFFSETS = {
    "Lifetime.ar": +11,
    "WarnerChannel.gt": -2,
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
    """CORRECCIÓN 17: TTL por entrada. Los marcadores negativos (404 de
    TMDB) expiran antes que el caché general para no congelar recursos
    que TMDB puede agregar después (episodios de series al aire)."""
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
    """CORRECCIÓN 15: devuelve la ENTRADA completa del caché (dict con 'ts'
    y 'data') o None si no existe / está expirada.

    Hace falta porque cache_get() devolvía None tanto para 'no está en
    caché' como para 'está cacheado como null': el caché negativo estaba
    MUERTO (las búsquedas vacías se re-pedían a la API por cada programa,
    quemando cuota y alargando las corridas horas) y, a la inversa, los
    fallos transitorios de red sí se cacheaban como null. Con esta
    función los null cacheados se respetan y los fallos de red no se
    guardan (cada llamador distingue ambos casos).
    """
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
# CORRECCIÓN 19: IDENTIDAD DE SEÑAL (canal + región)
# =========================
#
# Una 'señal' es una variante regional CONCRETA de un canal, identificada
# por la tupla (país, red, calificador regional). Resuelve el error de
# deduplicación por colisión/fragmentación de identidad entre señales:
#
#   - FRAGMENTACIÓN: la misma señal pedida con dos escrituras produce dos
#     identidades ('ESPN.gt' vs 'gt#espn'; 'co.tnt' vs 'co#tnt'). Si dos
#     fuentes traen cada escritura, la señal se lista DOS veces y sus
#     parrillas se intercalan: el mismo programa aparece repetido a horas
#     distintas (el bug reportado). Hoy channels.txt contiene 18 pares
#     así ('ESPN.mx'+'mx#espn', 'AXN.gt'+'gt#axn'...).
#   - RECUPERACIÓN: 13 señales solicitadas existen en las fuentes pero
#     jamás llegaron a la guía porque la escritura del feed no coincidía
#     EXACTAMENTE con la de channels.txt ('ESPN.gt' vs 'gt#espn',
#     'HBOFamily.gt' vs 'gt#hbo-family', 'Sony.hn' vs 'hn#sony'...).
#
# Reglas anti-colisión (NUNCA se fusionan señales legítimas distintas):
#   - El calificador regional es parte de la identidad: 'warnerchannel.us@
#     mexico' != 'warnerchannel.us@south'; 'BBCOne.uk@LondonHD' es única.
#   - El país es parte de la identidad: 'co#tnt' != 'tnt.us'.
#   - '+' se conserva: 'ESPN+' != 'ESPN'. 'HD'/'SD' quedan en la red:
#     'gt#amc' != 'gt#amc-hd' (el usuario mantiene ambos canales).
#   - Prefijos de 2 letras que no son países no cuentan como país
#     ('x#espn' no colisiona con 'mx#espn').
#
# El ID de SALIDA de la guía NO cambia: sigue siendo canonical_channel_id
# del canal de la fuente (compatibilidad con playlists existentes). La
# identidad solo gobierna el matching contra channels.txt, el bloqueo de
# fuente y el contexto de deduplicación (siempre DENTRO de la misma
# señal; las demás regiones jamás se tocan).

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

# ---------------------------------------------------------------
# CORRECCIÓN 20: utilidades de capitalización literaria
# ---------------------------------------------------------------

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
    """CORRECCIÓN 20 (C20-6 apóstrofes): tokens con apóstrofe SIN puntos.
    - ya bien casados ('Don't', 'O'Connor', 'McDonald's') -> tal cual
    - 'DON'T' -> 'Don't', 'O'CONNOR' -> 'O'Connor', 'D'ANGELO' -> 'D'Angelo',
      'MCENROE'->'McEnroe' (vía Mc), 'GEORGE'S' -> 'George's', 'Y'ALL'->'Y'all'
    """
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
        # ya casado: 'Don't', 'O'Connor', 'L'amour', 'l'amour'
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
    """CORRECCIÓN 20 (C20-6 puntos): tokens con punto.
    - Iniciales ('S.W.A.T.', 'J.K.', 'L.A.', 'S.O.S') -> tal cual
    - Siglas con puntos conocidas ('U.S.A.', 'N.C.I.S.', 'D.C.') -> CAPS
    - Todo-mayúsculas desconocidas ('HRS.', 'PT.') -> 'Hrs.', 'Pt.'
      (evidencia: '48 HRS.' salía intacto; oficial '48 Hrs.')
    - Ya bien casados ('Jr.', 'Dr.', 'St.', 'Vs.') -> tal cual
    """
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
            # sigla conocida se conserva: 'NASA'S' -> "NASA's"
            if base.lower() in KNOWN_ACRONYMS_LOWER:
                return base.upper() + apos_s
            # Mc-prefix: 'MCDONALD'/'MCDONALD'S' -> 'McDonald'/'McDonald's'
            if re.fullmatch(r"MC[A-ZÁÉÍÓÚÑ]{2,}", base):
                return "Mc" + _recap_word(base[2:].lower()) + apos_s
            return _recap_word(base.lower()) + apos_s
        return base + apos_s
    # ------------------------------------------------------------------
    # CORRECCIÓN 20 (regresión de replay): una ELIPSIS final ('tiempo...')
    # se conserva ÍNTEGRA; antes el split dejaba un solo punto ('Tiempo.').
    # ------------------------------------------------------------------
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
        # iniciales: S.W.A.T. / J.K. / L.A. / S.O.S -> conservar TODO
        return base + trail + apos_s
    joined = "".join(segs).lower()
    if joined in KNOWN_ACRONYMS_LOWER:
        return _suf(".".join(s.upper() for s in segs))
    if base.isupper():
        # 'HRS.' -> 'Hrs.' ; 'PT.' -> 'Pt.'  (solo TODO-MAYÚSCULAS: los
        # 'pirata.'/'sr.'/'vs.' del fuente se respetan tal cual, como siempre)
        return _suf(".".join(_recap_word(s.lower()) for s in segs))
    # ya casado o minúscula con punto: 'Jr.', 'St.', 'pirata.', 'sr.'
    return base + trail + apos_s

def _is_word_token(token):
    return bool(re.match(r"[\w'.]+", token))

def smart_title_case(text, use_spanish=False, force_all=False, clean_spacing=True):
    """
    Capitaliza un título preservando EXACTAMENTE los espacios y la puntuación.
    - Si force_all=True: todas las palabras se capitalizan según reglas (para títulos originales).
    - Si force_all=False: se respetan las mayúsculas internas y acrónimos; solo se capitalizan
      palabras que no estén ya correctamente capitalizadas (para títulos de TMDB/TVMaze).
    - clean_spacing: si es True, primero se aplica clean_punctuation_spacing.
    - CORRECCIÓN 20: el idioma de las minor words se decide POR SEGMENTO del
      título (split por ':'), no solo por el canal: un título inglés en un canal
      latam ya no se casa con la lista española ('King on Screen', 'Glory of
      Love'). Conserva numerales romanos válidos (LXXXIV, CCCLIII), siglas con
      dígitos (NBC4, GMA3), apellidos McXxx, marcas Fox+dígito y estilizados
      (MotoGP); y recapitaliza 'HRS.'->'Hrs.', 'DON'T'->'Don't',
      'O'CONNOR'->'O'Connor', 'MCENROE'->'McEnroe'.
    """
    if not text:
        return text
    if clean_spacing:
        text = clean_punctuation_spacing(text)
    text = strip_invisible_marks(text)
    # Idioma por segmento (delimitado por ':'): cada segmento usa su lista
    default_lang = "es" if use_spanish else "en"
    segments = re.split(r"(:)", text)
    # índice del último segmento con contenido (para la regla 'última palabra
    # del título en mayúscula'; los segmentos que terminan en ':' NO aplican:
    # 'La Carrera de la Batalla de: A Que...' debe conservar 'de')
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
    """Cuerpo histórico de smart_title_case para UN segmento ya tipificado."""
    tokens = re.findall(r"[\w'.]+|[^\w'.]+", text)
    # lookahead: siguiente token de palabra (para 'Fox 5' -> 'FOX 5')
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
            # (1) apóstrofes y puntos: gestión inteligente (C20-6)
            if "'" in token or "\u2019" in token or "." in token:
                result.append(_fix_dotted_token(token))
                # solo 'V.'/'Vs.' (versus, siempre ante nombre) activa la
                # mayúscula siguiente; el resto de tokens con punto NO
                # ('U.S.A. para Africa', 'volver... al Futuro')
                capitalize_next = bool(re.fullmatch(r"[Vv]s?\.", token))
                prev_word_low = low
                continue
            # (2) McXxx ya bien casado se respeta SIEMPRE (C20-7): 'McEnroe'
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
            # (3) estilizados oficiales en TODO-MAYÚSCULAS: 'MOTOGP' -> 'MotoGP'
            if token.isupper() and low in STYLIZED_TOKENS:
                result.append(STYLIZED_TOKENS[low])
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
                # sigla+dígito: NBC4, ABC7, ESPN2, GMA3, PIX11, MS70 (C20-4)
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
            # (7) recapitalización estándar. Una palabra repetida ('La La',
            # 'Chitty Chitty', pero también 'la la' o 'volver, volver') NO se
            # fuerza: conserva el casing del fuente salvo TODO-MAYÚSCULAS
            if prev_word_low == low:
                result.append(_recap_word(low) if token.isupper() else token)
            elif capitalize_next or low not in minor_words:
                result.append(_recap_word(low))
            else:
                result.append(low)
            capitalize_next = False
            prev_word_low = low
        else:
            # Bloque de puntuación / espacios
            result.append(token)
            # ':' '¡' '¿' '!' '?' activan la siguiente mayúscula. CORRECCIÓN 20:
            # el ESPACIO ya NO desactiva la marca (el fuente trae ': EL' con
            # espacio y la mayúscula tras ':' se perdía -> 'Sicario: el Día').
            # '/' y ';' delimitan ítems/sub-títulos independientes
            # ('Pups Save X / Pups Save Y', 'A; The B') -> también la activan.
            if any(c in token for c in ':¡!¿?!/;'):
                capitalize_next = True
                prev_word_low = None
            elif token.strip() == "":
                pass  # espacio: conserva el estado
            else:
                capitalize_next = False
    # ------------------------------------------------------------------
    # CORRECCIÓN 20: la ÚLTIMA palabra del TÍTULO (no de cada segmento)
    # jamás queda en minúscula ('A LIE TO DIE FOR' -> 'A Lie to Die For',
    # norma AP/Chicago). Solo si is_final, y respetando palabras repetidas
    # fuente-estilizadas ('Kenny Oh la la!') y tokens con puntos ('de...').
    # ------------------------------------------------------------------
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

# ---------------------------------------------------------------
# CORRECCIÓN 20: pase quirúrgico final de conectores cortos
# ---------------------------------------------------------------

def fix_literary_casing(text, use_spanish=False):
    """Corrige SOLO errores literarios objetivos en un título YA formado
    (incluidos nombres oficiales de TMDB/TVMaze que CORRECCIÓN 17 respeta):
    conectores cortos en mayúscula en medio del título.
      'La Vida Secreta De Tus Mascotas 2' -> 'La Vida Secreta de Tus Mascotas 2'
      'Sicario: El Día Del Soldado'       -> 'Sicario: El Día del Soldado'
      'A Lie To Die For'                  -> 'A Lie to Die For'
      'King On Screen'                    -> 'King on Screen'
    NUNCA toca: primera palabra de segmento, última palabra del título,
    post ':¡¿!?', previa inicial simple ('E.T.'), posesivo 's
    ('Pratchett's The'), palabra repetida ('La La Land'), siglas/romanos,
    tokens con dígitos, apellidos 'De Niro'/'Del Toro' (SURNAME_CONTINUATIONS),
    conectores de 4+ letras ('Over'/'Under'/'From': oficiales en estilo AP)
    ni artículos el/la/los/las (fuera del set). Idioma por segmento (split ':').
    Además alinea 'Fox 5' -> 'FOX 5' (consistencia de marca intra-canal).
    """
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
        # marca + número: 'Fox 5' -> 'FOX 5' (aplica también a la primera
        # palabra: la marca abre el título)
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
            # tras puntuación fuerte o delimitadores de ítems la mayúscula es
            # deliberada: '¡!¿?' (frases), ',' ';' (listas de ítems/segmentos
            # 'Above the Below, ... In Waves'), '/' (sub-títulos 'The Birth /
            # The Revelation'), '-' (título - subtítulo), '.' (abreviatura
            # 'V. The Ham Sandwich', 'E.T. El') y '…'
            gap = seg[alpha[idx - 1][1]:s]
            if re.search(r"[¡!¿?,;./\-…]", gap):
                continue
            # posesivo: 'Pratchett's The' o inicialismo doble: 'E.T. El'
            # (la inicial simple suelta NO protege: 'Control F for Murder')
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

def fix_subtitle_baseline(text):
    """CORRECCIÓN 20 (C20-8): arreglos mínimos de línea base para sub-títulos
    provenientes de TMDB/TVMaze (que NO pasan por smart_title_case en canales
    no-latam): elimina marcas invisibles, asegura mayúscula inicial (salvo
    '...' inicial u hora '8:30 p. m.') y corrige el 'i' inglés suelto
    ('i went to prison...' -> 'I went to prison..., I ...')."""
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
        # estilizados tipo 'iCarly'/'eDVIP' (mayúscula interna) se respetan
        if not any(c.isupper() for c in first_word[1:]):
            text = text[:m.start()] + first_word[0].upper() + text[m.start() + 1:]
    # 'i' inglés suelto -> 'I' (solo con detección inglesa fuerte; el italiano
    # 'i Medici' no se toca porque no puntúa como inglés)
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
    # ------------------------------------------------------------------
    # CORRECCIÓN 6 (restrictiva): si al normalizar a ASCII se destruyó más
    # de la mitad de un título (p.ej. el concierto japonés
    # '夜会VOL.20「リトル・トーキョー」' se vuelve 'vol 20'), la igualdad
    # resultante es espuria y NO puede puntuar como match. Sin esto, un
    # programa 'Vol 20' de un canal latinoamericano matcheó ese concierto
    # japonés con title_ratio 1.0 por la colisión al normalizar.
    # ------------------------------------------------------------------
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
    # Títulos estilizados legítimos que smart_title_case recapitalizaría mal
    # ('M3GAN' -> 'M3gan') porque TODO-MAYÚSCULAS ya no se conserva a ciegas:
    normalize_text("M3GAN"): "M3GAN",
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
                # Sanity: los años de cartel válidos están en este rango.
                # Antes se aceptaban basuras tipo "4334" que luego chocaban
                # con el filtro por año y mataban candidatos correctos.
                if 1900 <= y <= 2030:
                    return str(y)
            except Exception:
                pass
    return None

def extract_year_from_date(elem):
    """
    CORRECCIÓN 7: lee el elemento <date> de XMLTV como evidencia de año.

    Los feeds curados (iptv-epg US, tvpassport) sí lo traen; mi.tv NO lo
    tiene (verificado: 0 elementos <date> en mx_mitv.xml), de modo que los
    feeds latinos no cambian en absoluto. Caso real que esto repara: HBO.us
    emite la SERIE nueva 'Harry Potter' (2026) pero epg-us-custom la titula
    "Harry Potter and the Philosopher's Stone"; sin evidencia de año TMDB
    matcheaba la película de 2001 (título idéntico, 17.469 puntos) y la guía
    quedaba con 118 programas renombrados como la película. Con
    <date>2026</date> la película queda vetada y la serie (id 224377,
    primer episodio 2026-12-25) gana vía el patrón subtítulo (CORRECCIÓN 3).

    IMPORTANTE (anti-falso-match): en SERIES el <date> suele ser el año de
    la TEMPORADA, que puede diferir del estreno original por décadas
    ('The Simpsons': <date>2026</date> vs premiered 1989). Por eso esta
    señal se usa de forma SUAVE: veto duro SOLO para candidatos 'movie'
    (donde <date> = año de estreno) y bono/malus para tv; nunca veta
    candidatos tv ni se envía como filtro 'year' de la búsqueda.
    """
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
        # CORRECCIÓN 12: variantes con puntuación entre los números, que
        # antes NO se reconocían y dejaban el S/E incrustado en el título
        # base ('Parejas asesinas. Temporada 3. Episodio 09 | Temp. 3 Ep. 1'
        # salía con la temporada duplicada y un S/E del xmltv-num que
        # contradecía al del título).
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
        # CORRECCIÓN 12: colas tipo '... Temporada 3. Episodio 09' (con
        # puntuación) que antes quedaban dentro del título base.
        r"\s*[.,;:|\-–—]*\s*Temporada\s*\d+\s*[.,;:]?\s*Episodio\s*\d+\s*$",
        r"\s*[.,;:|\-–—]*\s*Temp\.?\s*\d+\s*[.,;:]?\s*Ep\.?\s*\d+\s*$",
        r"\s*[.,;:|\-–—]*\s*Season\s*\d+\s*[.,;:]?\s*Episode\s*\d+\s*$",
    ]
    for pat in patterns:
        out = re.sub(pat, "", out, flags=re.IGNORECASE).strip()
    return out

def extract_english_title(elem, min_words=1):
    """
    Extrae el título en inglés del EPG para usarlo SOLO como query de búsqueda
    en la rama inglesa de get_tmdb_data.

    CORRECCIÓN 4: antes se exigían >=2 palabras y 'Blade' (1998) quedaba fuera:
    la búsqueda es-MX del título completo 'Blade, el cazavampiros' devuelve 0
    resultados en TMDB, así que la rama inglesa era la única vía para
    encontrarlo. Se permite ahora min_words=1 porque la rama inglesa es
    inofensiva: todo candidato devuelto se sigue verificando en
    _score_tmdb_item contra el título en ESPAÑOL del EPG + el año (veto +-1,
    patrón subtítulo con año EXACTO), de modo que una query genérica de una
    palabra no puede producir un falso match; lo peor que pasa es que la
    búsqueda no lleva a nada.

    Para no lanzar búsquedas inútiles se filtran los genéricos de EPG que
    nunca son títulos reales y las 'palabras' de una sola letra. La lista de
    genéricos se obtuvo observando las frecuencias reales en las fuentes
    mi.tv: 'Comedia' x681, 'Drama' x449, 'Acción' x254, 'Erótica' x167,
    'Terror' x137, 'Animación' x121, 'C.Ficción' x83, 'Familiar' x82,
    'Biográfico' x46, 'Romántica' x38, 'Musical' x33, 'Suspenso' x23,
    'Western' x23, 'Thriller' x21, 'Bélica' x18... mientras que los títulos
    de una palabra REALES sí se buscan ('Uncharted' x47, 'Neighbors' x34,
    'Baywatch' x32, 'Skyscraper' x24, 'Megamind' x24, 'Saw', 'Blade'...).
    La comparación es sin acentos ni mayúsculas ('Acción' == 'accion').
    """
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

# ======================================================================
# CORRECCIÓN 17: estado global de TMDB (cortacircuitos + estadísticas).
# ======================================================================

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
    """GET a TMDB con la taxonomía de estados (CORRECCIÓN 17).

    Devuelve (estado, json|None) con estado en:
      'ok'         -> 200 con JSON válido (resetea el cortacircuitos)
      'absent'     -> 404: el recurso NO EXISTE. Definitivo e
                      independiente del idioma (verificado contra la API:
                      status_code=34). Se puede cachear como negativo.
                      NO es un fallo: la API respondió bien.
      'fatal'      -> 401: key inválida/revocada; TODO seguirá fallando.
                      Apaga TMDB el resto de la corrida.
      'transient'  -> 429/5xx/red: ya urllib3 reintentó (status_forcelist
                      + backoff). No se cachea; cuenta para el
                      cortacircuitos.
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
    # CORRECCIÓN 15: se respeta el null cacheado (búsqueda ya hecha, sin
    # resultados); solo se cachea null/empty cuando la API RESPONDIÓ.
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
        # CORRECCIÓN 17: 404 es definitivo para esta consulta (no
        # transitorio). Se cachea el vacío con TTL corto de negativos.
        cache_set(cache_key, {"results": []}, TMDB_NEGATIVE_TTL_SECONDS)
        return {"results": []}
    # 'fatal' (401; cortacircuitos ya activado) o 'transient' (429/5xx/red):
    # NO se cachea (reintento la próxima vez)
    return None

def tmdb_get_localized_details(tmdb_id, media_type, prefer_latam=False):
    if not TMDB_API_KEY or not tmdb_id or media_type not in ("movie", "tv"):
        return None, None
    # ------------------------------------------------------------------
    # CORRECCIÓN 17: 404 en /movie/{id} o /tv/{id} significa 'id inválido
    # o eliminado' (pasa: TMDB borra duplicados). Es DEFINITIVO e
    # independiente del idioma, así que se marca UNA sola vez para todos
    # los idiomas con TTL de negativos; antes se reimprimía
    # 'transitorio' por cada idioma en cada corrida para un id muerto.
    # ------------------------------------------------------------------
    absent_key = f"tmdb_details_absent:{media_type}:{tmdb_id}"
    if cache_get_entry(absent_key) is not None:
        return None, None
    if prefer_latam:
        lang_chain = ["es-MX", "es-419", "es-AR", "es-CO", "es-CL", "es-PE", "es-US", "es"]
    else:
        lang_chain = ["en-US", "en"]
    for lang in lang_chain:
        cache_key = f"tmdb_details:{media_type}:{tmdb_id}:{lang}"
        # CORRECCIÓN 15: null cacheado = 'idioma sin traducción' confirmado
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
    """Mapa de episodios de una temporada en un idioma (CORRECCIÓN 17).

    Sustituye la vieja estrategia 'una petición HTTP por episodio' (que
    ante datos ausentes generaba hasta 8 peticiones 404 por programa en
    CADA corrida) por 'una petición por temporada': /tv/{id}/season/{s}
    devuelve TODOS los episodios con su nombre/sinopsis en el idioma
    pedido, de modo que una sola respuesta responde a todas las consultas
    de esa temporada (verificado contra la API: el conjunto de
    episode_number es idéntico en cualquier idioma; el idioma solo afecta
    a name/overview).

    focus_episode: si se pide un episodio que el mapa cacheado no puede
    servir (no está, o está sin nombre) y el mapa tiene más de
    TMDB_SEASON_MAP_REVALIDATE_SECONDS de antigüedad, se refresca UNA vez
    antes de responder. Cota: <= 1 petición por (show, temporada, idioma)
    por día, y frescura <= 24 h para episodios que TMDB agrega tarde
    (series al aire). Si el mapa es reciente, la ausencia se toma como
    definitiva (en memoria; no gasta peticiones).

    Devuelve (mapa, estado) con estado en {'ok', 'absent', 'error'}:
      'ok'     -> mapa dict {episode_number: {name, overview, air_date}}
      'absent' -> la temporada NO existe en TMDB (404) o existe sin datos
                  de episodios: definitivo para TODOS los idiomas. Se
                  guarda el marcador negativo tmdb_season_absent (TTL de
                  negativos) para no repetir la petición.
      'error'  -> fallo transitorio (429/5xx/red) o TMDB apagado: no se
                  cachea nada; se reintenta en la próxima corrida.
    """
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
    """Nombre/sinopsis de UN episodio vía mapa de temporada (CORRECCIÓN 17).

    Contrato de salida IDÉNTICO al de la versión anterior (None, None o
    (nombre, sinopsis)); cambia por completo la vía de obtención:
      1. Vía rápida legada: claves tmdb_episode:{id}:{s}:{e}:{lang} de
         corridas previas (datos válidos; expiran solas en <= 5 días).
      2. Mapa de la temporada en el primer idioma de la cadena: decide la
         EXISTENCIA del episodio (la existencia no depende del idioma;
         un episodio ausente es ausente en los 8 idiomas).
      3. Si existe pero el primer idioma no trae nombre, se consulta el
         mapa de los siguientes idiomas (cacheados; solo fetch la primera
         vez por idioma).
    Un episodio inexistente cuesta 0 peticiones si el mapa está en caché
    y <= 1 por temporada/día si hay que refrescar; antes costaba 8
    peticiones 404 por programa en cada corrida, para siempre.
    """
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
        # La temporada no existe o no tiene episodios en TMDB:
        # definitivo para todos los idiomas (antes: 404 x 8 idiomas x
        # cada corrida)
        return None, None
    if state == "error":
        # Fallo transitorio o TMDB apagado: sin cachear, como antes
        return None, None
    if episode not in first_map:
        # Episodio ausente en un mapa ya revalidado (focus_episode fuerza
        # refresco si el mapa estaba rancio): definitivo. NO se intenta
        # 'adivinar' renumeraciones (numeración absoluta del feed p.ej.):
        # atribuir un nombre de otro episodio sería un falso positivo.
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
            # Se mantiene viva la clave legada por episodio (compatibilidad
            # con cachés y herramientas previas; cuesta una entrada)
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

    # ------------------------------------------------------------------
    # CORRECCIÓN 1 (anti-vandalismo, restrictiva): si el programa tiene año
    # conocido (regex del título o URL de la imagen), se rechaza todo
    # candidato SIN fecha de estreno. Antes, un candidato sin fecha esquivaba
    # el veto de años ("if year and candidate_year") y podía ganar con la
    # puntuación máxima. Casos reales: la entrada vandalizada 1723450
    # 'COMO ENTRENAR A TU DRAGON' (sin fecha) derrotó al remake real de 2025
    # en mx.hbooestehd; el duplicado 887250 sin fecha derrotó a 'Venom:
    # Carnage Liberado' (580489); el duplicado 963626 derrotó a 'Tres son
    # multitud' (1819).
    # ------------------------------------------------------------------
    if (year or date_year) and not candidate_year:
        return None

    # ------------------------------------------------------------------
    # CORRECCIÓN 7b (año de <date>, restrictiva): veto duro SOLO para
    # candidatos 'movie'. En películas <date> = año de estreno, así que un
    # desajuste >1 es concluyente (p.ej. la película 'Harry Potter and the
    # Philosopher's Stone' de 2001 vetada por <date>2026</date> cuando el
    # canal emite la serie nueva). Para tv NO veta: en series <date> suele
    # ser el año de temporada (Los Simpson: 2026 vs estreno 1989) y un veto
    # ahí mataría matches correctos; tv solo recibe el malus suave de abajo.
    # ------------------------------------------------------------------
    if date_year and candidate_year and item.get("media_type") == "movie":
        try:
            if abs(int(date_year) - int(candidate_year)) > 1:
                return None
        except (TypeError, ValueError):
            pass

    # ------------------------------------------------------------------
    # CORRECCIÓN 2 (firma de vandalismo, restrictiva): candidato sin fecha,
    # 0 votos y título TODO EN MAYÚSCULAS = entrada vandalizada tipo
    # 'COMO ENTRENAR A TU DRAGON'. Los shows legítimos sin fecha en TMDB
    # ('SportsCentre', 'Funny You Should Ask', 'NFL Live'...) no escriben
    # el título en mayúsculas, por lo que no se ven afectados. Solo aplica
    # cuando hay >=4 letras (para no tocar siglas tipo 'ET' o 'TV').
    # ------------------------------------------------------------------
    if (not candidate_year and votes == 0 and candidate_title
            and candidate_title.isupper()
            and sum(1 for c in candidate_title if c.isalpha()) >= 4):
        return None

    # ------------------------------------------------------------------
    # CORRECCIÓN 3 (patrón "Título original, subtítulo español", puerta
    # COMPENSADA para no introducir falsos matches): los feeds mi.tv
    # titulan 'Blade, el cazavampiros', 'ET, el extraterrestre' o
    # 'Blade II, cazador de vampiros', pero en TMDB el título es solo la
    # parte original ('Blade', 'E.T. El extraterrestre'), por lo que el
    # title_ratio cae por debajo del umbral y el match correcto se
    # rechazaba. La puerta SOLO se abre cuando TODAS las señales
    # independientes coinciden:
    #   1. Año EXACTO del candidato == año conocido del programa (no +-1).
    #   2. TODOS los tokens significativos del título candidato están
    #      contenidos en el título del EPG (el candidato es la parte
    #      original; p.ej. {blade} contenido en {blade, cazavampiros}).
    #   3. El candidato es creíble: >=1 voto o popularity >= 1.0 (las
    #      entradas vandalizadas tienen 0 votos y ~0 de popularidad).
    #   4. Piso de title_ratio >= 0.35 contra coincidencias triviales.
    # ------------------------------------------------------------------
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
        # --------------------------------------------------------------
        # CORRECCIÓN 18 (restrictiva): banda marginal de título [0.58,
        # 0.72) sin patrón subtítulo = el título parecido SOLO es
        # aceptable con año EXACTO que corrobore la identidad. Casos
        # reales que esto elimina: 'Love Under the Mistletoe' ->
        # 'Operation Mistletoe' (ratio 0.651, sin año, con un desc_ratio
        # inflado por el vocabulario navideño genérico compartido por
        # todas las películas del género) y 'Hollywood One on One' ->
        # 'Hollywood on Parade No. B-1' (27 apariciones, ratio ~0.6, sin
        # año). Los matches legítimos con título-variante de traducción
        # traen año exacto y sobreviven ('Blade, el cazavampiros' 1998,
        # 'Potiche: mujeres al poder' 2010, 'El juego del miedo IV'
        # 2007, 'Volver al futuro II' 1989...).
        # --------------------------------------------------------------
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
        # CORRECCIÓN 7c: el año de <date> solo da bono/malus SUAVE para tv
        # (año de temporada): 'Bad Girls Club' <date>2008</date> vs estreno
        # 2006 recibe -1.0 pero sigue ganando por título; una serie vieja
        # con <date> de temporada reciente tampoco muere por esto.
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
        # Bono de corroboración del patrón subtítulo (CORRECCIÓN 3): año exacto
        # + contención de tokens + credibilidad son señales independientes que
        # juntas respaldan el match aunque title_ratio sea bajo. Sin este bono,
        # 'Blade, el cazavampiros' (1998) puntuaría ~5.2 y quedaría por debajo
        # del umbral de aceptación 5.5 pese a ser el match correcto.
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
        # CORRECCIÓN 11: el título ORIGINAL es un alias clave para la
        # adopción canónica: 'The Big Bang Theory' es el original de 'La
        # Teoría del Big Bang'; sin este campo, una entrada sin enriquecer
        # titulada en inglés no puede adoptar el nombre canónico en español.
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
    """
    Desempate determinista entre candidatos de TMDB (CORRECCIÓN 5):
    a puntuación IGUAL, se prefiere el candidato CON fecha de estreno y, si
    ambos la tienen, el de más votos. Así un duplicado sin fecha (p.ej. 'The
    Intern' id 814205: sin fecha, 0 votos) no puede empatar a 15.0 con la
    película real ('The Intern' id 227981: 2015, ~2000 votos) y ganarle por
    orden de llegada. Solo reordena empates exactos: nunca cambia el ganador
    cuando hay puntuaciones distintas.
    """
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
    # Clave de caché (CORRECCIÓN 7): el año de <date> se marca con '[d...]' para
    # NO colisionar con las entradas viejas calculadas sin esa evidencia (la
    # lección del caso Blade: dos lógicas distintas jamás comparten clave).
    # mi.tv no trae <date>, así que las ~15k claves latinas existentes no
    # cambian ni se invalidan.
    year_key = str(year or "")
    if date_year:
        year_key += f"[d{date_year}]"
    cache_key = (f"tmdb_v4:{normalize_text(title)}:{normalize_text(english_title or '')}:"
                 f"{year_key}:{season or ''}:{episode or ''}:{'latam' if prefer_latam else 'eng'}")
    # CORRECCIÓN 15: se respeta la decisión null cacheada (ya se buscó y no
    # hubo match); evita recomputar cada aparición del mismo programa.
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

    # CORRECCIÓN 15: la decisión 'null' solo se cachea si la API pudo
    # responder (search_ok). Un fallo de red no es una decisión: cachearlo
    # envenenaría el match por 5 días.
    if search_ok:
        cache_set(cache_key, None)
    return None

# Subtítulos/nombres de episodio genéricos que NUNCA corroboran un match de
# TVMaze (CORRECCIÓN 8). Los feeds dejan huecos con marcadores que no son
# contenido real; usarlos como 'evidencia' de coincidencia fabrica matches.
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
    # CORRECCIÓN 15: se respeta la decisión null cacheada (ya se buscó ese
    # show+fecha y no hubo episodio válido).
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

            # ----------------------------------------------------------------
            # CORRECCIÓN 9 (restrictiva): piso de similitud del show.
            # Antes, un show con sim 0.3 podía competir y ser rescatado por
            # el bono de subtítulo; hermanos con título extendido ('Jack
            # Reacher' vs 'Jack Reacher: Never Go Back', ~0.3) quedaban fuera
            # solo por azar de orden. Con el piso 0.45 ni el bono puede
            # rescatarlos. 'Harry Potter' vs 'Harry Potter and the
            # Philosopher's Stone' (0.462) sigue pasando, y los 146 matches
            # legítimos cacheados (mínimo 0.667 sin contar los dos Harry
            # Potter) no se tocan.
            # ----------------------------------------------------------------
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
                # ----------------------------------------------------------------
                # CORRECCIÓN 8 (restrictiva): el subtítulo solo corrobora si
                # AMBOS lados son títulos reales. 'TBA'/'Pilot'/'Episode N'
                # son marcadores de hueco, no contenido. Caso real: 'Bad Girls
                # Club' (sim 0.583) fue rescatado hasta 'Bad Girls Club:
                # Unfinished Business' S1E1 gracias a un ep-name 'TBA' y E!
                # quedó renombrado en la guía con el show equivocado.
                # ----------------------------------------------------------------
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

    # ------------------------------------------------------------------
    # CORRECCIÓN 14: tras los strips la base jamás puede arrastrar
    # separadores huérfanos al inicio (se observó ': A Rugby Story' en
    # tsn2.ca, residuo de un corte de subtítulo) ni quedar vacía. Se
    # limpia el prefijo y, si quedó vacía, se cae al título original sin
    # su S/E inicial.
    # ------------------------------------------------------------------
    base_title = re.sub(r"^[\s:|\-–—,;]+", "", base_title).strip()
    if not base_title:
        fallback_base = strip_leading_se_from_text(clean_title or raw_title or "").strip()
        base_title = re.sub(r"^[\s:|\-–—,;]+", "", fallback_base).strip()

    image_year = extract_year_from_image(elem)
    # CORRECCIÓN 7: <date> como evidencia de año (solo feeds curados; mi.tv
    # no lo trae). Se mantiene APARTE del año estricto porque su semántica
    # en series (año de temporada) no soporta el veto duro +-1 general.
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
                # ------------------------------------------------------------
                # CORRECCIÓN 10 (restrictiva): no aplicar el nombre/resumen
                # del episodio de TVMaze si (a) es basura ('TBA', 'Pilot',
                # ...) o (b) su S/E contradice el S/E ya conocido del fuente.
                # Casos reales: el maratón de hbo.us mezcló el S01E01 del
                # fuente con el nombre del S01E02 de TVMaze ('The Sorting
                # Hat'); y los matches de RHONY pusieron sub-título 'TBA' en
                # la guía. El título del show y el S/E se aplican igual: solo
                # se filtra el metadato del EPISODIO dudoso.
                # ------------------------------------------------------------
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

    # --- CAPITALIZACIÓN FINAL ---
    use_spanish = prefer_latam or xml_has_spanish_title

    if tmdb_data or tvmaze_data:
        # ------------------------------------------------------------------
        # CORRECCIÓN 17: el título de TMDB/TVMaze es el NOMBRE APROBADO y se
        # respeta TAL CUAL salvo que esté roto (todo mayúsculas o todo
        # minúsculas). Antes, smart_title_case re-casaba el título completo
        # y deformaba nombres oficiales: 'E.T. El extraterrestre' salía en
        # la guía como 'E.T. el Extraterrestre' (minor words a minúscula
        # aunque estuvieran bien puestos). Las entradas vandalizadas en
        # mayúsculas ya no pueden ganar el match (CORRECCIÓN 2), de modo
        # que no hace falta "arreglar" el casing de los títulos legítimos.
        # ------------------------------------------------------------------
        if final_title and (final_title.isupper() or final_title.islower()):
            final_title = smart_title_case(final_title, use_spanish=use_spanish,
                                           force_all=True, clean_spacing=False)
    else:
        # Título original: limpiar espacios y capitalizar completamente
        final_title = smart_title_case(final_title, use_spanish=use_spanish, force_all=True, clean_spacing=True)

    final_title = apply_title_case_overrides(final_title)

    # ------------------------------------------------------------------
    # CORRECCIÓN 20 (C20-1): pase quirúrgico literario sobre el título FINAL,
    # sea de TMDB/TVMaze (respetado por CORRECCIÓN 17) o del fuente. Corrige
    # SOLO conectores cortos objetivamente mal casados ('... De Tus ...' ->
    # '... de Tus ...') con todas las protecciones (ver fix_literary_casing).
    # ------------------------------------------------------------------
    final_title = fix_literary_casing(final_title, use_spanish=use_spanish)

    # ------------------------------------------------------------------
    # CORRECCIÓN 11: metadatos del registro canónico transversal.
    # base = título mostrado SIN sufijo S/E ni marcador NEW;
    # alias_norms = formas normalizadas bajo las que se conoce la obra
    # matcheada (título original, localizado, canónico y nombre TVMaze).
    # ------------------------------------------------------------------
    meta = {
        "match_key": None,
        "base": final_title,
        "base_norm": normalize_text(final_title),
        "se_display": None,
        "bucket": "latam" if prefer_latam else "eng",
        "year": final_year,
        "has_new": bool(has_new),
        "alias_norms": set(),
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
# CORRECCIÓN 11: REGISTRO CANÓNICO TRANSVERSAL
# =========================
#
# "El nombre aprobado reina": si una obra (película/serie identificada por
# su id de TMDB o TVMaze) aparece varias veces, su título mostrado debe ser
# UNO solo en todas sus entradas del mismo idioma; y si una entrada quedó
# SIN enriquecer pero su título normalizado coincide EXACTAMENTE con un
# alias conocido de una obra ya matcheada, esa entrada ADOPTA el nombre
# canónico. Repara de forma genérica (no por título):
#   - 'flapping' intra-canal: episodios alternando ES/EN (captura de
#     Warner: 'La Teoría del Big Bang' con un hueco 'The Big Bang Theory');
#   - divergencias de casing/puntuación del mismo título entre canales
#     ('Dr House' vs 'Dr. House', 'Anderson Cooper 360' vs '360°');
#   - entradas sin enriquecer conviviendo con hermanas enriquecidas.
#
# Puertas anti-falso-match (la adopción jamás es difusa):
#   A) Unificación por obra: agrupa por (bucket_idioma, match_key), donde
#      match_key ES la obra (id de TMDB/TVMaze). Mismo id = misma obra por
#      definición: unificar su título no puede inventar nada.
#   B) Adopción: SOLO si el norm del título del no-matcheado es IGUAL
#      (comparación exacta de normalize_text) a un alias del matcheado y
#      existe UN único título canónico posible en ese bucket. Si dos obras
#      distintas comparten el norm, NO se adopta (empate ambiguo = veto).
#   C) Casing: solo cambia mayúsculas/puntuación/acentos del MISMO norm
#      (la mayoría gana; empate -> orden lexicográfico; determinista).

def _update_only_title_text(elem, new_title):
    """Reescribe el texto del <title> conservando sus atributos (lang)."""
    for t in elem.findall("title"):
        t.text = new_title
        return True
    return False


def apply_canonical_registry(pairs):
    """Aplica el registro canónico a [(elem, meta), ...].
    Devuelve (lista_final_sin_duplicados_post_unificacion, stats)."""
    metas = [m for _, m in pairs]

    # --- 1) título canónico por obra (mayoría; empate -> lexicográfico) ---
    counts = defaultdict(Counter)
    for m in metas:
        if m.get("match_key"):
            counts[(m["bucket"], m["match_key"])][m["base"]] += 1
    canon = {
        k: sorted(c.items(), key=lambda x: (-x[1], x[0]))[0][0]
        for k, c in counts.items()
    }

    # --- 2) índice de alias: norm -> bucket -> {título canónico: apariciones}
    #     (se indexa el título CANÓNICO, no el de la fila, para que la
    #      adopción apunte siempre al nombre aprobado de la obra) ---
    alias_index = defaultdict(lambda: defaultdict(Counter))
    for m in metas:
        if m.get("match_key"):
            canonical_display = canon[(m["bucket"], m["match_key"])]
            for an in m.get("alias_norms") or ():
                if an:
                    alias_index[an][m["bucket"]][canonical_display] += 1

    # --- 3) adopción para no-matcheados (alias exacto + canónico único) ---
    adopt = {}
    for i, m in enumerate(metas):
        if m.get("match_key") or not m.get("base_norm"):
            continue
        ctr = alias_index.get(m["base_norm"], {}).get(m["bucket"])
        if not ctr:
            continue
        distinct = set(ctr)
        if len(distinct) == 1:
            adopt[i] = next(iter(distinct))

    # ------------------------------------------------------------------
    # --- 4) CORRECCIÓN 21: UNA FORMA GLOBAL POR LITERAL (norm) --------
    # La misma literal (mismo normalize_text) debe verse IGUAL en TODA la
    # guía: 'Casados con Hijos' y 'Casados con hijos', 'La Momia' y
    # 'La momia', 'Sportscenter' y 'SportsCenter' no pueden coexistir.
    # El paso 4 anterior solo armonizaba los SIN match entre sí, por lo que
    # obras matcheadas distintas (o match vs no-match) con la misma literal
    # seguían divergiendo entre canales: exactamente la clase de error (d)
    # de la sesión (consistencia cross-canal).
    #
    # Seguridad anti-falso-match (no cambia NADA respecto a identificar
    # obras): el grupo ES el norm. Dos formas solo comparten grupo si sus
    # PALABRAS son idénticas tras normalizar; el ganador únicamente cambia
    # mayúsculas/acentos/puntuación de esa misma literal. Jamás sustituye
    # palabras ni fusiona obras: los match_key siguen separando las obras.
    #
    # Elección del ganador (determinista):
    #   1. Formas APROBADAS (canon de obra o adopción) tienen prioridad
    #      sobre las formas crudas del fuente ("el nombre aprobado reina").
    #   2. Entre candidatas: mayoría de apariciones.
    #   3. Empate exacto: orden lexicográfico.
    # ------------------------------------------------------------------
    eff_base = {}                      # idx -> base efectiva tras pasos 1-3
    form_total = defaultdict(Counter)  # norm -> form -> apariciones
    form_approved = defaultdict(set)   # norm -> formas aprobadas (canon/adopción)
    for i, m in enumerate(metas):
        if m.get("match_key"):
            eff = canon.get((m["bucket"], m["match_key"]))
        elif i in adopt:
            eff = adopt[i]
        else:
            eff = None
        if not eff:
            eff = m.get("base") or ""
        eff_base[i] = eff
        n = normalize_text(eff)
        if not n:
            continue
        form_total[n][eff] += 1
        if m.get("match_key") or i in adopt:
            form_approved[n].add(eff)
    form_target = {}
    for n, ctr in form_total.items():
        if len(ctr) <= 1:
            continue
        approved_here = {f for f in ctr if f in form_approved.get(n, ())}
        pool = approved_here or set(ctr)
        form_target[n] = sorted(pool, key=lambda f: (-ctr[f], f))[0]

    # --- 5) aplicar reescrituras ---
    stats = Counter()
    for i, (elem, m) in enumerate(pairs):
        if m.get("match_key"):
            t123 = canon.get((m["bucket"], m["match_key"]))
        elif i in adopt:
            t123 = adopt[i]
        else:
            t123 = None
        # CORRECCIÓN 21: la forma global del norm tiene la última palabra
        # sobre el resultado de los pasos 1-3 (solo cambia la FORMA).
        target = t123
        eff = t123 or eff_base.get(i) or m.get("base")
        winner = form_target.get(normalize_text(eff)) if eff else None
        if winner and winner != eff:
            target = winner
        if target and target != m["base"]:
            if winner and winner != t123:
                stats["forma_unificada"] += 1
            elif m.get("match_key"):
                stats["unificados_por_obra"] += 1
            elif i in adopt:
                stats["adopciones_sin_match"] += 1
            else:
                stats["casing_unificado"] += 1
            suffix = f" | {m['se_display']}" if m.get("se_display") else ""
            marker = NEW_DISPLAY_MARKER if m.get("has_new") else ""
            _update_only_title_text(elem, f"{target}{suffix}{marker}".strip())
            m["base"] = target
            m["base_norm"] = normalize_text(target)

    # --- 6) re-deduplicación con los títulos ya unificados: dos entradas
    #        de la misma SEÑAL+horario que antes diferían por nombre y que
    #        ahora comparten el canónico no deben duplicarse. CORRECCIÓN 19:
    #        el contexto es la identidad de señal (canal+región), nunca el
    #        canal de otra región. ---
    final_pairs = []
    seen = defaultdict(list)
    for elem, m in pairs:
        sig = channel_signal_key(elem.get("channel") or "")
        start = elem.get("start", "")
        stop = elem.get("stop", "")
        title = ""
        for t in elem.findall("title"):
            title = (t.text or "").strip()
            break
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
    # CORRECCIÓN 20: última red de seguridad contra marcas invisibles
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
        # ------------------------------------------------------------------
        # CORRECCIÓN 20 (C20-8 + C20-2): los sub-títulos de TMDB/TVMaze en
        # canales NO latam no pasaban por smart_title_case y llegaban rotos
        # ('i went to prison at 15...', 'el Retrato' con marcas FSI invisibles).
        # Línea base para todos + pase quirúrgico de conectores (idempotente
        # con la rama latam, que ya casingó con smart_title_case).
        # ------------------------------------------------------------------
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
    """Intenta convertir un string XMLTV (formato YYYYMMDDHHMMSS) a datetime.
       Retorna (datetime, None) si éxito, o (None, fallback_string) si falla."""
    if not ts_str:
        return None, ts_str
    # Extraer los primeros 14 dígitos
    m = re.match(r"^(\d{14})", ts_str)
    if not m:
        return None, ts_str
    try:
        dt = datetime.strptime(m.group(1), "%Y%m%d%H%M%S")
        return dt, None
    except ValueError:
        return None, ts_str

def is_duplicate_programme(channel_id, start_str, stop_str, title, written_by_channel):
    """
    Determina si un programa ya existe para el mismo canal considerando:
    - Título muy similar (normalize_text exacto o overlap_score >= 0.95)
    - Solapamiento temporal >= 80% del programa más corto.
    Si no se puede calcular solapamiento (fechas inválidas), se cae a comparación exacta de start/stop strings.
    """
    stored_list = written_by_channel.get(channel_id)
    if not stored_list:
        return False

    # Normalizar título del nuevo programa una sola vez
    new_norm = normalize_text(title)

    # Parsear fechas del nuevo programa
    new_start_dt, new_start_fallback = parse_datetime_from_xmltv(start_str)
    new_stop_dt, new_stop_fallback = parse_datetime_from_xmltv(stop_str)
    new_has_dt = (new_start_dt is not None and new_stop_dt is not None)

    for stored in stored_list:
        stored_start_dt, stored_stop_dt, stored_raw_title, stored_norm_title, stored_start_str, stored_stop_str = stored

        # 1. Comparación de títulos
        if new_norm == stored_norm_title:
            # títulos exactamente iguales (normalizados)
            pass  # continuar a verificación temporal
        else:
            # Calcular overlap_score
            if overlap_score(title, stored_raw_title) < 0.95:
                continue  # no es duplicado por título

        # 2. Verificación temporal
        if new_has_dt and stored_start_dt is not None and stored_stop_dt is not None:
            # Calcular solapamiento real
            overlap_start = max(new_start_dt, stored_start_dt)
            overlap_end = min(new_stop_dt, stored_stop_dt)
            if overlap_end > overlap_start:
                overlap_duration = (overlap_end - overlap_start).total_seconds()
                dur1 = (new_stop_dt - new_start_dt).total_seconds()
                dur2 = (stored_stop_dt - stored_start_dt).total_seconds()
                min_duration = min(dur1, dur2)
                if min_duration > 0:
                    overlap_ratio = overlap_duration / min_duration
                    if overlap_ratio >= 0.80:
                        return True
                    else:
                        continue  # no hay suficiente solapamiento
                else:
                    # duración cero, considerar duplicado solo si títulos iguales y fechas iguales?
                    # En este caso, si títulos iguales y fechas iguales, es duplicado.
                    # CORRECCIÓN 20: se comparaban variables inexistentes
                    # (new_start_str/new_stop_str); se usan los strings crudos.
                    if new_norm == stored_norm_title and start_str == stored_start_str and stop_str == stored_stop_str:
                        return True
                    continue
            else:
                # sin solapamiento, no es duplicado
                continue
        else:
            # Fallback: comparación exacta de strings de start/stop
            # CORRECCIÓN 20 (bug latente): aquí se usaban las variables
            # inexistentes new_start_str/new_stop_str -> NameError. Bastaba
            # con que UN programa previo de la misma señal tuviera fechas
            # irparseables (quedaba registrado con dt=None) para que el
            # siguiente programa con fechas válidas crasheara, y el
            # try/except de la fuente descartara el RESTO del feed.
            if start_str == stored_start_str and stop_str == stored_stop_str:
                return True
            continue

    return False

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
    print("Iniciando script enriquecido v3.1...", flush=True)
    if not TMDB_API_KEY:
        # CORRECCIÓN 17: antes el enriquecimiento TMDB se saltaba EN
        # SILENCIO total si la key no estaba en el entorno; una corrida
        # sin enriquecer podía confundirse con 'no hubo matches'.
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
    # CORRECCIÓN 19: matching por IDENTIDAD DE SEÑAL (país, red,
    # calificador). Unifica las escrituras de una misma señal ('ESPN.gt'
    # == 'gt#espn') para que nunca pueda listarse dos veces, y para que
    # ninguna señal solicitada quede muerta por asimetría de escritura.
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

    # NUEVO: estructura por canal para deduplicación
    written_programmes_by_channel = defaultdict(list)  # canal -> lista de tuplas (start_dt, stop_dt, raw_title, norm_title, start_str, stop_str)
    written_channels = set()

    # ------------------------------------------------------------------
    # CORRECCIÓN 11: los programas se BUFERIZAN (no se escriben en
    # streaming) para poder aplicar el registro canónico transversal
    # antes de serializar la guía: el nombre aprobado de una obra debe
    # reinar en todas sus entradas (mismo canal y demás canales del
    # mismo idioma). Con ~15-30k programas el costo en memoria es
    # trivial (decenas de MB).
    # ------------------------------------------------------------------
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
                        # CORRECCIÓN 19: la guardia y el bloqueo son POR SEÑAL;
                        # el ID de salida sigue siendo el canónico de siempre.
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
                        # CORRECCIÓN 19: matching por señal (no por string
                        # canónico): una misma señal con dos escrituras deja
                        # de poder colar dos parrillas del mismo canal.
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
                            apply_channel_offset(elem)
                            cloned = clone_element(elem)
                            cloned.set("channel", canonical_ch_id)

                            # --- DEDUPLICACIÓN (CORRECCIÓN 19: el contexto es
                            # la SEÑAL: los duplicados solo se comparan DENTRO
                            # de la misma señal regional; las demás regiones
                            # jamás se fusionan ni se alteran) ---
                            # Parsear fechas y almacenar en la estructura
                            start_dt, _ = parse_datetime_from_xmltv(start)
                            stop_dt, _ = parse_datetime_from_xmltv(stop)

                            # Verificar duplicado
                            if not is_duplicate_programme(sig_key, start, stop, new_title, written_programmes_by_channel):
                                # No duplicado: almacenar y bufalizar
                                new_norm = normalize_text(new_title)
                                written_programmes_by_channel[sig_key].append(
                                    (start_dt, stop_dt, new_title, new_norm, start, stop)
                                )
                                buffered_programmes.append((cloned, prog_meta))
                            # else: duplicado, se omite
                        root.remove(elem)
                del context
                print(f"Fuente terminada: {url.split('/')[-1]}", flush=True)
            except Exception as e:
                print(f"Error en fuente {url}: {e}", flush=True)
            finally:
                if os.path.exists(TEMP_INPUT):
                    os.remove(TEMP_INPUT)
                # ----------------------------------------------------------
                # CORRECCIÓN 16: punto de control del caché POR FUENTE. Antes
                # el caché solo se guardaba al final de TODAS las fuentes: un
                # fallo a mitad de corrida perdía horas de llamadas a la API
                # (se experimentó en vivo: 1.5h de decisiones de TMDB/TVMaze
                # pendientes de un solo save_cache final). Guardar tras cada
                # fuente cuesta ~1-2s y acota la pérdida al bloque actual.
                # ----------------------------------------------------------
                save_cache()
    finally:
        # Último punto de control (si algo falló dentro del bucle igualmente
        # se conserva lo aprendido hasta el último save_cache por fuente).
        save_cache()

    # ------------------------------------------------------------------
    # CORRECCIÓN 11 (fase 2): registro canónico transversal + re-dedup.
    # ------------------------------------------------------------------
    final_pairs, reg_stats = apply_canonical_registry(buffered_programmes)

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
    # CORRECCIÓN 17: resumen de peticiones TMDB de la corrida. Los 404 ya
    # no son ruido: cada uno queda cacheado como negativo y NO se repite
    # en las próximas corridas. Si el cortacircuitos saltó, se ve aquí.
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
