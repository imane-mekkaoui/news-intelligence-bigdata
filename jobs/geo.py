"""Pays du média : champ NewsData s'il existe, sinon extension du lien."""

from urllib.parse import urlsplit

UNKNOWN_COUNTRY = "non disponible"

_ISO_COUNTRY = {
    "us": "united states of america",
    "gb": "united kingdom",
    "uk": "united kingdom",
    "de": "germany",
    "fr": "france",
    "it": "italy",
    "pl": "poland",
    "hu": "hungary",
    "nl": "netherlands",
    "gr": "greece",
    "rs": "serbia",
    "at": "austria",
    "ch": "switzerland",
    "ro": "romania",
    "pe": "peru",
    "be": "belgium",
    "se": "sweden",
    "ru": "russia",
    "ie": "ireland",
    "jp": "japan",
    "au": "australia",
    "kr": "south korea",
    "tr": "turkey",
    "tw": "taiwan",
    "mx": "mexico",
    "es": "spain",
    "pt": "portugal",
    "br": "brazil",
    "in": "india",
    "ca": "canada",
    "za": "south africa",
    "nz": "new zealand",
    "sg": "singapore",
    "ae": "united arab emirates",
    "id": "indonesia",
    "th": "thailand",
    "vn": "vietnam",
    "ph": "philippines",
    "my": "malaysia",
    "ar": "argentina",
    "cl": "chile",
    "co": "colombia",
    "cz": "czech republic",
    "sk": "slovakia",
    "fi": "finland",
    "no": "norway",
    "dk": "denmark",
    "ua": "ukraine",
    "il": "israel",
    "eg": "egypt",
    "ng": "nigeria",
    "pk": "pakistan",
    "bd": "bangladesh",
    "cn": "china",
    "hk": "hong kong",
}

# Extensions nationales les plus fréquentes dans les archives 2021.
_CCTLD = {
    "de": "germany",
    "fr": "france",
    "it": "italy",
    "pl": "poland",
    "hu": "hungary",
    "nl": "netherlands",
    "gr": "greece",
    "rs": "serbia",
    "at": "austria",
    "ch": "switzerland",
    "ro": "romania",
    "pe": "peru",
    "be": "belgium",
    "se": "sweden",
    "ru": "russia",
    "ie": "ireland",
    "jp": "japan",
    "uk": "united kingdom",
    "au": "australia",
    "kr": "south korea",
    "tr": "turkey",
    "tw": "taiwan",
    "mx": "mexico",
    "es": "spain",
    "pt": "portugal",
    "br": "brazil",
    "in": "india",
    "ca": "canada",
    "za": "south africa",
    "nz": "new zealand",
    "sg": "singapore",
    "ae": "united arab emirates",
    "id": "indonesia",
    "th": "thailand",
    "vn": "vietnam",
    "ph": "philippines",
    "my": "malaysia",
    "ar": "argentina",
    "cl": "chile",
    "co": "colombia",
    "cz": "czech republic",
    "sk": "slovakia",
    "fi": "finland",
    "no": "norway",
    "dk": "denmark",
    "ua": "ukraine",
    "il": "israel",
    "eg": "egypt",
    "ng": "nigeria",
    "pk": "pakistan",
    "bd": "bangladesh",
    "cn": "china",
    "hk": "hong kong",
}

_SECOND_LEVEL = {
    "co.uk": "united kingdom",
    "org.uk": "united kingdom",
    "ac.uk": "united kingdom",
    "com.au": "australia",
    "net.au": "australia",
    "com.tw": "taiwan",
    "com.mx": "mexico",
    "co.kr": "south korea",
    "com.tr": "turkey",
    "com.br": "brazil",
    "co.za": "south africa",
    "com.ar": "argentina",
    "com.sg": "singapore",
    "co.th": "thailand",
    "co.id": "indonesia",
    "com.ph": "philippines",
    "com.my": "malaysia",
    "co.nz": "new zealand",
    "com.hk": "hong kong",
    "co.in": "india",
    "com.ng": "nigeria",
}


def normalize_country(value) -> str:
    if value is None:
        return ""
    text = str(value).strip().lower()
    if not text or text in {"nan", "none", "null", UNKNOWN_COUNTRY}:
        return ""
    first = text.split(",")[0].strip()
    if first in {"world", "international", "unknown"}:
        return ""
    aliases = {
        "us": "united states of america",
        "usa": "united states of america",
        "united states": "united states of america",
        "gb": "united kingdom",
        "uk": "united kingdom",
    }
    if first in aliases:
        return aliases[first]
    if len(first) == 2 and first in _ISO_COUNTRY:
        return _ISO_COUNTRY[first]
    return first


def country_from_link(link) -> str:
    host = (urlsplit(str(link or "")).hostname or "").lower().strip(".")
    if not host or "." not in host:
        return ""
    parts = host.split(".")
    if len(parts) >= 3:
        second = ".".join(parts[-2:])
        if second in _SECOND_LEVEL:
            return _SECOND_LEVEL[second]
    return _CCTLD.get(parts[-1], "")


_SOURCE_COUNTRY = {
    "bfmtv": "france",
    "lequipe": "france",
    "lemonde": "france",
    "lefigaro": "france",
    "finanzen": "germany",
    "spiegel": "germany",
    "detik": "indonesia",
    "ettoday": "taiwan",
    "infobae": "argentina",
    "timesofindia": "india",
    "toi": "india",
    "hindustantimes": "india",
    "ndtv": "india",
    "bbc": "united kingdom",
    "theguardian": "united kingdom",
    "dailymail": "united kingdom",
    "cnn": "united states of america",
    "nytimes": "united states of america",
    "washingtonpost": "united states of america",
    "espn": "united states of america",
}


def country_from_source(source_name) -> str:
    key = str(source_name or "").strip().lower().replace(" ", "").replace("_", "").replace("-", "")
    return _SOURCE_COUNTRY.get(key, "")


def resolve_country(country=None, link=None, source_url=None, source_name=None) -> str:
    for candidate in (country,):
        normalized = normalize_country(candidate)
        if normalized:
            return normalized
    for candidate in (source_url, link):
        inferred = country_from_link(candidate)
        if inferred:
            return inferred
    inferred = country_from_source(source_name)
    if inferred:
        return inferred
    return UNKNOWN_COUNTRY


def fill_source_countries(source_names, countries) -> list:
    """Si un média a déjà un pays connu, le réutilise pour ses autres articles."""
    known = {}
    for name, country in zip(source_names, countries):
        source = str(name or "").strip()
        value = str(country or "").strip()
        if not source or not value or value == UNKNOWN_COUNTRY:
            continue
        known.setdefault(source, {})
        known[source][value] = known[source].get(value, 0) + 1
    majority = {
        source: sorted(counts.items(), key=lambda item: (-item[1], item[0]))[0][0]
        for source, counts in known.items()
    }
    filled = []
    for name, country in zip(source_names, countries):
        value = str(country or "").strip() or UNKNOWN_COUNTRY
        if value != UNKNOWN_COUNTRY:
            filled.append(value)
            continue
        filled.append(majority.get(str(name or "").strip(), UNKNOWN_COUNTRY))
    return filled


def normalize_language(value) -> str:
    if value is None:
        return "unknown"
    text = str(value).strip().lower()
    if not text or text in {"nan", "none", "null"}:
        return "unknown"
    return text
