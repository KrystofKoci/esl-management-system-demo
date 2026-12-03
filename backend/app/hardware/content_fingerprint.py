"""
8A-2B-5: normalizovaný otisk OBSAHU displeje.

    kanonický render (render_service, PNG)  ->  content_fingerprint()  ->  desired_fingerprint
                                            ->  adapter.encode()       ->  wire/vendor bajty

Otisk popisuje, CO má displej zobrazovat — ne cenu, job, request, čas ani řádek v DB. Počítá se
z dekódovaných PIXELŮ kanonického renderu (režim RGB + rozměry + surová data), ne z bajtů PNG:
stejný obraz zakódovaný jinou verzí Pillow/zlib (jiná komprese, jiné chunky) má stejný otisk, takže
upgrade knihovny ani rozdílné image backendu a workeru nevyrobí falešný DRIFT. Wire formát výrobce
(`EncodedPayload`) do otisku nevstupuje — jádro synchronizace na něm nesmí záviset.

Adaptér, který umí přečíst skutečně zobrazený obsah, vrací otisk ve STEJNÉM prostoru v
`ContentEvidence.content_fingerprint`. Checksum wire payloadu (`EncodedPayload.checksum`,
`ContentEvidence.checksum`) je jiný prostor a s `desired_fingerprint` se nikdy neporovnává.

Obsah, který nejde dekódovat jako obraz, dostane otisk surových bajtů v odděleném jmenném prostoru
— je deterministický a nikdy se nesrazí s otiskem skutečného renderu.
"""
import hashlib
import io

from PIL import Image

FINGERPRINT_SCHEME = b"esl-content/v1"


def image_fingerprint(image: Image.Image) -> str:
    """Otisk už dekódovaného rasteru — stejná hodnota, jakou `content_fingerprint` vrátí pro jeho PNG."""
    pixels = image.convert("RGB")
    digest = hashlib.sha256(FINGERPRINT_SCHEME)
    digest.update(b"\0pixels\0%dx%d\0" % pixels.size)
    digest.update(pixels.tobytes())
    return digest.hexdigest()


def content_fingerprint(image_bytes: bytes) -> str:
    """SHA-256 hex (64 znaků) normalizovaného obsahu. Čistá funkce, stabilní napříč procesy a restarty."""
    digest = hashlib.sha256(FINGERPRINT_SCHEME)
    try:
        with Image.open(io.BytesIO(image_bytes)) as image:
            pixels = image.convert("RGB")
        digest.update(b"\0pixels\0%dx%d\0" % pixels.size)
        digest.update(pixels.tobytes())
    except Exception:  # noqa: BLE001 — cokoliv, co není obraz, je neprůhledný obsah
        digest = hashlib.sha256(FINGERPRINT_SCHEME)
        digest.update(b"\0opaque\0")
        digest.update(image_bytes)
    return digest.hexdigest()
