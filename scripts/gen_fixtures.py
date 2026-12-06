"""Generate the HTML fixture used by the tests.

Writes results_page_1.html (two cards and the matching initialListings payload), by default into tests/fixtures/.
The file is synthetic. It is not captured from the live site; `probe` against the live site is the real check.

Usage:
    python scripts/gen_fixtures.py [output_dir]
"""
import json
import sys
from pathlib import Path

LID = 7416775
SLUG = "for-rent-alexandria-el-mandara-alex-el-mandara-bahri-sidi-kamal-st"
IMG = "https://img-1.aqarmap.com.eg/slider-photo-watermarked-logo-large/2309/64f42fb007a19559357053"
MASK = "+20115399xxxx"


def results_page() -> str:
    def card(lid, title, price, area, beds, baths):
        return f"""<article class="listing-card" aria-labelledby="listing-{lid}-title">
<a href="/en/listing/{lid}-for-rent-x/"><h2 id="listing-{lid}-title">{title}</h2></a>
<data value="{price}">EGP {price:,} /month</data>
<ul><li><i class="size-icon"></i><span>{area}</span></li><li><i class="bedroom-icon"></i><span>{beds}</span></li>
<li><i class="bathroom-icon"></i><span>{baths}</span></li></ul>
<a href="/en/for-rent/property-type/alexandria/el-mandara/">El Mandara</a>
<a href="/en/for-rent/property-type/alexandria/el-mandara-bahri/">El Mandara Bahri</a></article>"""

    def payload(lid, slug, title, price, area, extra=None):
        d = {
            "id": lid, "slug": slug, "title": title, "price": price, "area": area,
            "location": {"id": 3011, "slug": "el-mandara-bahri",
                         "title_full_path": "Alexandria / El Mandara / El Mandara Bahri", "parent": {"id": 3000}},
            "previewDetails": {"propertyTypeSlug": "apartment", "propertyTypeTitle": "Apartment",
                               "updatedAt": "2026-11-16T10:00:00+02:00",
                               "largePhotos": [{"src": f"{IMG}-L{lid}.png"}],
                               "paymentMethodLabel": "label.payment_method.from_owner_cash"},
            "attributes": {"rooms": "3", "baths": "2", "floor": "12", "finishType": "SUPER_LUX"},
            "user": {"id": 1819928, "fullName": "Ahmed Zain", "has_active_logo_service": True,
                     "phones": [{"number": MASK}]},
            "photosCount": 9, "isCallRequest": False, "featuredType": None, "category": 5, "payment_method": 1,
        }
        d.update(extra or {})
        return d

    first = payload(LID, SLUG, "For rent - Apartment 140 M² Super lux", 20000, 140, {
        "payment_plans": [{"duration": 30, "price": 20000}, {"duration": 1, "price": 800}],
        "amenities": ["SECURITY", "ELEVATOR"], "center_lat": 31.2765, "center_lng": 30.0065,
        "is_featured": False, "reference_number": "123",
        "translations": [{"locale": "ar", "title": "شقة مفروشة", "description": "وصف", "address": "عنوان"}],
    })
    second = payload(7298779, "for-rent-other-1", "Other 1", 9000, 90)
    stream = "9:" + json.dumps({"initialListings": [first, second], "initialQuery": "section=for-rent"},
                               ensure_ascii=False, separators=(",", ":")) + "\n"
    return f"""<!DOCTYPE html><html><head><title>Results</title></head><body><h1>12 Properties for rent</h1>
{card(LID, "For rent - Apartment 140 M² Super lux", 20000, 140, 3, 2)}{card(7298779, "Other 1", 9000, 90, 3, 2)}
<script>self.__next_f.push([1,{json.dumps(stream)}])</script></body></html>"""


def main() -> None:
    default = Path(__file__).resolve().parent.parent / "tests" / "fixtures"
    out = Path(sys.argv[1]) if len(sys.argv) > 1 else default
    out.mkdir(parents=True, exist_ok=True)
    (out / "results_page_1.html").write_text(results_page(), encoding="utf-8")
    print(f"wrote 1 fixture to {out}")


if __name__ == "__main__":
    main()
