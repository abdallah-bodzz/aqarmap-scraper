# Field mapping

What v7 writes to the `listings` table. Everything comes from results pages: the embedded JSON (`payload`), the HTML card (`card`), or a value computed here (`derived`, `crawl`, `validate`). Detail pages are never requested.

Column keys below are the database column names. Export headers are in the second column.

## Identity

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `id` | ID | int64 | payload / card link | Aqarmap listing id (primary key) | never null |
| `url` | URL | string | card link, else payload slug | Canonical listing URL | never null |
| `title` | Title | string | payload, card fallback | Raw seller-entered title; never used to derive the type | no data |
| `reference_number` | Reference no. | string | payload reference_number | Advertiser's own reference number | not provided |
| `section_slug` | Section | string | payload section.slug, else URL | for-rent \| for-sale | no data |
| `status` | Status code | int64 | payload status | Numeric listing status (the mapping is not published) | no data |
| `status_label` | Status label | string | payload status_label | i18n key such as label.status.live; stored raw | no data |
| `category` | Category | string | payload category | Raw site category code, meaning unconfirmed | no data |
| `parse_source` | Parsed from | string | crawl | payload \| card (page fell back to cards) | never null |

## Price

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `price_monthly` | Price (EGP/month) | float64 | payload payment_plans (30 d), else price + period | Monthly price. The 30-day plan when the payload has one; otherwise the listed price normalised (day x30, week x52/12, year /12; see Flags) | no price, call-for-price or unknown period |
| `price_amount` | Listed price | float64 | payload price, card fallback | Headline price in its own period | no price / call for price |
| `price_period` | Price period | string | card <data> text, else the matching payment plan | month \| day \| week \| year | period not shown and no plan matches |
| `daily_rate` | Daily rate (EGP) | float64 | payload payment_plans (1 d), else card | Explicit per-day price of the listing | no per-day price shown |
| `price_per_sqm` | Price per m² | float64 | derived | price_monthly / area_sqm | either input is null |
| `price_per_meter` | Price per meter (site) | float64 | payload price_per_meter | The site's own price-per-meter value (not the same as Price per m²) | no data |
| `payment_method_label` | Payment method | string | payload payment_method_label | Raw i18n label key | no data |
| `payment_plans_json` | Payment plans | string | payload payment_plans | JSON list of every plan: duration (days), price, deposit, down payment... | no plans / call for price |

## Property

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `property_type` | Type | string | payload type slug, else the site's type label | Canonical property type | neither the slug nor the site's type label is a known type (see Flags) |
| `property_type_raw` | Type (raw slug) | string | payload | Slug exactly as the site sent it | no data |
| `area_sqm` | Area (m²) | float64 | payload area, card fallback | Area in square metres | no data |
| `beds` | Beds | int64 | payload attributes.rooms | Bedrooms, residential types only | non-residential type, unknown type or no data |
| `baths` | Baths | int64 | payload attributes.baths | Bathrooms, residential types only | non-residential type, unknown type or no data |
| `beds_raw` | Beds (raw) | string | payload | Rooms value for every type | no data |
| `baths_raw` | Baths (raw) | string | payload | Baths value for every type | no data |
| `floor` | Floor | string | payload attributes.floor | Floor as entered | no data |
| `finish_type` | Finish type | string | payload attributes.finishType | Raw enum string, e.g. SUPER_LUX | no data |
| `year_built` | Year built | string | payload | Year built | empty in the payload |
| `view_code` | View code | int64 | payload property_view | Numeric view code; no mapping is assumed | no data |
| `property_view_label` | View label | string | payload property_view_label | Raw i18n label key, e.g. label.property_view.main_street | no data |
| `furnished` | Furnished | string | payload flag or furnished-* type | yes / no | usually empty: results pages rarely say |
| `amenities_codes` | Amenities (unit) | string | payload amenities | JSON list of the amenity codes this unit actually has | none listed |
| `property_type_amenities_json` | Amenities allowed for type | string | payload property_type.amenities | JSON list of every amenity the TYPE allows. Context only, never a union with the unit's amenities | no data |
| `description_en` | Description (EN) | string | payload description | English description (often a template sentence) | no data |

## Location

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `governorate` | Governorate | string | payload location path segment 1, card URL fallback | The site's top-level region. 'Cairo' is Greater Cairo and includes Giza | no location data |
| `district` | District | string | payload location path, card fallback | District name | listing sits at governorate level, or directly under a compounds group |
| `area_name` | Area / compound | string | payload location path, card fallback | Most specific location name | listing sits at district or governorate level |
| `district_id` | District ID | int64 | payload location.parent | Location id of the district | parent is a group such as 'Compounds in X' |
| `area_id` | Area ID | int64 | payload location.id | Location id of the area | listing sits at district level |
| `address` | Address | string | payload address | Street address as written, comma separated | no data |
| `lat` | Lat | float64 | payload lat / center_lat | Latitude within 22..32; blank in exports when many listings share the point | usually empty: results pages rarely carry coordinates |
| `lng` | Lng | float64 | payload lng / center_lng | Longitude, same rules as Lat | no coordinates or centroid |

## Advertiser

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `advertiser_id` | Advertiser ID | int64 | payload user.id | Aqarmap user id of the advertiser | no data (never means owner) |
| `advertiser_name` | Advertiser | string | payload user.fullName / full_name, card logo fallback | Advertiser display name | no data (never means owner) |
| `has_paid_logo` | Paid logo | int64 | payload user.has_active_logo_service | 1 if the agency pays for the card logo | no data |
| `seller_type` | Seller type code | int64 | payload user.user_type | Numeric seller code (1 = agency, inferred; no mapping is published) | no data |
| `seller_active_listings` | Seller active listings | int64 | payload user.activeListingsCount | Seller's listing counter. The page's other counter (topSellerData) has different semantics and is not stored | no data |
| `seller_score` | Seller score | float64 | payload user.score | Seller score, not the listing's | no score |
| `seller_logo_url` | Seller logo | string | payload user.logo.thumbnails.large | Logo image URL | no logo |
| `seller_photo_url` | Seller photo | string | payload user.personal_photo.thumbnails.large | Personal photo URL | no photo |
| `accepts_messages` | Accepts messages | int64 | payload accepts_messages | 1 / 0 | no data |
| `has_whatsapp` | Has WhatsApp | int64 | payload has_whatsapp | 1 / 0. The number itself is never stored | no data |

## Promotion

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `featured_type` | Featured type | string | payload featuredType | Promotion flag, e.g. sponsored | not promoted |
| `is_featured` | Is featured | int64 | payload is_featured | 1 / 0 | no data |
| `was_featured` | Was featured | int64 | payload was_featured | 1 / 0 | no data |
| `is_hold` | On hold | int64 | payload is_hold | 1 / 0 | no data |

## Media

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `photo_count` | Photos | int64 | payload photosCount, card / photos list fallback | Number of photos | no data |
| `photos` | Photo URLs | string | payload previewDetails.largePhotos | JSON list of large photo URLs | no data |
| `video_url` | Video | string | payload video_url | Video URL | no video |
| `brochure` | Brochure | string | payload brochure | Brochure URL | no brochure |

## Dates

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `updated_at` | Updated at | string | payload updated_at | Last update, ISO with offset. Not the posting date | no data |
| `posted_date` | Posted | string | payload, if present | Posting date. Never filled from updated_at | usually empty: results pages do not carry it |

## Translations / SEO

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `translations_ar_title` | Title (AR) | string | payload translations[ar].title | Arabic title | no Arabic translation |
| `translations_ar_description` | Description (AR) | string | payload translations[ar].description | Arabic description; often the fuller one | no Arabic translation |
| `translations_ar_address` | Address (AR) | string | payload translations[ar].address | Arabic address | no Arabic translation |
| `meta_title` | Meta title | string | payload meta_title | SEO title | not set |
| `meta_description` | Meta description | string | payload meta_description | SEO description | not set |

## Crawl / flags

| Column | Export header | Type | Source | Meaning | Empty means |
|---|---|---|---|---|---|
| `first_seen` | First seen | string | crawl | UTC time of first sighting | never null |
| `last_seen` | Last seen | string | crawl | UTC time of latest sighting | never null |
| `active` | Active | bool | crawl | False after delisting rules or a confirmed 404/410 | never null |
| `flags` | Flags | string | validate | Semicolon-separated data-quality flags | empty = no flags |

## Stored but not exported

Kept in the database for `reparse`, cycle bookkeeping and delisting.

`slug`, `property_type_title`, `is_call_request`, `currency`, `area_parent_id`, `location_slug`, `location`, `in_compound`, `district_url`, `area_url`, `card_advertiser`, `badges`, `image_url`, `payment_method`, `payment_duration`, `has_map`, `card_text`, `card_html`, `raw_json`, `source`, `page`, `first_seen_run`, `last_seen_run`, `missed_runs`, `delisted_run`.

## Legacy columns

**Not written by v7; data preserved if present.** A database that started on v4 or earlier keeps these columns. v7 does not create, update or export them. Query them with SQL if you need them. `reparse` leaves rows holding v4 detail-page data untouched.

`url_slug`, `detail_status`, `detail_fetched_at`, `detail_full_title`, `detail_posted_date`, `detail_updated_date`, `detail_area_sqm`, `detail_beds`, `detail_baths`, `detail_floor`, `detail_view`, `detail_year_built`, `detail_finishing`, `detail_furnished`, `detail_seller_type`, `detail_payment`, `detail_lat`, `detail_lng`, `detail_attrs_json`, `detail_text`, `detail_reference`, `detail_property_type`, `detail_reception`, `date_posted_iso`, `availability`, `country`, `amenities_jsonld`, `images_jsonld`, `category_ld`, `property_type_ld`, `breadcrumb_path`, `payload_kind`, `raw_aux_json`.
