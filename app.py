"""
Travel Go: Cloud-Based Travel Booking Platform
Single-file Flask Backend with Amazon DynamoDB, Amazon SNS, and IAM Role Support.

Modes:
  - local (Local Demo Mode): Persistent JSON storage in instance/demo_data.json
    and simulated Amazon SNS notifications (runs with zero AWS setup).
  - aws   (AWS Live Mode):   Amazon DynamoDB via Boto3 default credential chain
    (IAM Role / EC2 Instance Profile) and Amazon SNS topic publishing.
  - auto  (Default):         Uses AWS only when AWS tables/credentials are explicitly
    reachable; otherwise runs safely in Local Demo Mode.

Security:
  - Zero hardcoded AWS credentials anywhere in this codebase.
  - Environment variables are used strictly for non-secret configuration.
"""

from __future__ import annotations

import json
import logging
import os
import random
import re
import secrets
import string
import threading
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from functools import wraps
from pathlib import Path
from typing import Any

from flask import (
    Flask,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

try:
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

try:
    import boto3
    from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError

    BOTO3_AVAILABLE = True
except ImportError:  # pragma: no cover
    boto3 = None
    BotoCoreError = ClientError = NoCredentialsError = Exception
    BOTO3_AVAILABLE = False


# ==============================================================================
# CONFIGURATION & LOGGING
# ==============================================================================

BASE_DIR = Path(__file__).resolve().parent
INSTANCE_DIR = BASE_DIR / "instance"
INSTANCE_DIR.mkdir(parents=True, exist_ok=True)
LOCAL_DATA_FILE = INSTANCE_DIR / "demo_data.json"

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] TravelGo: %(message)s",
)
logger = logging.getLogger("travelgo")

APP_NAME = "Travel Go"
APP_TAGLINE = "Cloud-Based Travel Booking Platform"

TRAVELGO_MODE = os.getenv("TRAVELGO_MODE", "auto").strip().lower()
AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1")).strip()
SNS_TOPIC_ARN = os.getenv("SNS_TOPIC_ARN", "").strip()

DYNAMODB_TABLES = {
    "users": os.getenv("DYNAMODB_USERS_TABLE", "TravelGoUsers").strip(),
    "listings": os.getenv("DYNAMODB_LISTINGS_TABLE", "TravelGoListings").strip(),
    "bookings": os.getenv("DYNAMODB_BOOKINGS_TABLE", "TravelGoBookings").strip(),
    "itinerary": os.getenv("DYNAMODB_ITINERARY_TABLE", "TravelGoItinerary").strip(),
    "reviews": os.getenv("DYNAMODB_REVIEWS_TABLE", "TravelGoReviews").strip(),
    "notifications": os.getenv("DYNAMODB_NOTIFICATIONS_TABLE", "TravelGoNotifications").strip(),
}

# Promotional codes (validated server-side)
PROMO_CODES = {
    "TRAVELGO10": {
        "code": "TRAVELGO10",
        "type": "percent",
        "value": 10,
        "max_discount": 200.0,
        "min_subtotal": 100.0,
        "label": "10% off (up to $200)",
        "applies_to": ["package", "hotel", "flight"],
    },
    "WELCOME15": {
        "code": "WELCOME15",
        "type": "percent",
        "value": 15,
        "max_discount": 300.0,
        "min_subtotal": 200.0,
        "label": "15% off first getaway (up to $300)",
        "applies_to": ["package", "hotel", "flight"],
    },
    "FLYHIGH50": {
        "code": "FLYHIGH50",
        "type": "flat",
        "value": 50.0,
        "max_discount": 50.0,
        "min_subtotal": 180.0,
        "label": "$50 instant off flights & packages",
        "applies_to": ["flight", "package"],
    },
}

SERVICE_TAX_RATE = 0.08  # 8% taxes & cloud booking protection fee

CABIN_MULTIPLIERS = {
    "package": {"Standard": 1.0, "Deluxe": 1.25, "Luxury": 1.55},
    "hotel": {"Classic Room": 1.0, "Ocean / View Suite": 1.35, "Penthouse Villa": 1.75},
    "flight": {"Economy": 1.0, "Premium Economy": 1.35, "Business Class": 2.1},
}

ALLOWED_BOOKING_STATUSES = {"confirmed", "pending", "completed", "cancelled"}
ALLOWED_LISTING_TYPES = {"package", "hotel", "flight"}


# ==============================================================================
# UTILITY HELPERS
# ==============================================================================


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def generate_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8].upper()}"


def generate_pnr() -> str:
    chars = string.ascii_uppercase + string.digits
    return "TG" + "".join(secrets.choice(chars) for _ in range(6))


def sanitize_text(value: Any, max_len: int = 500) -> str:
    if value is None:
        return ""
    return str(value).strip()[:max_len]


def is_valid_email(email: str) -> bool:
    return bool(re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", email or ""))


def parse_date(date_str: str) -> datetime | None:
    if not date_str:
        return None
    for fmt in ("%Y-%m-%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(date_str.strip(), fmt)
        except ValueError:
            continue
    return None


def to_decimal(obj: Any) -> Any:
    """Convert floats recursively into Decimal for Amazon DynamoDB compatibility."""
    if isinstance(obj, bool):
        return obj
    if isinstance(obj, float):
        return Decimal(str(round(obj, 2)))
    if isinstance(obj, dict):
        return {k: to_decimal(v) for k, v in obj.items() if v is not None}
    if isinstance(obj, list):
        return [to_decimal(v) for v in obj]
    return obj


def from_decimal(obj: Any) -> Any:
    """Convert DynamoDB Decimal values back to native Python int/float."""
    if isinstance(obj, Decimal):
        if obj % 1 == 0:
            return int(obj)
        return float(obj)
    if isinstance(obj, dict):
        return {k: from_decimal(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [from_decimal(v) for v in obj]
    return obj


def public_user(user: dict[str, Any] | None) -> dict[str, Any] | None:
    if not user:
        return None
    return {
        "user_id": user["user_id"],
        "name": user["name"],
        "email": user["email"],
        "phone": user.get("phone", ""),
        "role": user.get("role", "traveler"),
        "preferred_currency": user.get("preferred_currency", "USD"),
        "created_at": user.get("created_at", ""),
    }


def calculate_fare(
    listing: dict[str, Any],
    travelers: int,
    tier: str,
    check_in: str,
    check_out: str = "",
    promo_code: str = "",
) -> dict[str, Any]:
    """Server-side authoritative fare calculation with tier, nights, promo, and tax."""
    item_type = listing.get("type", "package")
    base_price = float(listing.get("price", 0))
    tier_map = CABIN_MULTIPLIERS.get(item_type, {"Standard": 1.0})
    selected_tier = tier if tier in tier_map else next(iter(tier_map.keys()))
    multiplier = tier_map[selected_tier]

    nights = 1
    if item_type == "hotel":
        dt_in = parse_date(check_in)
        dt_out = parse_date(check_out)
        if dt_in and dt_out and dt_out > dt_in:
            nights = min((dt_out - dt_in).days, 30)
        else:
            nights = max(1, int(listing.get("duration_nights", 2)))
        rooms = max(1, (travelers + 1) // 2)
        subtotal = round(base_price * multiplier * nights * rooms, 2)
        unit_label = f"{rooms} room(s) × {nights} night(s)"
    else:
        subtotal = round(base_price * multiplier * travelers, 2)
        unit_label = f"{travelers} traveler(s) × {selected_tier}"

    discount = 0.0
    applied_promo = None
    code = sanitize_text(promo_code, 30).upper()
    if code:
        promo = PROMO_CODES.get(code)
        if promo and item_type in promo["applies_to"] and subtotal >= promo["min_subtotal"]:
            if promo["type"] == "percent":
                discount = min(round(subtotal * (promo["value"] / 100.0), 2), promo["max_discount"])
            else:
                discount = min(float(promo["value"]), subtotal)
            applied_promo = {
                "code": promo["code"],
                "label": promo["label"],
                "discount": round(discount, 2),
            }

    taxable = max(subtotal - discount, 0.0)
    taxes = round(taxable * SERVICE_TAX_RATE, 2)
    total = round(taxable + taxes, 2)

    return {
        "base_price": base_price,
        "tier": selected_tier,
        "multiplier": multiplier,
        "nights": nights,
        "travelers": travelers,
        "unit_label": unit_label,
        "subtotal": subtotal,
        "discount": round(discount, 2),
        "promo": applied_promo,
        "taxes": taxes,
        "total_amount": total,
    }


def build_seed_data() -> dict[str, Any]:
    """Generate realistic, rich Travel Go sample data for Local Demo Mode."""
    now = utc_now_iso()
    today = datetime.now(timezone.utc)
    d1 = (today + timedelta(days=18)).strftime("%Y-%m-%d")
    d2 = (today + timedelta(days=23)).strftime("%Y-%m-%d")
    d3 = (today + timedelta(days=40)).strftime("%Y-%m-%d")
    d4 = (today + timedelta(days=44)).strftime("%Y-%m-%d")

    users = [
        {
            "user_id": "USR-ADMIN01",
            "name": "Aarav Mehta",
            "email": "admin@travelgo.com",
            "phone": "+1-555-0100",
            "role": "admin",
            "password_hash": generate_password_hash("Admin@123"),
            "preferred_currency": "USD",
            "created_at": now,
        },
        {
            "user_id": "USR-DEMO001",
            "name": "Maya Lin",
            "email": "traveler@travelgo.com",
            "phone": "+1-555-0194",
            "role": "traveler",
            "password_hash": generate_password_hash("Travel@123"),
            "preferred_currency": "USD",
            "created_at": now,
        },
    ]

    listings = [
        {
            "item_id": "PKG-SANT01",
            "type": "package",
            "title": "Santorini Caldera Sunset Escape",
            "destination": "Santorini",
            "country": "Greece",
            "region": "Europe",
            "price": 1290.0,
            "original_price": 1540.0,
            "duration": "5 Days / 4 Nights",
            "duration_nights": 4,
            "rating": 4.9,
            "review_count": 2,
            "available_slots": 14,
            "total_slots": 20,
            "featured": True,
            "active": True,
            "image": "/static/images/dest-santorini.jpg",
            "badge": "Best Seller",
            "summary": "Wake up above the Aegean Sea in whitewashed Oia suites with catamaran sunset sailing, volcanic wine tasting, and guided caldera walks.",
            "highlights": [
                "Boutique cliffside suite with daily breakfast",
                "Private sunset catamaran cruise with BBQ dinner",
                "Guided vineyard tasting of Assyrtiko wines",
                "Round-trip airport & ferry transfers included",
            ],
            "itinerary_days": [
                {"day": 1, "title": "Arrival & Oia Sunset", "desc": "Private transfer to caldera suite, twilight stroll through Oia marble lanes, welcome seafood dinner."},
                {"day": 2, "title": "Fira to Oia Scenic Hike", "desc": "Guided coastal trail along volcanic cliffs with espresso pause in Imerovigli."},
                {"day": 3, "title": "Aegean Catamaran Sail", "desc": "Sail past Red Beach and hot springs with snorkeling stops and golden-hour deck dinner."},
                {"day": 4, "title": "Wine & Ancient Akrotiri", "desc": "Explore Bronze Age ruins followed by 3-estate sunset wine pairing."},
                {"day": 5, "title": "Leisure & Departure", "desc": "Morning pool dip and private chauffeur transfer to Santorini Airport."},
            ],
            "provider": "Travel Go Curated",
            "created_at": now,
        },
        {
            "item_id": "PKG-KYOT02",
            "type": "package",
            "title": "Kyoto Autumn Temples & Tea Trail",
            "destination": "Kyoto",
            "country": "Japan",
            "region": "Asia",
            "price": 1480.0,
            "original_price": 1720.0,
            "duration": "6 Days / 5 Nights",
            "duration_nights": 5,
            "rating": 4.8,
            "review_count": 1,
            "available_slots": 10,
            "total_slots": 16,
            "featured": True,
            "active": True,
            "image": "/static/images/dest-kyoto.jpg",
            "badge": "Cultural Pick",
            "summary": "Immerse in Kyoto's crimson maple gardens, tranquil Zen pagodas, private matcha ceremonies, and lantern-lit Gion culinary walks.",
            "highlights": [
                "Traditional ryokan stay with private onsen access",
                "Private tea master ceremony in Uji",
                "Guided dawn visit to Fushimi Inari & Kiyomizu-dera",
                "ICOCA transit pass & bullet train transfer",
            ],
            "itinerary_days": [
                {"day": 1, "title": "Arrive & Gion Evening", "desc": "Check into your riverside ryokan and wander lantern-lit Hanamikoji Street."},
                {"day": 2, "title": "Higashiyama Temples", "desc": "Visit Kiyomizu-dera, Yasaka Pagoda, and artisan pottery ateliers."},
                {"day": 3, "title": "Arashiyama Bamboo & River", "desc": "Early walk through bamboo groves and wooden boat ride on Hozugawa River."},
                {"day": 4, "title": "Uji Matcha & Nara Deer Park", "desc": "Authentic tea ceremony followed by afternoon excursion to Todai-ji."},
                {"day": 5, "title": "Nishiki Market & Kaiseki", "desc": "Street-food tasting tour and 8-course farewell kaiseki dinner."},
                {"day": 6, "title": "Morning Onsen & Departure", "desc": "Relaxing final soak and airport rail transfer."},
            ],
            "provider": "Travel Go Curated",
            "created_at": now,
        },
        {
            "item_id": "PKG-MALD03",
            "type": "package",
            "title": "Maldives Overwater Coral Retreat",
            "destination": "Malé Atoll",
            "country": "Maldives",
            "region": "Indian Ocean",
            "price": 1890.0,
            "original_price": 2250.0,
            "duration": "5 Days / 4 Nights",
            "duration_nights": 4,
            "rating": 5.0,
            "review_count": 1,
            "available_slots": 7,
            "total_slots": 10,
            "featured": True,
            "active": True,
            "image": "/static/images/dest-maldives.jpg",
            "badge": "Top Rated",
            "summary": "Step straight from your private teak deck into turquoise coral lagoons, complete with seaplane transfers, reef snorkeling, and floating breakfast.",
            "highlights": [
                "Overwater Lagoon Villa with direct reef ladder",
                "Return scenic seaplane transfers",
                "Daily half-board dining & floating breakfast",
                "Guided manta ray snorkel & sunset dolphin cruise",
            ],
            "itinerary_days": [
                {"day": 1, "title": "Seaplane Arrival", "desc": "Panoramic flight over emerald atolls and champagne villa check-in."},
                {"day": 2, "title": "House Reef Snorkel", "desc": "Marine-biologist guided coral tour and sandbank picnic."},
                {"day": 3, "title": "Spa & Dolphin Cruise", "desc": "Overwater Balinese massage followed by golden-hour dhoni sail."},
                {"day": 4, "title": "Leisure & Beach Cinema", "desc": "Kayaking, paddleboarding, and starlit dinner on the shore."},
                {"day": 5, "title": "Farewell Lagoon Swim", "desc": "Morning dip and seaplane return to Malé International."},
            ],
            "provider": "Travel Go Luxe",
            "created_at": now,
        },
        {
            "item_id": "PKG-SWIS04",
            "type": "package",
            "title": "Swiss Alps Scenic Rail Journey",
            "destination": "Lauterbrunnen",
            "country": "Switzerland",
            "region": "Europe",
            "price": 1650.0,
            "original_price": 1890.0,
            "duration": "6 Days / 5 Nights",
            "duration_nights": 5,
            "rating": 4.9,
            "review_count": 0,
            "available_slots": 12,
            "total_slots": 18,
            "featured": True,
            "active": True,
            "image": "/static/images/dest-swiss.jpg",
            "badge": "Scenic Rail",
            "summary": "Glide through waterfall valleys and glacier viaducts aboard panoramic Swiss trains with chalet stays in Lauterbrunnen and Lake Lucerne.",
            "highlights": [
                "First-class Swiss Half-Fare & scenic train passes",
                "Jungfraujoch Top of Europe excursion ticket",
                "Alpine chalet hotels with mountain-view balconies",
                "Lake Lucerne steamboat cruise & fondue night",
            ],
            "itinerary_days": [
                {"day": 1, "title": "Zurich to Lucerne", "desc": "Scenic lakeside rail transfer and Chapel Bridge walk."},
                {"day": 2, "title": "Mount Pilatus Golden Roundtrip", "desc": "Steamboat, steepest cogwheel railway, and aerial cableway."},
                {"day": 3, "title": "Lauterbrunnen Valley", "desc": "Arrive beneath 72 waterfalls and check into alpine chalet."},
                {"day": 4, "title": "Jungfraujoch Glacier Summit", "desc": "High-altitude Eiger Express ride to the Ice Palace."},
                {"day": 5, "title": "Grindelwald & First Cliff Walk", "desc": "Alpine meadows hike and optional mountain cart descent."},
                {"day": 6, "title": "Scenic Return", "desc": "Morning coffee facing the Eiger and train to Zurich Airport."},
            ],
            "provider": "Travel Go Curated",
            "created_at": now,
        },
        {
            "item_id": "PKG-BALI05",
            "type": "package",
            "title": "Bali Emerald Terraces & Wellness",
            "destination": "Ubud",
            "country": "Indonesia",
            "region": "Asia",
            "price": 840.0,
            "original_price": 1020.0,
            "duration": "5 Days / 4 Nights",
            "duration_nights": 4,
            "rating": 4.8,
            "review_count": 1,
            "available_slots": 18,
            "total_slots": 24,
            "featured": False,
            "active": True,
            "image": "/static/images/dest-bali.jpg",
            "badge": "Value Deal",
            "summary": "Unwind in jungle infinity pools overlooking Tegallalang rice terraces with sunrise yoga, Balinese cooking classes, and sacred water temple visits.",
            "highlights": [
                "Private jungle-view villa with infinity pool",
                "Daily morning yoga & sound-healing session",
                "Farm-to-table Balinese cooking workshop",
                "Private driver for Ubud, Tirta Empul & Uluwatu",
            ],
            "itinerary_days": [
                {"day": 1, "title": "Ubud Jungle Check-in", "desc": "Flower bath welcome and sunset deck views."},
                {"day": 2, "title": "Rice Terraces & Water Temple", "desc": "Morning walk at Tegallalang and purification ritual at Tirta Empul."},
                {"day": 3, "title": "Market & Cooking Class", "desc": "Local spice harvest and traditional feast preparation."},
                {"day": 4, "title": "Uluwatu Cliff Temple", "desc": "Day trip to dramatic southern cliffs and sunset Kecak dance."},
                {"day": 5, "title": "Departure", "desc": "Slow tropical breakfast and airport drop-off."},
            ],
            "provider": "Travel Go Curated",
            "created_at": now,
        },
        {
            "item_id": "HTL-AURA01",
            "type": "hotel",
            "title": "Azure Horizon Boutique Resort",
            "destination": "Santorini",
            "country": "Greece",
            "region": "Europe",
            "price": 320.0,
            "original_price": 395.0,
            "duration": "Per Night",
            "duration_nights": 2,
            "rating": 4.9,
            "review_count": 1,
            "available_slots": 9,
            "total_slots": 15,
            "featured": True,
            "active": True,
            "image": "/static/images/dest-santorini.jpg",
            "badge": "Sea View",
            "summary": "Sun-drenched oak and linen suites with panoramic floor-to-ceiling ocean terraces, rooftop saltwater infinity pool, and Mediterranean tasting bar.",
            "highlights": [
                "King bed with organic Egyptian cotton linens",
                "Complimentary artisan breakfast on terrace",
                "High-speed Wi-Fi & smart room concierge",
                "Free cancellation up to 48 hours prior",
            ],
            "itinerary_days": [],
            "provider": "Azure Hospitality Group",
            "amenities": ["Infinity Pool", "Spa", "Free Breakfast", "Airport Shuttle", "Ocean Terrace", "Free Wi-Fi"],
            "created_at": now,
        },
        {
            "item_id": "HTL-UBUD02",
            "type": "hotel",
            "title": "Teras Canopy Pool Villas",
            "destination": "Ubud",
            "country": "Indonesia",
            "region": "Asia",
            "price": 195.0,
            "original_price": 240.0,
            "duration": "Per Night",
            "duration_nights": 2,
            "rating": 4.7,
            "review_count": 0,
            "available_slots": 11,
            "total_slots": 16,
            "featured": False,
            "active": True,
            "image": "/static/images/dest-bali.jpg",
            "badge": "Eco Luxe",
            "summary": "Architectural bamboo villas suspended above lush emerald valleys with private plunge pools, open-air rain showers, and organic breakfast.",
            "highlights": [
                "Private heated infinity plunge pool",
                "Complimentary daily yoga pavilion access",
                "Organic coffee & floating breakfast option",
                "Shuttle to central Ubud Art Market",
            ],
            "itinerary_days": [],
            "provider": "Teras Collection",
            "amenities": ["Private Pool", "Yoga Deck", "Rain Shower", "Breakfast Included", "Free Wi-Fi"],
            "created_at": now,
        },
        {
            "item_id": "HTL-LAGO03",
            "type": "hotel",
            "title": "Coral Crest Overwater Residences",
            "destination": "Malé Atoll",
            "country": "Maldives",
            "region": "Indian Ocean",
            "price": 540.0,
            "original_price": 660.0,
            "duration": "Per Night",
            "duration_nights": 3,
            "rating": 5.0,
            "review_count": 0,
            "available_slots": 6,
            "total_slots": 8,
            "featured": True,
            "active": True,
            "image": "/static/images/dest-maldives.jpg",
            "badge": "Luxury Stay",
            "summary": "Iconic thatched-roof lagoon residences featuring glass floor panels, sunset hammocks, private butler service, and direct house-reef snorkeling.",
            "highlights": [
                "Overwater sunset deck with catamaran net",
                "Personal island host 24/7",
                "Complimentary snorkel, kayak & SUP gear",
                "Underwater wine cellar & reef-front dining",
            ],
            "itinerary_days": [],
            "provider": "Coral Crest Resorts",
            "amenities": ["Lagoon Access", "Butler Service", "Water Sports", "Fine Dining", "Spa"],
            "created_at": now,
        },
        {
            "item_id": "HTL-ALPS04",
            "type": "hotel",
            "title": "Eiger Crest Alpine Chalet",
            "destination": "Lauterbrunnen",
            "country": "Switzerland",
            "region": "Europe",
            "price": 285.0,
            "original_price": 340.0,
            "duration": "Per Night",
            "duration_nights": 2,
            "rating": 4.8,
            "review_count": 0,
            "available_slots": 8,
            "total_slots": 12,
            "featured": False,
            "active": True,
            "image": "/static/images/dest-swiss.jpg",
            "badge": "Mountain View",
            "summary": "Timber-beamed Swiss chalet facing Staubbach Falls with cedar sauna, crackling hearth lounge, and regional alpine breakfast buffet.",
            "highlights": [
                "South-facing balcony with waterfall panorama",
                "Finnish sauna & alpine cold plunge",
                "Heated ski & hiking boot room",
                "2-minute walk to Lauterbrunnen station",
            ],
            "itinerary_days": [],
            "provider": "Alpine Heritage Inns",
            "amenities": ["Sauna", "Fireplace Lounge", "Balcony", "Breakfast", "Rail Access"],
            "created_at": now,
        },
        {
            "item_id": "FLT-TG101",
            "type": "flight",
            "title": "New York (JFK) → Santorini (JTR)",
            "destination": "Santorini",
            "country": "Greece",
            "region": "Europe",
            "price": 680.0,
            "original_price": 820.0,
            "duration": "11h 45m · 1 Stop",
            "duration_nights": 1,
            "rating": 4.7,
            "review_count": 0,
            "available_slots": 26,
            "total_slots": 40,
            "featured": True,
            "active": True,
            "image": "/static/images/hero-banner.jpg",
            "badge": "Express Connect",
            "summary": "Smooth transatlantic service via Athens with priority baggage transfer, curated Mediterranean dining, and live seatback entertainment.",
            "highlights": [
                "2 × 23kg checked baggage allowance",
                "Complimentary hot meals & beverages",
                "USB-C power & high-speed cabin Wi-Fi",
                "Flexible date change protection",
            ],
            "itinerary_days": [],
            "provider": "SkyLine Airways · SL 418",
            "route": {"from": "JFK", "to": "JTR", "departure": "20:15", "arrival": "14:00+1", "stops": "1 stop (ATH)"},
            "created_at": now,
        },
        {
            "item_id": "FLT-TG204",
            "type": "flight",
            "title": "San Francisco (SFO) → Osaka/Kyoto (KIX)",
            "destination": "Kyoto",
            "country": "Japan",
            "region": "Asia",
            "price": 790.0,
            "original_price": 940.0,
            "duration": "11h 20m · Non-Stop",
            "duration_nights": 1,
            "rating": 4.9,
            "review_count": 0,
            "available_slots": 19,
            "total_slots": 36,
            "featured": False,
            "active": True,
            "image": "/static/images/hero-banner.jpg",
            "badge": "Non-Stop",
            "summary": "Direct Pacific Dreamliner flight with extra-legroom cabins, Japanese seasonal bento service, and seamless Haruka Express link to Kyoto.",
            "highlights": [
                "Non-stop Boeing 787 Dreamliner",
                "Quiet cabin humidity & mood lighting",
                "Chef-curated Japanese & Western menu",
                "Instant e-boarding pass & SMS/SNS alerts",
            ],
            "itinerary_days": [],
            "provider": "Pacific Wings · PW 802",
            "route": {"from": "SFO", "to": "KIX", "departure": "11:40", "arrival": "16:00+1", "stops": "Non-stop"},
            "created_at": now,
        },
        {
            "item_id": "FLT-TG309",
            "type": "flight",
            "title": "London (LHR) → Zurich / Alps (ZRH)",
            "destination": "Lauterbrunnen",
            "country": "Switzerland",
            "region": "Europe",
            "price": 185.0,
            "original_price": 240.0,
            "duration": "1h 40m · Non-Stop",
            "duration_nights": 1,
            "rating": 4.6,
            "review_count": 0,
            "available_slots": 32,
            "total_slots": 45,
            "featured": False,
            "active": True,
            "image": "/static/images/hero-banner.jpg",
            "badge": "Low Fare",
            "summary": "Fast morning hop straight into Zurich Airport with direct rail platform connections to Lucerne, Interlaken, and Lauterbrunnen.",
            "highlights": [
                "Direct morning departure for full day in Alps",
                "Cabin bag + personal item included",
                "Seamless Swiss rail transfer link",
                "Carbon-offset certified route",
            ],
            "itinerary_days": [],
            "provider": "EuroGlide · EG 114",
            "route": {"from": "LHR", "to": "ZRH", "departure": "07:25", "arrival": "10:05", "stops": "Non-stop"},
            "created_at": now,
        },
    ]

    bookings = [
        {
            "booking_id": "BKG-TG1001",
            "pnr": "TG8K4M2P",
            "user_id": "USR-DEMO001",
            "user_name": "Maya Lin",
            "user_email": "traveler@travelgo.com",
            "item_id": "PKG-SANT01",
            "item_type": "package",
            "item_title": "Santorini Caldera Sunset Escape",
            "destination": "Santorini, Greece",
            "image": "/static/images/dest-santorini.jpg",
            "check_in": d1,
            "check_out": d2,
            "travelers": 2,
            "tier": "Deluxe",
            "special_requests": "Honeymoon sunset terrace seating if available.",
            "promo_code": "TRAVELGO10",
            "subtotal": 3225.0,
            "discount": 200.0,
            "taxes": 242.0,
            "total_amount": 3267.0,
            "refund_amount": 0.0,
            "status": "confirmed",
            "payment_status": "paid",
            "created_at": (today - timedelta(days=4)).isoformat(timespec="seconds"),
            "updated_at": (today - timedelta(days=4)).isoformat(timespec="seconds"),
        },
        {
            "booking_id": "BKG-TG1002",
            "pnr": "TG5R9Q1W",
            "user_id": "USR-DEMO001",
            "user_name": "Maya Lin",
            "user_email": "traveler@travelgo.com",
            "item_id": "HTL-AURA01",
            "item_type": "hotel",
            "item_title": "Azure Horizon Boutique Resort",
            "destination": "Santorini, Greece",
            "image": "/static/images/dest-santorini.jpg",
            "check_in": d3,
            "check_out": d4,
            "travelers": 2,
            "tier": "Classic Room",
            "special_requests": "Early check-in around 11:30 AM.",
            "promo_code": "",
            "subtotal": 1280.0,
            "discount": 0.0,
            "taxes": 102.4,
            "total_amount": 1382.4,
            "refund_amount": 0.0,
            "status": "pending",
            "payment_status": "authorized",
            "created_at": (today - timedelta(days=1)).isoformat(timespec="seconds"),
            "updated_at": (today - timedelta(days=1)).isoformat(timespec="seconds"),
        },
    ]

    itinerary = [
        {
            "user_id": "USR-DEMO001",
            "entry_id": "WISH-PKG-KYOT02",
            "kind": "wishlist",
            "item_id": "PKG-KYOT02",
            "title": "Kyoto Autumn Temples & Tea Trail",
            "destination": "Kyoto, Japan",
            "price": 1480.0,
            "image": "/static/images/dest-kyoto.jpg",
            "created_at": now,
        },
        {
            "user_id": "USR-DEMO001",
            "entry_id": "PLAN-001",
            "kind": "plan",
            "day_label": "Day 1",
            "trip_name": "Santorini Getaway",
            "title": "Check in & Sunset at Oia Castle",
            "notes": "Reserve Ammoudi Bay seafood table 3 days ahead.",
            "time": "17:30",
            "completed": False,
            "created_at": now,
        },
        {
            "user_id": "USR-DEMO001",
            "entry_id": "PLAN-002",
            "kind": "plan",
            "day_label": "Day 2",
            "trip_name": "Santorini Getaway",
            "title": "Bring trail shoes for Fira–Oia hike",
            "notes": "Pack reef-safe sunscreen, hat, and refillable bottle.",
            "time": "08:00",
            "completed": True,
            "created_at": now,
        },
    ]

    reviews = [
        {
            "item_id": "PKG-SANT01",
            "review_id": "REV-101",
            "user_id": "USR-DEMO001",
            "user_name": "Maya Lin",
            "rating": 5,
            "comment": "Every transfer and sunset sail was seamless! The cliffside breakfast overlooking the caldera was unforgettable.",
            "created_at": (today - timedelta(days=12)).isoformat(timespec="seconds"),
        },
        {
            "item_id": "PKG-SANT01",
            "review_id": "REV-102",
            "user_id": "USR-GUEST02",
            "user_name": "Daniel Brooks",
            "rating": 5,
            "comment": "Loved the instant PNR confirmation and day-by-day updates. Best organized European getaway we have booked.",
            "created_at": (today - timedelta(days=8)).isoformat(timespec="seconds"),
        },
        {
            "item_id": "PKG-KYOT02",
            "review_id": "REV-103",
            "user_id": "USR-GUEST03",
            "user_name": "Priya Nair",
            "rating": 5,
            "comment": "Autumn leaves at Kiyomizu-dera and the Uji tea ceremony felt truly personal and unhurried.",
            "created_at": (today - timedelta(days=19)).isoformat(timespec="seconds"),
        },
        {
            "item_id": "PKG-MALD03",
            "review_id": "REV-104",
            "user_id": "USR-GUEST04",
            "user_name": "Liam Carter",
            "rating": 5,
            "comment": "Waking up directly above coral reefs with manta rays swimming nearby is pure magic.",
            "created_at": (today - timedelta(days=6)).isoformat(timespec="seconds"),
        },
        {
            "item_id": "PKG-BALI05",
            "review_id": "REV-105",
            "user_id": "USR-GUEST05",
            "user_name": "Sofia Alvarez",
            "rating": 5,
            "comment": "Incredible value for a private infinity pool villa and guided cultural tours.",
            "created_at": (today - timedelta(days=15)).isoformat(timespec="seconds"),
        },
        {
            "item_id": "HTL-AURA01",
            "review_id": "REV-106",
            "user_id": "USR-GUEST06",
            "user_name": "Noah Kim",
            "rating": 5,
            "comment": "Minimalist sunlit rooms, warm hospitality, and the quietest rooftop pool view in town.",
            "created_at": (today - timedelta(days=5)).isoformat(timespec="seconds"),
        },
    ]

    notifications = [
        {
            "notification_id": "NTF-1001",
            "user_id": "USR-DEMO001",
            "event_type": "BOOKING_CONFIRMED",
            "subject": "Booking Confirmed — Santorini Caldera Sunset Escape (TG8K4M2P)",
            "message": "Your booking BKG-TG1001 (PNR: TG8K4M2P) for 2 traveler(s) starting "
            f"{d1} is confirmed. Total charged: $3,267.00.",
            "delivery_mode": "local_simulated",
            "sns_message_id": "sim-sns-init-1001",
            "status": "delivered",
            "read": False,
            "created_at": (today - timedelta(days=4)).isoformat(timespec="seconds"),
        },
        {
            "notification_id": "NTF-1002",
            "user_id": "ALL",
            "event_type": "TRAVEL_ADVISORY",
            "subject": "Welcome to Travel Go Cloud Platform",
            "message": "Use promo code TRAVELGO10 for 10% off packages, hotels, and flights, or WELCOME15 on your next dream escape.",
            "delivery_mode": "local_simulated",
            "sns_message_id": "sim-sns-init-1002",
            "status": "delivered",
            "read": False,
            "created_at": (today - timedelta(days=2)).isoformat(timespec="seconds"),
        },
    ]

    return {
        "users": users,
        "listings": listings,
        "bookings": bookings,
        "itinerary": itinerary,
        "reviews": reviews,
        "notifications": notifications,
        "meta": {"initialized_at": now, "schema_version": "1.0"},
    }


# ==============================================================================
# STORAGE LAYER — LOCAL DEMO MODE (JSON)
# ==============================================================================


class LocalJSONStore:
    """Thread-safe persistent JSON store inside instance/demo_data.json."""

    mode = "local"

    def __init__(self, path: Path):
        self.path = path
        self.lock = threading.RLock()
        self._ensure_initialized()

    def _ensure_initialized(self) -> None:
        with self.lock:
            if not self.path.exists():
                self._write_locked(build_seed_data())
                logger.info("Initialized local demo database at %s", self.path)
            else:
                try:
                    data = self._read_locked()
                    for key in ("users", "listings", "bookings", "itinerary", "reviews", "notifications"):
                        data.setdefault(key, [])
                    self._write_locked(data)
                except (json.JSONDecodeError, OSError):
                    logger.warning("Corrupted demo_data.json detected; rebuilding seed state.")
                    self._write_locked(build_seed_data())

    def _read_locked(self) -> dict[str, Any]:
        with self.path.open("r", encoding="utf-8") as fh:
            return json.load(fh)

    def _write_locked(self, data: dict[str, Any]) -> None:
        tmp_path = self.path.with_suffix(".tmp")
        with tmp_path.open("w", encoding="utf-8") as fh:
            json.dump(data, fh, indent=2, ensure_ascii=False)
        os.replace(tmp_path, self.path)

    # --- Generic table helpers ---
    def list_all(self, collection: str) -> list[dict[str, Any]]:
        with self.lock:
            return list(self._read_locked().get(collection, []))

    # --- Users ---
    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        return next((u for u in self.list_all("users") if u["user_id"] == user_id), None)

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        target = email.strip().lower()
        return next((u for u in self.list_all("users") if u["email"].lower() == target), None)

    def create_user(self, user: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            data = self._read_locked()
            data["users"].append(user)
            self._write_locked(data)
            return user

    # --- Listings ---
    def get_listing(self, item_id: str) -> dict[str, Any] | None:
        return next((x for x in self.list_all("listings") if x["item_id"] == item_id), None)

    def create_listing(self, item: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            data = self._read_locked()
            data["listings"].insert(0, item)
            self._write_locked(data)
            return item

    def update_listing(self, item_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        with self.lock:
            data = self._read_locked()
            for idx, item in enumerate(data["listings"]):
                if item["item_id"] == item_id:
                    data["listings"][idx] = {**item, **updates, "item_id": item_id}
                    self._write_locked(data)
                    return data["listings"][idx]
            return None

    def delete_listing(self, item_id: str) -> bool:
        with self.lock:
            data = self._read_locked()
            before = len(data["listings"])
            data["listings"] = [x for x in data["listings"] if x["item_id"] != item_id]
            if len(data["listings"]) != before:
                self._write_locked(data)
                return True
            return False

    # --- Bookings ---
    def get_booking(self, booking_id: str) -> dict[str, Any] | None:
        return next((b for b in self.list_all("bookings") if b["booking_id"] == booking_id), None)

    def list_bookings(self, user_id: str | None = None) -> list[dict[str, Any]]:
        rows = self.list_all("bookings")
        if user_id:
            rows = [b for b in rows if b.get("user_id") == user_id]
        rows.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return rows

    def create_booking(self, booking: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            data = self._read_locked()
            data["bookings"].insert(0, booking)
            self._write_locked(data)
            return booking

    def update_booking(self, booking_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        with self.lock:
            data = self._read_locked()
            for idx, booking in enumerate(data["bookings"]):
                if booking["booking_id"] == booking_id:
                    data["bookings"][idx] = {**booking, **updates, "booking_id": booking_id}
                    self._write_locked(data)
                    return data["bookings"][idx]
            return None

    def delete_booking(self, booking_id: str) -> bool:
        with self.lock:
            data = self._read_locked()
            before = len(data["bookings"])
            data["bookings"] = [b for b in data["bookings"] if b["booking_id"] != booking_id]
            if len(data["bookings"]) != before:
                self._write_locked(data)
                return True
            return False

    # --- Itinerary & Wishlist ---
    def list_itinerary(self, user_id: str, kind: str | None = None) -> list[dict[str, Any]]:
        rows = [x for x in self.list_all("itinerary") if x.get("user_id") == user_id]
        if kind:
            rows = [x for x in rows if x.get("kind") == kind]
        rows.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return rows

    def put_itinerary(self, entry: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            data = self._read_locked()
            data["itinerary"] = [
                x
                for x in data["itinerary"]
                if not (x["user_id"] == entry["user_id"] and x["entry_id"] == entry["entry_id"])
            ]
            data["itinerary"].insert(0, entry)
            self._write_locked(data)
            return entry

    def update_itinerary(self, user_id: str, entry_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        with self.lock:
            data = self._read_locked()
            for idx, entry in enumerate(data["itinerary"]):
                if entry["user_id"] == user_id and entry["entry_id"] == entry_id:
                    data["itinerary"][idx] = {**entry, **updates, "user_id": user_id, "entry_id": entry_id}
                    self._write_locked(data)
                    return data["itinerary"][idx]
            return None

    def delete_itinerary(self, user_id: str, entry_id: str) -> bool:
        with self.lock:
            data = self._read_locked()
            before = len(data["itinerary"])
            data["itinerary"] = [
                x for x in data["itinerary"] if not (x["user_id"] == user_id and x["entry_id"] == entry_id)
            ]
            if len(data["itinerary"]) != before:
                self._write_locked(data)
                return True
            return False

    # --- Reviews ---
    def list_reviews(self, item_id: str) -> list[dict[str, Any]]:
        rows = [r for r in self.list_all("reviews") if r.get("item_id") == item_id]
        rows.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return rows

    def create_review(self, review: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            data = self._read_locked()
            data["reviews"].insert(0, review)
            self._write_locked(data)
            return review

    # --- Notifications ---
    def list_notifications(self, user_id: str | None = None, is_admin: bool = False) -> list[dict[str, Any]]:
        rows = self.list_all("notifications")
        if not is_admin and user_id:
            rows = [n for n in rows if n.get("user_id") in (user_id, "ALL")]
        elif not is_admin:
            rows = [n for n in rows if n.get("user_id") == "ALL"]
        rows.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return rows

    def create_notification(self, notif: dict[str, Any]) -> dict[str, Any]:
        with self.lock:
            data = self._read_locked()
            data["notifications"].insert(0, notif)
            self._write_locked(data)
            return notif

    def mark_notifications_read(self, user_id: str, is_admin: bool = False) -> int:
        with self.lock:
            data = self._read_locked()
            count = 0
            for n in data["notifications"]:
                if not n.get("read") and (is_admin or n.get("user_id") in (user_id, "ALL")):
                    n["read"] = True
                    count += 1
            if count:
                self._write_locked(data)
            return count

    def health(self) -> dict[str, Any]:
        return {
            "backend": "Local JSON Store",
            "mode": "local",
            "data_file": str(self.path.relative_to(BASE_DIR)),
            "file_exists": self.path.exists(),
            "tables": {k: len(self.list_all(k)) for k in DYNAMODB_TABLES},
        }


# ==============================================================================
# STORAGE LAYER — AWS MODE (AMAZON DYNAMODB VIA IAM DEFAULT CREDENTIAL CHAIN)
# ==============================================================================


class DynamoDBStore:
    """
    Production AWS storage using Amazon DynamoDB & Boto3 default credential chain.
    Never accepts or stores static AWS access keys — uses EC2 IAM Instance Profile
    or standard AWS environment/profile credentials automatically.
    """

    mode = "aws"

    def __init__(self, region_name: str, table_names: dict[str, str]):
        if not BOTO3_AVAILABLE:
            raise RuntimeError("boto3 is not installed.")
        self.region_name = region_name
        self.table_names = table_names
        # Default credential provider chain (IAM instance profile on EC2)
        self.dynamodb = boto3.resource("dynamodb", region_name=region_name)
        self.client = boto3.client("dynamodb", region_name=region_name)
        self.tables = {k: self.dynamodb.Table(name) for k, name in table_names.items()}

    def verify_connectivity(self) -> dict[str, str]:
        status: dict[str, str] = {}
        for logical, physical in self.table_names.items():
            resp = self.client.describe_table(TableName=physical)
            status[logical] = resp["Table"]["TableStatus"]
        return status

    def _scan_all(self, table_key: str) -> list[dict[str, Any]]:
        table = self.tables[table_key]
        items: list[dict[str, Any]] = []
        resp = table.scan()
        items.extend(resp.get("Items", []))
        while "LastEvaluatedKey" in resp:
            resp = table.scan(ExclusiveStartKey=resp["LastEvaluatedKey"])
            items.extend(resp.get("Items", []))
        return [from_decimal(x) for x in items]

    def list_all(self, collection: str) -> list[dict[str, Any]]:
        return self._scan_all(collection)

    # --- Users ---
    def get_user_by_id(self, user_id: str) -> dict[str, Any] | None:
        resp = self.tables["users"].get_item(Key={"user_id": user_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def get_user_by_email(self, email: str) -> dict[str, Any] | None:
        target = email.strip().lower()
        users = self._scan_all("users")
        return next((u for u in users if u.get("email", "").lower() == target), None)

    def create_user(self, user: dict[str, Any]) -> dict[str, Any]:
        self.tables["users"].put_item(
            Item=to_decimal(user),
            ConditionExpression="attribute_not_exists(user_id)",
        )
        return user

    # --- Listings ---
    def get_listing(self, item_id: str) -> dict[str, Any] | None:
        resp = self.tables["listings"].get_item(Key={"item_id": item_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def create_listing(self, item: dict[str, Any]) -> dict[str, Any]:
        self.tables["listings"].put_item(Item=to_decimal(item))
        return item

    def update_listing(self, item_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        existing = self.get_listing(item_id)
        if not existing:
            return None
        merged = {**existing, **updates, "item_id": item_id}
        self.tables["listings"].put_item(Item=to_decimal(merged))
        return merged

    def delete_listing(self, item_id: str) -> bool:
        existing = self.get_listing(item_id)
        if not existing:
            return False
        self.tables["listings"].delete_item(Key={"item_id": item_id})
        return True

    # --- Bookings ---
    def get_booking(self, booking_id: str) -> dict[str, Any] | None:
        resp = self.tables["bookings"].get_item(Key={"booking_id": booking_id})
        item = resp.get("Item")
        return from_decimal(item) if item else None

    def list_bookings(self, user_id: str | None = None) -> list[dict[str, Any]]:
        rows = self._scan_all("bookings")
        if user_id:
            rows = [b for b in rows if b.get("user_id") == user_id]
        rows.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return rows

    def create_booking(self, booking: dict[str, Any]) -> dict[str, Any]:
        self.tables["bookings"].put_item(Item=to_decimal(booking))
        return booking

    def update_booking(self, booking_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        existing = self.get_booking(booking_id)
        if not existing:
            return None
        merged = {**existing, **updates, "booking_id": booking_id}
        self.tables["bookings"].put_item(Item=to_decimal(merged))
        return merged

    def delete_booking(self, booking_id: str) -> bool:
        existing = self.get_booking(booking_id)
        if not existing:
            return False
        self.tables["bookings"].delete_item(Key={"booking_id": booking_id})
        return True

    # --- Itinerary & Wishlist ---
    def list_itinerary(self, user_id: str, kind: str | None = None) -> list[dict[str, Any]]:
        resp = self.tables["itinerary"].query(
            KeyConditionExpression=boto3.dynamodb.conditions.Key("user_id").eq(user_id)
        )
        rows = [from_decimal(x) for x in resp.get("Items", [])]
        if kind:
            rows = [x for x in rows if x.get("kind") == kind]
        rows.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return rows

    def put_itinerary(self, entry: dict[str, Any]) -> dict[str, Any]:
        self.tables["itinerary"].put_item(Item=to_decimal(entry))
        return entry

    def update_itinerary(self, user_id: str, entry_id: str, updates: dict[str, Any]) -> dict[str, Any] | None:
        resp = self.tables["itinerary"].get_item(Key={"user_id": user_id, "entry_id": entry_id})
        existing = resp.get("Item")
        if not existing:
            return None
        merged = {**from_decimal(existing), **updates, "user_id": user_id, "entry_id": entry_id}
        self.tables["itinerary"].put_item(Item=to_decimal(merged))
        return merged

    def delete_itinerary(self, user_id: str, entry_id: str) -> bool:
        self.tables["itinerary"].delete_item(Key={"user_id": user_id, "entry_id": entry_id})
        return True

    # --- Reviews ---
    def list_reviews(self, item_id: str) -> list[dict[str, Any]]:
        resp = self.tables["reviews"].query(
            KeyConditionExpression=boto3.dynamodb.conditions.Key("item_id").eq(item_id)
        )
        rows = [from_decimal(x) for x in resp.get("Items", [])]
        rows.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return rows

    def create_review(self, review: dict[str, Any]) -> dict[str, Any]:
        self.tables["reviews"].put_item(Item=to_decimal(review))
        return review

    # --- Notifications ---
    def list_notifications(self, user_id: str | None = None, is_admin: bool = False) -> list[dict[str, Any]]:
        rows = self._scan_all("notifications")
        if not is_admin and user_id:
            rows = [n for n in rows if n.get("user_id") in (user_id, "ALL")]
        elif not is_admin:
            rows = [n for n in rows if n.get("user_id") == "ALL"]
        rows.sort(key=lambda x: x.get("created_at", ""), reverse=True)
        return rows

    def create_notification(self, notif: dict[str, Any]) -> dict[str, Any]:
        self.tables["notifications"].put_item(Item=to_decimal(notif))
        return notif

    def mark_notifications_read(self, user_id: str, is_admin: bool = False) -> int:
        rows = self.list_notifications(user_id=user_id, is_admin=is_admin)
        count = 0
        for n in rows:
            if not n.get("read"):
                n["read"] = True
                self.tables["notifications"].put_item(Item=to_decimal(n))
                count += 1
        return count

    def health(self) -> dict[str, Any]:
        try:
            table_statuses = self.verify_connectivity()
            return {
                "backend": "Amazon DynamoDB",
                "mode": "aws",
                "region": self.region_name,
                "tables": self.table_names,
                "table_statuses": table_statuses,
            }
        except (ClientError, NoCredentialsError, BotoCoreError, Exception) as exc:
            return {
                "backend": "Amazon DynamoDB",
                "mode": "aws",
                "region": self.region_name,
                "tables": self.table_names,
                "error": str(exc),
            }


# ==============================================================================
# NOTIFICATION SERVICE — AMAZON SNS WITH LOCAL SIMULATION FALLBACK
# ==============================================================================


class SNSNotificationService:
    """Publishes project events to Amazon SNS in AWS mode or simulates locally."""

    def __init__(self, mode: str, region_name: str, topic_arn: str, store: LocalJSONStore | DynamoDBStore):
        self.mode = mode
        self.region_name = region_name
        self.topic_arn = topic_arn
        self.store = store
        self.sns_client = None
        if self.mode == "aws" and self.topic_arn and BOTO3_AVAILABLE:
            try:
                self.sns_client = boto3.client("sns", region_name=region_name)
            except (BotoCoreError, ClientError, Exception) as exc:
                logger.warning("Could not initialize AWS SNS client: %s", exc)

    def publish(self, event_type: str, subject: str, message: str, user_id: str = "ALL", metadata: dict | None = None) -> dict[str, Any]:
        notif_id = generate_id("NTF")
        delivery_mode = "local_simulated"
        sns_message_id = f"sim-sns-{uuid.uuid4().hex[:12]}"
        status = "delivered"
        error_detail = ""

        if self.mode == "aws" and self.sns_client and self.topic_arn:
            try:
                response = self.sns_client.publish(
                    TopicArn=self.topic_arn,
                    Subject=subject[:100],
                    Message=message,
                    MessageAttributes={
                        "event_type": {"DataType": "String", "StringValue": event_type},
                        "user_id": {"DataType": "String", "StringValue": user_id},
                    },
                )
                sns_message_id = response.get("MessageId", "")
                delivery_mode = "aws_sns"
                status = "published"
                logger.info("AWS SNS published [%s] MessageId=%s", event_type, sns_message_id)
            except (ClientError, NoCredentialsError, BotoCoreError) as exc:
                delivery_mode = "aws_sns_failed"
                status = "failed"
                error_detail = str(exc)
                logger.error("AWS SNS publish failed [%s]: %s", event_type, exc)
        else:
            logger.info("[LOCAL SNS SIMULATION] Event=%s | Target=%s | Subject=%s", event_type, user_id, subject)

        record = {
            "notification_id": notif_id,
            "user_id": user_id,
            "event_type": event_type,
            "subject": subject,
            "message": message,
            "delivery_mode": delivery_mode,
            "sns_message_id": sns_message_id,
            "status": status,
            "error_detail": error_detail,
            "metadata": metadata or {},
            "read": False,
            "created_at": utc_now_iso(),
        }
        try:
            self.store.create_notification(record)
        except Exception as exc:
            logger.error("Failed to persist notification log: %s", exc)
        return record


def initialize_store() -> tuple[LocalJSONStore | DynamoDBStore, str]:
    """Select AWS DynamoDB or Local JSON Store safely without ever throwing on missing creds."""
    requested = TRAVELGO_MODE
    if requested == "local":
        logger.info("TRAVELGO_MODE=local -> Using Local Demo Mode (instance/demo_data.json).")
        return LocalJSONStore(LOCAL_DATA_FILE), "Explicit local demo mode (TRAVELGO_MODE=local)."

    if requested in ("aws", "auto") and BOTO3_AVAILABLE:
        try:
            ddb = DynamoDBStore(AWS_REGION, DYNAMODB_TABLES)
            ddb.verify_connectivity()
            logger.info("Connected to Amazon DynamoDB in region %s.", AWS_REGION)
            return ddb, f"Connected to Amazon DynamoDB in {AWS_REGION} via IAM credential chain."
        except (NoCredentialsError, ClientError, BotoCoreError, Exception) as exc:
            if requested == "aws":
                logger.error("TRAVELGO_MODE=aws requested, but DynamoDB is unavailable: %s", exc)
                logger.warning("Falling back to Local Demo Mode so the server remains inspectable.")
                return LocalJSONStore(LOCAL_DATA_FILE), f"AWS unavailable ({exc.__class__.__name__}); running fallback Local Demo Mode."
            logger.info("Auto mode: AWS DynamoDB not reachable (%s). Switching cleanly to Local Demo Mode.", exc.__class__.__name__)
            return LocalJSONStore(LOCAL_DATA_FILE), "Auto-detected Local Demo Mode (no active AWS IAM credentials/tables)."

    return LocalJSONStore(LOCAL_DATA_FILE), "Using Local Demo Mode (boto3 unavailable or default)."


# ==============================================================================
# FLASK APPLICATION SETUP
# ==============================================================================

app = Flask(__name__, template_folder="templates", static_folder="static")
app.secret_key = os.getenv("FLASK_SECRET_KEY", "travelgo-dev-secret-change-in-production")
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,
    SESSION_COOKIE_SAMESITE="Lax",
    PERMANENT_SESSION_LIFETIME=timedelta(days=7),
)

store, BOOT_REASON = initialize_store()
sns_service = SNSNotificationService(store.mode, AWS_REGION, SNS_TOPIC_ARN, store)


def current_user() -> dict[str, Any] | None:
    uid = session.get("user_id")
    if not uid:
        return None
    try:
        return store.get_user_by_id(uid)
    except Exception as exc:
        logger.error("Error loading current user: %s", exc)
        return None


@app.context_processor
def inject_globals() -> dict[str, Any]:
    user = current_user()
    unread_count = 0
    if user:
        try:
            notifs = store.list_notifications(user_id=user["user_id"], is_admin=(user.get("role") == "admin"))
            unread_count = sum(1 for n in notifs if not n.get("read"))
        except Exception:
            unread_count = 0
    return {
        "app_name": APP_NAME,
        "app_tagline": APP_TAGLINE,
        "app_mode": store.mode,
        "aws_region": AWS_REGION,
        "current_user": public_user(user),
        "unread_notifications": unread_count,
        "now_year": datetime.now().year,
    }


def login_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user:
            if request.path.startswith("/api/"):
                return jsonify({"error": "Authentication required. Please sign in."}), 401
            return redirect(url_for("auth_page", next=request.path))
        return fn(*args, **kwargs)

    return wrapper


def admin_required(fn):
    @wraps(fn)
    def wrapper(*args, **kwargs):
        user = current_user()
        if not user:
            if request.path.startswith("/api/"):
                return jsonify({"error": "Authentication required."}), 401
            return redirect(url_for("auth_page", next=request.path))
        if user.get("role") != "admin":
            if request.path.startswith("/api/"):
                return jsonify({"error": "Administrator access required."}), 403
            return redirect(url_for("index"))
        return fn(*args, **kwargs)

    return wrapper


# ==============================================================================
# HTML PAGE ROUTES
# ==============================================================================


@app.route("/")
def index():
    listings = [x for x in store.list_all("listings") if x.get("active", True)]
    featured = [x for x in listings if x.get("featured")][:6]
    dest_map: dict[str, dict[str, Any]] = {}
    for item in listings:
        dest = item.get("destination", "")
        if dest and dest not in dest_map:
            dest_map[dest] = {
                "name": dest,
                "country": item.get("country", ""),
                "image": item.get("image", "/static/images/dest-santorini.jpg"),
                "min_price": float(item.get("price", 0)),
                "count": 1,
            }
        elif dest:
            dest_map[dest]["count"] += 1
            dest_map[dest]["min_price"] = min(dest_map[dest]["min_price"], float(item.get("price", 0)))
    destinations = list(dest_map.values())[:5]
    return render_template("index.html", featured=featured, destinations=destinations, total_listings=len(listings))


@app.route("/explore")
def explore():
    return render_template("explore.html")


@app.route("/listing/<item_id>")
def listing_detail(item_id: str):
    item = store.get_listing(item_id)
    if not item:
        return render_template("explore.html", missing_notice=f"Listing '{item_id}' was not found."), 404
    reviews = store.list_reviews(item_id)
    tier_options = list(CABIN_MULTIPLIERS.get(item.get("type", "package"), {"Standard": 1.0}).items())
    in_wishlist = False
    user = current_user()
    if user:
        wishlist = store.list_itinerary(user["user_id"], kind="wishlist")
        in_wishlist = any(w.get("item_id") == item_id for w in wishlist)
    return render_template(
        "listing_detail.html",
        item=item,
        reviews=reviews,
        tier_options=tier_options,
        in_wishlist=in_wishlist,
        promos=list(PROMO_CODES.values()),
    )


@app.route("/bookings")
@login_required
def bookings_page():
    return render_template("bookings.html")


@app.route("/planner")
@login_required
def planner_page():
    return render_template("planner.html")


@app.route("/notifications")
@login_required
def notifications_page():
    return render_template("notifications.html")


@app.route("/admin")
@admin_required
def admin_page():
    return render_template("admin.html", table_names=DYNAMODB_TABLES, sns_topic_arn=SNS_TOPIC_ARN)


@app.route("/login")
def auth_page():
    if current_user():
        return redirect(url_for("index"))
    return render_template("auth.html", next_url=request.args.get("next", "/"))


# ==============================================================================
# REST API — AUTHENTICATION
# ==============================================================================


@app.route("/api/auth/register", methods=["POST"])
def api_register():
    payload = request.get_json(silent=True) or {}
    name = sanitize_text(payload.get("name"), 80)
    email = sanitize_text(payload.get("email"), 120).lower()
    phone = sanitize_text(payload.get("phone"), 30)
    password = payload.get("password") or ""

    if len(name) < 2:
        return jsonify({"error": "Please enter your full name (at least 2 characters)."}), 400
    if not is_valid_email(email):
        return jsonify({"error": "Please enter a valid email address."}), 400
    if len(password) < 6:
        return jsonify({"error": "Password must be at least 6 characters long."}), 400

    if store.get_user_by_email(email):
        return jsonify({"error": "An account with this email already exists."}), 409

    user = {
        "user_id": generate_id("USR"),
        "name": name,
        "email": email,
        "phone": phone,
        "role": "traveler",
        "password_hash": generate_password_hash(password),
        "preferred_currency": "USD",
        "created_at": utc_now_iso(),
    }
    store.create_user(user)
    session["user_id"] = user["user_id"]
    session.permanent = True

    sns_service.publish(
        event_type="WELCOME_USER",
        subject=f"Welcome to Travel Go, {name}!",
        message=f"Hi {name}, your Travel Go traveler account ({email}) is ready. Use WELCOME15 for 15% off your first booking!",
        user_id=user["user_id"],
    )
    return jsonify({"user": public_user(user), "message": "Account created successfully."}), 201


@app.route("/api/auth/login", methods=["POST"])
def api_login():
    payload = request.get_json(silent=True) or {}
    email = sanitize_text(payload.get("email"), 120).lower()
    password = payload.get("password") or ""

    if not email or not password:
        return jsonify({"error": "Email and password are required."}), 400

    user = store.get_user_by_email(email)
    if not user or not check_password_hash(user.get("password_hash", ""), password):
        return jsonify({"error": "Invalid email or password."}), 401

    session["user_id"] = user["user_id"]
    session.permanent = True
    return jsonify({"user": public_user(user), "message": f"Welcome back, {user['name']}!"})


@app.route("/api/auth/logout", methods=["POST"])
def api_logout():
    session.clear()
    return jsonify({"message": "Signed out successfully."})


@app.route("/api/auth/me", methods=["GET"])
def api_me():
    user = current_user()
    if not user:
        return jsonify({"authenticated": False, "user": None})
    return jsonify({"authenticated": True, "user": public_user(user)})


# ==============================================================================
# REST API — LISTINGS & DESTINATIONS (CRUD)
# ==============================================================================


@app.route("/api/destinations", methods=["GET"])
def api_destinations():
    listings = [x for x in store.list_all("listings") if x.get("active", True)]
    dest_map: dict[str, dict[str, Any]] = {}
    for item in listings:
        d = item.get("destination", "")
        if not d:
            continue
        if d not in dest_map:
            dest_map[d] = {
                "name": d,
                "country": item.get("country", ""),
                "region": item.get("region", ""),
                "image": item.get("image", "/static/images/dest-santorini.jpg"),
                "min_price": float(item.get("price", 0)),
                "count": 1,
            }
        else:
            dest_map[d]["count"] += 1
            dest_map[d]["min_price"] = min(dest_map[d]["min_price"], float(item.get("price", 0)))
    return jsonify({"destinations": sorted(dest_map.values(), key=lambda x: x["name"])})


@app.route("/api/listings", methods=["GET"])
def api_list_listings():
    include_inactive = request.args.get("include_inactive") == "true"
    user = current_user()
    is_admin = bool(user and user.get("role") == "admin")

    items = store.list_all("listings")
    if not (include_inactive and is_admin):
        items = [x for x in items if x.get("active", True)]

    item_type = sanitize_text(request.args.get("type", ""), 20).lower()
    if item_type and item_type != "all":
        items = [x for x in items if x.get("type") == item_type]

    destination = sanitize_text(request.args.get("destination", ""), 80).lower()
    if destination:
        items = [
            x
            for x in items
            if destination in x.get("destination", "").lower() or destination in x.get("country", "").lower()
        ]

    query = sanitize_text(request.args.get("q", ""), 100).lower()
    if query:
        items = [
            x
            for x in items
            if query in x.get("title", "").lower()
            or query in x.get("destination", "").lower()
            or query in x.get("country", "").lower()
            or query in x.get("summary", "").lower()
            or query in x.get("provider", "").lower()
        ]

    max_price = request.args.get("max_price")
    if max_price:
        try:
            mp = float(max_price)
            items = [x for x in items if float(x.get("price", 0)) <= mp]
        except ValueError:
            pass

    if request.args.get("featured") == "true":
        items = [x for x in items if x.get("featured")]

    sort_by = request.args.get("sort", "featured")
    if sort_by == "price_asc":
        items.sort(key=lambda x: float(x.get("price", 0)))
    elif sort_by == "price_desc":
        items.sort(key=lambda x: float(x.get("price", 0)), reverse=True)
    elif sort_by == "rating":
        items.sort(key=lambda x: float(x.get("rating", 0)), reverse=True)
    else:
        items.sort(key=lambda x: (bool(x.get("featured")), float(x.get("rating", 0))), reverse=True)

    return jsonify({"listings": items, "count": len(items)})


@app.route("/api/listings/<item_id>", methods=["GET"])
def api_get_listing(item_id: str):
    item = store.get_listing(item_id)
    if not item:
        return jsonify({"error": "Listing not found."}), 404
    reviews = store.list_reviews(item_id)
    return jsonify({"listing": item, "reviews": reviews})


@app.route("/api/listings", methods=["POST"])
@admin_required
def api_create_listing():
    payload = request.get_json(silent=True) or {}
    item_type = sanitize_text(payload.get("type"), 20).lower()
    if item_type not in ALLOWED_LISTING_TYPES:
        return jsonify({"error": "Type must be package, hotel, or flight."}), 400

    title = sanitize_text(payload.get("title"), 120)
    destination = sanitize_text(payload.get("destination"), 80)
    country = sanitize_text(payload.get("country"), 80)
    if not title or not destination or not country:
        return jsonify({"error": "Title, destination, and country are required."}), 400

    try:
        price = float(payload.get("price", 0))
        available_slots = int(payload.get("available_slots", 10))
    except (TypeError, ValueError):
        return jsonify({"error": "Price and available slots must be valid numbers."}), 400

    if price <= 0 or available_slots < 0:
        return jsonify({"error": "Price must be > 0 and slots cannot be negative."}), 400

    prefix_map = {"package": "PKG", "hotel": "HTL", "flight": "FLT"}
    default_img = {
        "package": "/static/images/dest-santorini.jpg",
        "hotel": "/static/images/dest-santorini.jpg",
        "flight": "/static/images/hero-banner.jpg",
    }

    highlights = payload.get("highlights")
    if isinstance(highlights, str):
        highlights = [h.strip() for h in highlights.split("\n") if h.strip()]
    elif not isinstance(highlights, list):
        highlights = []

    item = {
        "item_id": generate_id(prefix_map[item_type]),
        "type": item_type,
        "title": title,
        "destination": destination,
        "country": country,
        "region": sanitize_text(payload.get("region") or "Global", 60),
        "price": round(price, 2),
        "original_price": round(float(payload.get("original_price") or price * 1.15), 2),
        "duration": sanitize_text(payload.get("duration") or ("Per Night" if item_type == "hotel" else "4 Days / 3 Nights"), 60),
        "duration_nights": max(1, int(payload.get("duration_nights") or 3)),
        "rating": 5.0,
        "review_count": 0,
        "available_slots": available_slots,
        "total_slots": max(available_slots, int(payload.get("total_slots") or available_slots)),
        "featured": bool(payload.get("featured", False)),
        "active": bool(payload.get("active", True)),
        "image": sanitize_text(payload.get("image") or default_img[item_type], 250),
        "badge": sanitize_text(payload.get("badge") or "New", 40),
        "summary": sanitize_text(payload.get("summary"), 600),
        "highlights": highlights,
        "itinerary_days": [],
        "provider": sanitize_text(payload.get("provider") or "Travel Go Curated", 80),
        "created_at": utc_now_iso(),
    }
    store.create_listing(item)
    return jsonify({"listing": item, "message": "Listing created successfully."}), 201


@app.route("/api/listings/<item_id>", methods=["PUT"])
@admin_required
def api_update_listing(item_id: str):
    existing = store.get_listing(item_id)
    if not existing:
        return jsonify({"error": "Listing not found."}), 404

    payload = request.get_json(silent=True) or {}
    updates: dict[str, Any] = {}
    for field in ("title", "destination", "country", "region", "duration", "badge", "summary", "image", "provider"):
        if field in payload:
            updates[field] = sanitize_text(payload[field], 600 if field == "summary" else 200)

    if "type" in payload and str(payload["type"]).lower() in ALLOWED_LISTING_TYPES:
        updates["type"] = str(payload["type"]).lower()
    if "price" in payload:
        try:
            val = float(payload["price"])
            if val <= 0:
                return jsonify({"error": "Price must be greater than zero."}), 400
            updates["price"] = round(val, 2)
        except (TypeError, ValueError):
            return jsonify({"error": "Invalid price value."}), 400
    if "available_slots" in payload:
        try:
            val = int(payload["available_slots"])
            if val < 0:
                return jsonify({"error": "Available slots cannot be negative."}), 400
            updates["available_slots"] = val
        except (TypeError, ValueError):
            return jsonify({"error": "Invalid available slots value."}), 400
    if "featured" in payload:
        updates["featured"] = bool(payload["featured"])
    if "active" in payload:
        updates["active"] = bool(payload["active"])
    if "highlights" in payload:
        h = payload["highlights"]
        if isinstance(h, str):
            updates["highlights"] = [x.strip() for x in h.split("\n") if x.strip()]
        elif isinstance(h, list):
            updates["highlights"] = [sanitize_text(x, 200) for x in h if str(x).strip()]

    updated = store.update_listing(item_id, updates)
    return jsonify({"listing": updated, "message": "Listing updated successfully."})


@app.route("/api/listings/<item_id>", methods=["DELETE"])
@admin_required
def api_delete_listing(item_id: str):
    if not store.delete_listing(item_id):
        return jsonify({"error": "Listing not found."}), 404
    return jsonify({"message": "Listing deleted successfully."})


# ==============================================================================
# REST API — PROMO VALIDATION
# ==============================================================================


@app.route("/api/promos/validate", methods=["POST"])
def api_validate_promo():
    payload = request.get_json(silent=True) or {}
    item_id = sanitize_text(payload.get("item_id"), 60)
    code = sanitize_text(payload.get("promo_code"), 30).upper()
    travelers = max(1, min(int(payload.get("travelers") or 1), 15))
    tier = sanitize_text(payload.get("tier"), 40)
    check_in = sanitize_text(payload.get("check_in"), 20)
    check_out = sanitize_text(payload.get("check_out"), 20)

    listing = store.get_listing(item_id)
    if not listing:
        return jsonify({"error": "Listing not found."}), 404

    quote = calculate_fare(listing, travelers, tier, check_in, check_out, code)
    if code and not quote["promo"]:
        promo = PROMO_CODES.get(code)
        if not promo:
            return jsonify({"valid": False, "error": f"Promo code '{code}' is invalid.", "quote": quote}), 400
        if listing["type"] not in promo["applies_to"]:
            return jsonify({"valid": False, "error": f"'{code}' applies only to {', '.join(promo['applies_to'])}.", "quote": quote}), 400
        return jsonify({"valid": False, "error": f"Minimum subtotal of ${promo['min_subtotal']:.0f} required for '{code}'.", "quote": quote}), 400

    return jsonify({"valid": bool(quote["promo"]), "quote": quote})


# ==============================================================================
# REST API — BOOKINGS (CRUD + SNS NOTIFICATIONS)
# ==============================================================================


@app.route("/api/bookings", methods=["GET"])
@login_required
def api_list_bookings():
    user = current_user()
    assert user is not None
    is_admin = user.get("role") == "admin"
    scope = request.args.get("scope", "mine")
    bookings = store.list_bookings(user_id=None if (is_admin and scope == "all") else user["user_id"])
    status_filter = sanitize_text(request.args.get("status"), 20).lower()
    if status_filter and status_filter != "all":
        bookings = [b for b in bookings if b.get("status") == status_filter]
    return jsonify({"bookings": bookings, "count": len(bookings)})


@app.route("/api/bookings/<booking_id>", methods=["GET"])
@login_required
def api_get_booking(booking_id: str):
    user = current_user()
    assert user is not None
    booking = store.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    if booking["user_id"] != user["user_id"] and user.get("role") != "admin":
        return jsonify({"error": "Forbidden."}), 403
    return jsonify({"booking": booking})


@app.route("/api/bookings", methods=["POST"])
@login_required
def api_create_booking():
    user = current_user()
    assert user is not None
    payload = request.get_json(silent=True) or {}

    item_id = sanitize_text(payload.get("item_id"), 60)
    listing = store.get_listing(item_id)
    if not listing or not listing.get("active", True):
        return jsonify({"error": "Selected travel option is no longer available."}), 404

    check_in = sanitize_text(payload.get("check_in"), 20)
    check_out = sanitize_text(payload.get("check_out"), 20)
    dt_in = parse_date(check_in)
    if not dt_in:
        return jsonify({"error": "Please select a valid travel / check-in date."}), 400
    if dt_in.date() < datetime.now().date():
        return jsonify({"error": "Travel date cannot be in the past."}), 400

    if listing["type"] == "hotel":
        dt_out = parse_date(check_out)
        if not dt_out or dt_out <= dt_in:
            dt_out = dt_in + timedelta(days=max(1, int(listing.get("duration_nights", 2))))
            check_out = dt_out.strftime("%Y-%m-%d")
    elif not check_out:
        nights = max(1, int(listing.get("duration_nights", 1)))
        check_out = (dt_in + timedelta(days=nights if listing["type"] == "package" else 0)).strftime("%Y-%m-%d")

    try:
        travelers = int(payload.get("travelers", 1))
    except (TypeError, ValueError):
        return jsonify({"error": "Travelers count must be a valid integer."}), 400

    if travelers < 1 or travelers > 12:
        return jsonify({"error": "Travelers count must be between 1 and 12."}), 400

    available = int(listing.get("available_slots", 0))
    if travelers > available:
        return jsonify({"error": f"Only {available} slot(s) remaining for this listing."}), 409

    tier = sanitize_text(payload.get("tier"), 40)
    promo_code = sanitize_text(payload.get("promo_code"), 30).upper()
    special_requests = sanitize_text(payload.get("special_requests"), 400)
    contact_phone = sanitize_text(payload.get("phone") or user.get("phone"), 30)

    quote = calculate_fare(listing, travelers, tier, check_in, check_out, promo_code)
    now = utc_now_iso()
    booking = {
        "booking_id": generate_id("BKG"),
        "pnr": generate_pnr(),
        "user_id": user["user_id"],
        "user_name": user["name"],
        "user_email": user["email"],
        "contact_phone": contact_phone,
        "item_id": listing["item_id"],
        "item_type": listing["type"],
        "item_title": listing["title"],
        "destination": f"{listing['destination']}, {listing['country']}",
        "image": listing.get("image", ""),
        "check_in": check_in,
        "check_out": check_out,
        "travelers": travelers,
        "tier": quote["tier"],
        "unit_label": quote["unit_label"],
        "special_requests": special_requests,
        "promo_code": quote["promo"]["code"] if quote["promo"] else "",
        "subtotal": quote["subtotal"],
        "discount": quote["discount"],
        "taxes": quote["taxes"],
        "total_amount": quote["total_amount"],
        "refund_amount": 0.0,
        "status": "confirmed",
        "payment_status": "paid",
        "created_at": now,
        "updated_at": now,
    }

    # Persist booking and decrement available slots
    store.create_booking(booking)
    store.update_listing(item_id, {"available_slots": max(0, available - travelers)})

    # Trigger Amazon SNS notification (or simulated local SNS log)
    notif = sns_service.publish(
        event_type="BOOKING_CONFIRMED",
        subject=f"Booking Confirmed — {listing['title']} ({booking['pnr']})",
        message=(
            f"Hi {user['name']}, your {listing['type']} booking {booking['booking_id']} (PNR: {booking['pnr']}) "
            f"to {booking['destination']} is CONFIRMED.\n"
            f"Dates: {check_in} to {check_out} | Travelers: {travelers} ({quote['tier']})\n"
            f"Total Paid: ${quote['total_amount']:,.2f}"
        ),
        user_id=user["user_id"],
        metadata={"booking_id": booking["booking_id"], "pnr": booking["pnr"]},
    )

    return jsonify({"booking": booking, "notification": notif, "message": f"Booking confirmed! PNR: {booking['pnr']}"}), 201


@app.route("/api/bookings/<booking_id>", methods=["PUT"])
@login_required
def api_update_booking(booking_id: str):
    user = current_user()
    assert user is not None
    booking = store.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404

    is_admin = user.get("role") == "admin"
    if booking["user_id"] != user["user_id"] and not is_admin:
        return jsonify({"error": "Forbidden."}), 403

    payload = request.get_json(silent=True) or {}
    updates: dict[str, Any] = {"updated_at": utc_now_iso()}

    if "special_requests" in payload:
        updates["special_requests"] = sanitize_text(payload["special_requests"], 400)

    if "check_in" in payload:
        dt_in = parse_date(sanitize_text(payload["check_in"], 20))
        if not dt_in:
            return jsonify({"error": "Invalid check-in date."}), 400
        updates["check_in"] = dt_in.strftime("%Y-%m-%d")

    if "check_out" in payload and payload["check_out"]:
        dt_out = parse_date(sanitize_text(payload["check_out"], 20))
        if not dt_out:
            return jsonify({"error": "Invalid check-out date."}), 400
        updates["check_out"] = dt_out.strftime("%Y-%m-%d")

    # Adjust price and inventory if traveler count changes (only if not cancelled)
    if "travelers" in payload and booking["status"] != "cancelled":
        try:
            new_travelers = int(payload["travelers"])
        except (TypeError, ValueError):
            return jsonify({"error": "Invalid travelers count."}), 400
        if new_travelers < 1 or new_travelers > 12:
            return jsonify({"error": "Travelers must be between 1 and 12."}), 400

        delta = new_travelers - int(booking["travelers"])
        listing = store.get_listing(booking["item_id"])
        if listing:
            if delta > 0 and delta > int(listing.get("available_slots", 0)):
                return jsonify({"error": f"Only {listing.get('available_slots', 0)} additional slot(s) available."}), 409
            quote = calculate_fare(
                listing,
                new_travelers,
                booking.get("tier", "Standard"),
                updates.get("check_in", booking["check_in"]),
                updates.get("check_out", booking["check_out"]),
                booking.get("promo_code", ""),
            )
            updates.update(
                {
                    "travelers": new_travelers,
                    "subtotal": quote["subtotal"],
                    "discount": quote["discount"],
                    "taxes": quote["taxes"],
                    "total_amount": quote["total_amount"],
                    "unit_label": quote["unit_label"],
                }
            )
            store.update_listing(listing["item_id"], {"available_slots": max(0, int(listing.get("available_slots", 0)) - delta)})

    # Admin status management
    if "status" in payload and is_admin:
        new_status = sanitize_text(payload["status"], 20).lower()
        if new_status not in ALLOWED_BOOKING_STATUSES:
            return jsonify({"error": f"Status must be one of {sorted(ALLOWED_BOOKING_STATUSES)}."}), 400
        updates["status"] = new_status
        if new_status == "cancelled" and booking["status"] != "cancelled":
            refund = round(float(booking["total_amount"]) * 0.9, 2)
            updates["refund_amount"] = refund
            updates["payment_status"] = "refunded"
            listing = store.get_listing(booking["item_id"])
            if listing:
                store.update_listing(
                    listing["item_id"],
                    {"available_slots": int(listing.get("available_slots", 0)) + int(booking["travelers"])},
                )

    updated = store.update_booking(booking_id, updates)
    assert updated is not None

    notif = sns_service.publish(
        event_type="BOOKING_UPDATED",
        subject=f"Booking Updated — {updated['item_title']} ({updated['pnr']})",
        message=(
            f"Booking {updated['booking_id']} (PNR: {updated['pnr']}) has been updated.\n"
            f"Status: {updated['status'].upper()} | Dates: {updated['check_in']} to {updated['check_out']} | "
            f"Travelers: {updated['travelers']} | Total: ${float(updated['total_amount']):,.2f}"
        ),
        user_id=updated["user_id"],
        metadata={"booking_id": booking_id, "status": updated["status"]},
    )
    return jsonify({"booking": updated, "notification": notif, "message": "Booking updated successfully."})


@app.route("/api/bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def api_cancel_booking(booking_id: str):
    user = current_user()
    assert user is not None
    booking = store.get_booking(booking_id)
    if not booking:
        return jsonify({"error": "Booking not found."}), 404
    if booking["user_id"] != user["user_id"] and user.get("role") != "admin":
        return jsonify({"error": "Forbidden."}), 403
    if booking["status"] == "cancelled":
        return jsonify({"error": "Booking is already cancelled."}), 400
    if booking["status"] == "completed":
        return jsonify({"error": "Completed trips cannot be cancelled."}), 400

    # Flexible Travel Go refund policy: 90% refund > 7 days out, 70% within 7 days
    dt_in = parse_date(booking.get("check_in", ""))
    days_until = (dt_in.date() - datetime.now().date()).days if dt_in else 10
    refund_rate = 0.90 if days_until >= 7 else 0.70
    refund_amount = round(float(booking.get("total_amount", 0)) * refund_rate, 2)

    updated = store.update_booking(
        booking_id,
        {
            "status": "cancelled",
            "payment_status": "refund_initiated",
            "refund_amount": refund_amount,
            "updated_at": utc_now_iso(),
        },
    )

    # Restore inventory slots
    listing = store.get_listing(booking["item_id"])
    if listing:
        store.update_listing(
            listing["item_id"],
            {"available_slots": int(listing.get("available_slots", 0)) + int(booking.get("travelers", 1))},
        )

    notif = sns_service.publish(
        event_type="BOOKING_CANCELLED",
        subject=f"Booking Cancelled — {booking['item_title']} ({booking['pnr']})",
        message=(
            f"Your booking {booking_id} (PNR: {booking['pnr']}) has been cancelled. "
            f"Estimated refund ({int(refund_rate * 100)}%): ${refund_amount:,.2f} (5–7 business days)."
        ),
        user_id=booking["user_id"],
        metadata={"booking_id": booking_id, "refund_amount": refund_amount},
    )
    return jsonify(
        {
            "booking": updated,
            "notification": notif,
            "message": f"Booking cancelled. Estimated refund: ${refund_amount:,.2f}.",
        }
    )


@app.route("/api/bookings/<booking_id>", methods=["DELETE"])
@admin_required
def api_delete_booking(booking_id: str):
    if not store.delete_booking(booking_id):
        return jsonify({"error": "Booking not found."}), 404
    return jsonify({"message": "Booking record removed."})


# ==============================================================================
# REST API — REVIEWS
# ==============================================================================


@app.route("/api/listings/<item_id>/reviews", methods=["GET"])
def api_get_reviews(item_id: str):
    return jsonify({"reviews": store.list_reviews(item_id)})


@app.route("/api/listings/<item_id>/reviews", methods=["POST"])
@login_required
def api_add_review(item_id: str):
    user = current_user()
    assert user is not None
    listing = store.get_listing(item_id)
    if not listing:
        return jsonify({"error": "Listing not found."}), 404

    payload = request.get_json(silent=True) or {}
    comment = sanitize_text(payload.get("comment"), 600)
    try:
        rating = int(payload.get("rating", 5))
    except (TypeError, ValueError):
        rating = 5
    rating = max(1, min(rating, 5))

    if len(comment) < 5:
        return jsonify({"error": "Please write a short review (at least 5 characters)."}), 400

    review = {
        "item_id": item_id,
        "review_id": generate_id("REV"),
        "user_id": user["user_id"],
        "user_name": user["name"],
        "rating": rating,
        "comment": comment,
        "created_at": utc_now_iso(),
    }
    store.create_review(review)

    all_reviews = store.list_reviews(item_id)
    avg_rating = round(sum(float(r.get("rating", 5)) for r in all_reviews) / max(len(all_reviews), 1), 1)
    store.update_listing(item_id, {"rating": avg_rating, "review_count": len(all_reviews)})

    return jsonify({"review": review, "rating": avg_rating, "review_count": len(all_reviews), "message": "Thank you for your review!"}), 201


# ==============================================================================
# REST API — WISHLIST & TRIP ITINERARY PLANNER
# ==============================================================================


@app.route("/api/wishlist", methods=["GET"])
@login_required
def api_get_wishlist():
    user = current_user()
    assert user is not None
    return jsonify({"wishlist": store.list_itinerary(user["user_id"], kind="wishlist")})


@app.route("/api/wishlist/<item_id>", methods=["POST"])
@login_required
def api_add_wishlist(item_id: str):
    user = current_user()
    assert user is not None
    listing = store.get_listing(item_id)
    if not listing:
        return jsonify({"error": "Listing not found."}), 404
    entry = {
        "user_id": user["user_id"],
        "entry_id": f"WISH-{item_id}",
        "kind": "wishlist",
        "item_id": item_id,
        "title": listing["title"],
        "destination": f"{listing['destination']}, {listing['country']}",
        "price": float(listing.get("price", 0)),
        "image": listing.get("image", ""),
        "item_type": listing.get("type", "package"),
        "created_at": utc_now_iso(),
    }
    store.put_itinerary(entry)
    return jsonify({"entry": entry, "message": "Saved to your wishlist."}), 201


@app.route("/api/wishlist/<item_id>", methods=["DELETE"])
@login_required
def api_remove_wishlist(item_id: str):
    user = current_user()
    assert user is not None
    store.delete_itinerary(user["user_id"], f"WISH-{item_id}")
    return jsonify({"message": "Removed from wishlist."})


@app.route("/api/itinerary", methods=["GET"])
@login_required
def api_get_itinerary():
    user = current_user()
    assert user is not None
    return jsonify({"items": store.list_itinerary(user["user_id"], kind="plan")})


@app.route("/api/itinerary", methods=["POST"])
@login_required
def api_create_itinerary():
    user = current_user()
    assert user is not None
    payload = request.get_json(silent=True) or {}
    title = sanitize_text(payload.get("title"), 120)
    if not title:
        return jsonify({"error": "Activity title is required."}), 400
    entry = {
        "user_id": user["user_id"],
        "entry_id": generate_id("PLAN"),
        "kind": "plan",
        "trip_name": sanitize_text(payload.get("trip_name") or "My Trip", 80),
        "day_label": sanitize_text(payload.get("day_label") or "Day 1", 30),
        "time": sanitize_text(payload.get("time") or "09:00", 15),
        "title": title,
        "notes": sanitize_text(payload.get("notes"), 400),
        "completed": False,
        "created_at": utc_now_iso(),
    }
    store.put_itinerary(entry)
    return jsonify({"item": entry, "message": "Added to itinerary."}), 201


@app.route("/api/itinerary/<entry_id>", methods=["PUT"])
@login_required
def api_update_itinerary(entry_id: str):
    user = current_user()
    assert user is not None
    payload = request.get_json(silent=True) or {}
    updates: dict[str, Any] = {}
    for field in ("trip_name", "day_label", "time", "title", "notes"):
        if field in payload:
            updates[field] = sanitize_text(payload[field], 400 if field == "notes" else 120)
    if "completed" in payload:
        updates["completed"] = bool(payload["completed"])
    updated = store.update_itinerary(user["user_id"], entry_id, updates)
    if not updated:
        return jsonify({"error": "Itinerary item not found."}), 404
    return jsonify({"item": updated, "message": "Itinerary updated."})


@app.route("/api/itinerary/<entry_id>", methods=["DELETE"])
@login_required
def api_delete_itinerary(entry_id: str):
    user = current_user()
    assert user is not None
    if not store.delete_itinerary(user["user_id"], entry_id):
        return jsonify({"error": "Itinerary item not found."}), 404
    return jsonify({"message": "Itinerary item deleted."})


# ==============================================================================
# REST API — NOTIFICATIONS (SNS), ADMIN STATS & HEALTH
# ==============================================================================


@app.route("/api/notifications", methods=["GET"])
@login_required
def api_notifications():
    user = current_user()
    assert user is not None
    notifs = store.list_notifications(user_id=user["user_id"], is_admin=(user.get("role") == "admin"))
    unread = sum(1 for n in notifs if not n.get("read"))
    return jsonify({"notifications": notifs, "unread_count": unread, "mode": store.mode})


@app.route("/api/notifications/mark-read", methods=["POST"])
@login_required
def api_mark_read():
    user = current_user()
    assert user is not None
    count = store.mark_notifications_read(user["user_id"], is_admin=(user.get("role") == "admin"))
    return jsonify({"updated": count, "message": f"Marked {count} notification(s) as read."})


@app.route("/api/admin/broadcast", methods=["POST"])
@admin_required
def api_admin_broadcast():
    payload = request.get_json(silent=True) or {}
    subject = sanitize_text(payload.get("subject"), 100)
    message = sanitize_text(payload.get("message"), 1000)
    event_type = sanitize_text(payload.get("event_type") or "TRAVEL_ADVISORY", 40).upper()
    if not subject or not message:
        return jsonify({"error": "Subject and message are required."}), 400

    notif = sns_service.publish(
        event_type=event_type,
        subject=subject,
        message=message,
        user_id="ALL",
    )
    return jsonify({"notification": notif, "message": "Advisory broadcast dispatched."}), 201


@app.route("/api/admin/stats", methods=["GET"])
@admin_required
def api_admin_stats():
    listings = store.list_all("listings")
    bookings = store.list_bookings()
    users = store.list_all("users")
    notifications = store.list_notifications(is_admin=True)

    active_bookings = [b for b in bookings if b.get("status") != "cancelled"]
    total_revenue = round(sum(float(b.get("total_amount", 0)) for b in active_bookings), 2)

    by_type = {"package": 0.0, "hotel": 0.0, "flight": 0.0}
    count_by_type = {"package": 0, "hotel": 0, "flight": 0}
    for b in active_bookings:
        t = b.get("item_type", "package")
        by_type[t] = round(by_type.get(t, 0.0) + float(b.get("total_amount", 0)), 2)
        count_by_type[t] = count_by_type.get(t, 0) + 1

    status_counts = {s: sum(1 for b in bookings if b.get("status") == s) for s in ALLOWED_BOOKING_STATUSES}

    return jsonify(
        {
            "kpis": {
                "total_revenue": total_revenue,
                "total_bookings": len(bookings),
                "active_bookings": len(active_bookings),
                "total_listings": len(listings),
                "total_travelers": sum(1 for u in users if u.get("role") == "traveler"),
                "notifications_sent": len(notifications),
            },
            "revenue_by_type": by_type,
            "bookings_by_type": count_by_type,
            "status_counts": status_counts,
            "mode": store.mode,
            "health": store.health(),
            "sns": {
                "mode": "aws_sns" if (store.mode == "aws" and SNS_TOPIC_ARN) else "local_simulated",
                "topic_configured": bool(SNS_TOPIC_ARN),
                "topic_arn_preview": SNS_TOPIC_ARN if SNS_TOPIC_ARN else "Not configured (Local Simulation active)",
            },
            "boot_reason": BOOT_REASON,
        }
    )


@app.route("/api/health", methods=["GET"])
def api_health():
    return jsonify(
        {
            "status": "ok",
            "app": APP_NAME,
            "mode": store.mode,
            "boot_reason": BOOT_REASON,
            "aws_region": AWS_REGION,
            "sns_configured": bool(SNS_TOPIC_ARN),
            "storage": store.health(),
            "timestamp": utc_now_iso(),
        }
    )


# ==============================================================================
# ERROR HANDLERS
# ==============================================================================


@app.errorhandler(404)
def handle_404(err):
    if request.path.startswith("/api/"):
        return jsonify({"error": "Endpoint not found."}), 404
    return render_template("explore.html", missing_notice="The page you were looking for could not be found."), 404


@app.errorhandler(500)
def handle_500(err):
    logger.exception("Internal server error: %s", err)
    if request.path.startswith("/api/"):
        return jsonify({"error": "Internal server error. Please try again."}), 500
    return render_template("index.html", featured=[], destinations=[], total_listings=0), 500


if __name__ == "__main__":
    host = os.getenv("HOST", "127.0.0.1")
    port = int(os.getenv("PORT", "5000"))
    debug = os.getenv("FLASK_DEBUG", "false").lower() == "true"
    logger.info("Starting %s on http://%s:%d [mode=%s]", APP_NAME, host, port, store.mode)
    app.run(host=host, port=port, debug=debug)
