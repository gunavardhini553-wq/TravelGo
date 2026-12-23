# Travel Go: Cloud-Based Travel Booking Platform

A full-stack, responsive travel booking web application built with **Python (Flask)**, **Boto3**, **HTML5/CSS3/JavaScript**, and architected for **Amazon DynamoDB**, **Amazon SNS**, **AWS IAM Roles (Instance Profiles)**, and **Amazon EC2**.

---

## 1. Project Overview

**Travel Go** unifies holiday package curation, boutique hotel reservations, and flight bookings inside a single cloud-native platform. Travelers can search, compare, wishlist, book trips with promo codes and instant PNR e-tickets, manage day-by-day itineraries, leave reviews, and receive automated alerts. Travel administrators operate a dedicated console for inventory CRUD, booking lifecycle updates, revenue analytics, SNS advisory broadcasts, and AWS health diagnostics.

## 2. Problem Statement

Modern travelers struggle with fragmented booking workflows across separate portals for flights, hotels, and tour packages—resulting in inconsistent pricing, manual itinerary tracking, opaque availability, and delayed booking notifications. Travel Go solves this by delivering a unified, scalable, role-based cloud booking platform backed by Amazon DynamoDB for low-latency persistence, Amazon SNS for event-driven notifications, and least-privilege AWS IAM Instance Profiles on Amazon EC2.

## 3. Key Features

- **Unified Discovery & Search (`/`, `/explore`)**: Live API filtering across **Holiday Packages**, **Boutique Hotels**, and **Flights** by keyword, destination, max budget, and sort order.
- **Interactive Booking Engine (`/listing/<item_id>`)**: Dynamic fare calculation (travelers, nights/rooms, cabin/room tier multipliers), server-side promo code validation (`TRAVELGO10`, `WELCOME15`, `FLYHIGH50`), 8% taxes/protection calculation, atomic slot decrement, and instant PNR generation.
- **My Trips & Printable E-Tickets (`/bookings`)**: Status filtering (`confirmed`, `pending`, `completed`, `cancelled`), printable boarding/booking receipt modal, booking modification (dates, travelers, special requests), and cancellation with policy-based refund estimates (90% ≥ 7 days, 70% < 7 days) + automatic slot restoration.
- **Trip Planner & Wishlist (`/planner`)**: Persistent day-by-day activity checklist (Create, Toggle Complete, Delete) and saved wishlist escapes.
- **SNS Alerts Center (`/notifications`)**: Real-time log of `BOOKING_CONFIRMED`, `BOOKING_UPDATED`, `BOOKING_CANCELLED`, `WELCOME_USER`, and `TRAVEL_ADVISORY` notifications with delivery mode badges (`aws_sns` vs `local_simulated`).
- **Traveler Reviews**: Verified star ratings and reviews that dynamically recalculate listing averages.
- **Admin Operations Console (`/admin`)**: KPI summary cards, revenue-by-category visual bar chart, full Travel Inventory **CRUD**, all-bookings status manager, Amazon SNS Advisory Broadcaster, and live AWS/IAM diagnostics.
- **Seamless Dual Mode**: Runs immediately in **Local Demo Mode** (`instance/demo_data.json` + simulated SNS) when AWS credentials are unavailable, and automatically integrates **Amazon DynamoDB + Amazon SNS** in **AWS Live Mode** via Boto3's default credential chain.

### Demo Accounts (Local Demo Mode)
| Role | Email | Password |
|---|---|---|
| **Traveler** | `traveler@travelgo.com` | `Travel@123` |
| **Admin** | `admin@travelgo.com` | `Admin@123` |

## 4. Technology Stack

- **Backend**: Python 3.10+, Flask 3.1, Werkzeug Security, Gunicorn (production WSGI)
- **AWS SDK**: Boto3 / Botocore (default credential provider chain)
- **Frontend**: HTML5, CSS3 (custom responsive editorial design system), Vanilla JavaScript (ES6 Fetch API)
- **Database**: Amazon DynamoDB (AWS Mode) / Persistent Thread-Safe JSON (Local Demo Mode)
- **Notifications**: Amazon SNS (AWS Mode) / Local Simulated Event Log (Local Demo Mode)
- **Cloud Hosting**: Amazon EC2 (Linux)
- **Access Management**: AWS IAM Role & EC2 Instance Profile (least privilege)

## 5. Project Folder Structure

```text
Travel go/
├── app.py                        # Single-file Flask backend, DynamoDB/SNS integration & local store
├── requirements.txt              # Python dependencies
├── .env.example                  # Non-secret environment configuration template
├── .gitignore
├── README.md                     # Documentation & AWS EC2 deployment guide
├── aws/
│   ├── iam-policy.json           # Least-privilege IAM policy for EC2 Instance Profile
│   └── create-dynamodb-tables.sh # AWS CLI script to provision all 6 tables + SNS topic
├── templates/
│   ├── base.html                 # Shared layout, navigation & footer
│   ├── index.html                # Editorial hero, search capsule & featured listings
│   ├── explore.html              # Full catalog with live API filters
│   ├── listing_detail.html       # Detail view, booking widget, promo check & reviews
│   ├── bookings.html             # My Trips, printable E-Ticket & Modify/Cancel modals
│   ├── planner.html              # Trip itinerary checklist & saved wishlist
│   ├── notifications.html        # SNS notification center
│   ├── admin.html                # Admin KPI dashboard, CRUD, bookings & SNS broadcaster
│   └── auth.html                 # Sign In / Register with quick demo login buttons
├── static/
│   ├── css/style.css             # Responsive coastal editorial design system
│   ├── js/script.js              # Shared API client, cards, wishlist & toast helpers
│   └── images/                   # Generated travel photography assets (.jpg)
└── instance/
    └── demo_data.json            # Auto-seeded persistent local database (created on first run)
```

## 6. Application Architecture

```mermaid
flowchart LR
  User["Traveler / Admin Browser"] -->|HTTP/HTTPS| EC2["Amazon EC2 (Gunicorn + Flask app.py)"]
  EC2 -->|IAM Instance Profile| DDB["Amazon DynamoDB (6 Tables)"]
  EC2 -->|IAM Instance Profile| SNS["Amazon SNS Topic"]
  SNS -->|Email / SMS / Webhook| Sub["Traveler Subscribers"]
  EC2 -.->|Local Demo Fallback| Local["instance/demo_data.json + Simulated SNS"]
```

## 7. Amazon DynamoDB Table Design

| Table Name (Env Var) | Partition Key | Sort Key | Billing Mode | Purpose |
|---|---|---|---|---|
| `TravelGoUsers` (`DYNAMODB_USERS_TABLE`) | `user_id` (S) | — | PAY_PER_REQUEST | Traveler & admin accounts (password hashes, roles) |
| `TravelGoListings` (`DYNAMODB_LISTINGS_TABLE`) | `item_id` (S) | — | PAY_PER_REQUEST | Packages, hotels & flights inventory, pricing, slots |
| `TravelGoBookings` (`DYNAMODB_BOOKINGS_TABLE`) | `booking_id` (S) | — | PAY_PER_REQUEST | Bookings, PNRs, dates, fare breakdown, status |
| `TravelGoItinerary` (`DYNAMODB_ITINERARY_TABLE`) | `user_id` (S) | `entry_id` (S) | PAY_PER_REQUEST | Personal wishlist & day-by-day itinerary items |
| `TravelGoReviews` (`DYNAMODB_REVIEWS_TABLE`) | `item_id` (S) | `review_id` (S) | PAY_PER_REQUEST | Traveler reviews & ratings per listing |
| `TravelGoNotifications` (`DYNAMODB_NOTIFICATIONS_TABLE`) | `notification_id` (S) | — | PAY_PER_REQUEST | Audit log of published / simulated SNS alerts |

Run the provisioning script to create all 6 tables and the SNS topic:
```bash
chmod +x aws/create-dynamodb-tables.sh
AWS_REGION=us-east-1 ./aws/create-dynamodb-tables.sh
```

## 8. IAM Role & Permission Requirements

Travel Go **never hardcodes AWS credentials** and **never requests `AWS_ACCESS_KEY_ID` or `AWS_SECRET_ACCESS_KEY`**.

1. In **AWS IAM**, create a policy using [`aws/iam-policy.json`](aws/iam-policy.json) (replace `<AWS_REGION>` and `<ACCOUNT_ID>`).
2. Create an **IAM Role** with **Trusted Entity = EC2** and attach that least-privilege policy (`dynamodb:DescribeTable/GetItem/PutItem/UpdateItem/DeleteItem/Query/Scan` scoped to the 6 `TravelGo*` tables, and `sns:Publish` scoped to `TravelGoNotifications`).
3. Attach the IAM Role (Instance Profile) to your EC2 instance under **Actions → Security → Modify IAM role**.

## 9. Amazon SNS Topic Configuration

1. Create a **Standard** SNS topic named `TravelGoNotifications` in your chosen region (created automatically by `aws/create-dynamodb-tables.sh`).
2. Add subscriptions (e.g., Email) and confirm them in the subscriber inbox.
3. Set `SNS_TOPIC_ARN` in the EC2 environment to the topic ARN.
4. Events published automatically:
   - `WELCOME_USER` (new registration)
   - `BOOKING_CONFIRMED` (new booking with PNR & total)
   - `BOOKING_UPDATED` (modified dates/travelers or admin status update)
   - `BOOKING_CANCELLED` (cancellation & refund estimate)
   - `TRAVEL_ADVISORY` / `PROMO_ALERT` / `WEATHER_NOTICE` (admin broadcasts)

## 10. Local Installation Instructions

```powershell
# 1. Create virtual environment
python -m venv .venv

# 2. Activate (Windows PowerShell)
.\.venv\Scripts\Activate.ps1

# 3. Install dependencies
pip install -r requirements.txt
```

## 11. Running the Application Locally

```powershell
# Local Demo Mode works out of the box with zero AWS credentials
python app.py
```
Open **http://127.0.0.1:5000** in your browser. All changes persist across restarts in `instance/demo_data.json`.

## 12. AWS EC2 Deployment Steps

1. Launch an **Amazon Linux 2023** or **Ubuntu 22.04/24.04** EC2 instance (`t3.small` or `t2.micro` for testing).
2. Configure Security Group inbound rules:
   - SSH (`22`) — restricted to your IP
   - HTTP (`80`) and/or `5000` (if testing directly before Nginx)
3. Attach the **TravelGoEC2Role** IAM Instance Profile to the instance.
4. Install Python, clone/upload the project, and install dependencies:
   ```bash
   sudo dnf install -y python3 python3-pip git   # Amazon Linux 2023
   cd /opt/travel-go
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
5. Create `/opt/travel-go/.env` with **non-secret** settings only (copy from `.env.example`):
   ```env
   TRAVELGO_MODE=aws
   FLASK_SECRET_KEY=<generate-strong-random-string>
   AWS_REGION=us-east-1
   SNS_TOPIC_ARN=arn:aws:sns:us-east-1:<ACCOUNT_ID>:TravelGoNotifications
   HOST=0.0.0.0
   PORT=5000
   ```
6. Run with Gunicorn (recommended systemd service):
   ```bash
   gunicorn -w 2 -b 0.0.0.0:5000 app:app
   ```
7. Optionally front Gunicorn with Nginx on port 80 and TLS via Let's Encrypt / ACM + ALB.

## 13. Environment Variables

| Variable | Default | Description |
|---|---|---|
| `TRAVELGO_MODE` | `auto` | `local`, `aws`, or `auto` |
| `FLASK_SECRET_KEY` | dev fallback | Strong random secret for Flask signed sessions |
| `HOST` / `PORT` | `127.0.0.1` / `5000` | Server bind address and port |
| `AWS_REGION` | `us-east-1` | AWS region for DynamoDB and SNS |
| `SNS_TOPIC_ARN` | *(empty)* | ARN of the `TravelGoNotifications` SNS topic |
| `DYNAMODB_USERS_TABLE` | `TravelGoUsers` | Users table name |
| `DYNAMODB_LISTINGS_TABLE` | `TravelGoListings` | Listings table name |
| `DYNAMODB_BOOKINGS_TABLE` | `TravelGoBookings` | Bookings table name |
| `DYNAMODB_ITINERARY_TABLE` | `TravelGoItinerary` | Itinerary & wishlist table name |
| `DYNAMODB_REVIEWS_TABLE` | `TravelGoReviews` | Reviews table name |
| `DYNAMODB_NOTIFICATIONS_TABLE` | `TravelGoNotifications` | Notifications table name |

## 14. Testing Instructions

Check live backend status:
```bash
curl http://127.0.0.1:5000/api/health
curl http://127.0.0.1:5000/api/listings
```
Verify end-to-end flows in the browser:
1. Explore filters (`/explore`) and listing detail page (`/listing/PKG-SANT01`).
2. Sign in as Traveler (`traveler@travelgo.com` / `Travel@123`).
3. Apply promo code `TRAVELGO10`, create a booking, confirm PNR modal & Alerts Center entry.
4. Open `/bookings` to inspect E-Ticket, Modify dates/travelers, and Cancel (verify slot restoration & refund estimate).
5. Add/toggle/delete an activity and save/remove a wishlist item in `/planner`.
6. Sign in as Admin (`admin@travelgo.com` / `Admin@123`) to test `/admin` CRUD, booking status transitions, SNS broadcasts, and AWS health diagnostics.
7. Restart `python app.py` and verify all created records persist in `instance/demo_data.json`.

> **Note:** AWS DynamoDB and SNS integrations are built using Boto3 and configured for IAM Role authentication, but require live AWS resources (tables, IAM instance profile, SNS topic) created in your AWS account before testing AWS Live Mode.
