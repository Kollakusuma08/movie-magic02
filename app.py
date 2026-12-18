"""
Movie Magic - Cloud-Based Movie Ticket Booking Application
==========================================================
Single-file Flask backend integrated with:
- Amazon DynamoDB (Users, Movies, Bookings tables)
- Amazon SNS (Booking confirmation notifications)
- AWS IAM Instance Profile (automatic temporary credentials on EC2 via boto3)
"""
from __future__ import annotations

import hmac
import logging
import os
import re
import secrets
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from functools import wraps
from typing import Any

import boto3
import click
from boto3.dynamodb.conditions import Key
from boto3.dynamodb.types import TypeSerializer
from botocore.exceptions import BotoCoreError, ClientError, NoCredentialsError
from dotenv import load_dotenv
from flask import (
    Flask,
    abort,
    flash,
    jsonify,
    redirect,
    render_template,
    request,
    session,
    url_for,
)
from werkzeug.security import check_password_hash, generate_password_hash

# Load local .env if present (in production systemd loads /etc/moviemagic.env)
load_dotenv()

# ---------------------------------------------------------------------------
# Logging Configuration (safe for CloudWatch/journald; avoids secrets & PII)
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
)
logger = logging.getLogger("moviemagic")

# ---------------------------------------------------------------------------
# Flask Application & Configuration
# ---------------------------------------------------------------------------
app = Flask(__name__)

_configured_secret = os.environ.get("FLASK_SECRET_KEY", "").strip()
if not _configured_secret or _configured_secret.startswith("replace-with-"):
    logger.warning(
        "FLASK_SECRET_KEY is not set or uses the placeholder value. "
        "Using an ephemeral key; set FLASK_SECRET_KEY in .env for persistent sessions across workers."
    )
    _configured_secret = secrets.token_hex(32)

app.config["SECRET_KEY"] = _configured_secret
app.config["SESSION_COOKIE_HTTPONLY"] = True
app.config["SESSION_COOKIE_SAMESITE"] = "Lax"
app.config["SESSION_COOKIE_SECURE"] = (
    os.environ.get("SESSION_COOKIE_SECURE", "false").strip().lower() == "true"
)
app.config["PERMANENT_SESSION_LIFETIME"] = timedelta(hours=4)

AWS_REGION = os.environ.get("AWS_REGION", "us-east-1").strip()
USERS_TABLE_NAME = os.environ.get("DYNAMODB_USERS_TABLE", "MovieMagic_Users").strip()
MOVIES_TABLE_NAME = os.environ.get("DYNAMODB_MOVIES_TABLE", "MovieMagic_Movies").strip()
BOOKINGS_TABLE_NAME = os.environ.get(
    "DYNAMODB_BOOKINGS_TABLE", "MovieMagic_Bookings"
).strip()
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "").strip()
CURRENCY_SYMBOL = os.environ.get("CURRENCY_SYMBOL", "$").strip() or "$"

# Theater layout constants (5 rows x 8 seats = 40 seats per show)
SEAT_ROWS = ["A", "B", "C", "D", "E"]
SEAT_COLS = list(range(1, 9))
ALL_SEATS = [f"{row}{col}" for row in SEAT_ROWS for col in SEAT_COLS]
VALID_SEAT_SET = set(ALL_SEATS)
MAX_SEATS_PER_BOOKING = 6

EMAIL_REGEX = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")
DATE_REGEX = re.compile(r"^\d{4}-\d{2}-\d{2}$")
TIME_REGEX = re.compile(r"^\d{2}:\d{2}$")

_TYPE_SERIALIZER = TypeSerializer()

# ---------------------------------------------------------------------------
# AWS SDK (boto3) Lazy Resource / Client Helpers
# ---------------------------------------------------------------------------
_aws_clients: dict[str, Any] = {}


def get_dynamodb_resource():
    """Return a cached boto3 DynamoDB resource using IAM Role / default credential chain."""
    if "ddb_resource" not in _aws_clients:
        _aws_clients["ddb_resource"] = boto3.resource("dynamodb", region_name=AWS_REGION)
    return _aws_clients["ddb_resource"]


def get_dynamodb_client():
    """Return a cached boto3 low-level DynamoDB client for TransactWriteItems."""
    if "ddb_client" not in _aws_clients:
        _aws_clients["ddb_client"] = boto3.client("dynamodb", region_name=AWS_REGION)
    return _aws_clients["ddb_client"]


def get_sns_client():
    """Return a cached boto3 SNS client."""
    if "sns_client" not in _aws_clients:
        _aws_clients["sns_client"] = boto3.client("sns", region_name=AWS_REGION)
    return _aws_clients["sns_client"]


def users_table():
    return get_dynamodb_resource().Table(USERS_TABLE_NAME)


def movies_table():
    return get_dynamodb_resource().Table(MOVIES_TABLE_NAME)


def bookings_table():
    return get_dynamodb_resource().Table(BOOKINGS_TABLE_NAME)


def to_ddb_item(data: dict[str, Any]) -> dict[str, Any]:
    """Serialize a Python dict into DynamoDB AttributeValue format for low-level APIs."""
    return {k: _TYPE_SERIALIZER.serialize(v) for k, v in data.items()}


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def mask_email(email: str) -> str:
    """Mask email address for safe operational logging without leaking full PII."""
    if "@" not in email:
        return "***"
    local, domain = email.split("@", 1)
    prefix = local[:2] if len(local) >= 2 else local[:1]
    return f"{prefix}***@{domain}"


# ---------------------------------------------------------------------------
# DynamoDB Pagination Helpers
# ---------------------------------------------------------------------------
def scan_all_items(table, **kwargs) -> list[dict[str, Any]]:
    """Scan all pages of a DynamoDB table using LastEvaluatedKey pagination."""
    items: list[dict[str, Any]] = []
    response = table.scan(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        response = table.scan(**kwargs)
        items.extend(response.get("Items", []))
    return items


def query_all_items(table, **kwargs) -> list[dict[str, Any]]:
    """Query all pages of a DynamoDB table using LastEvaluatedKey pagination."""
    items: list[dict[str, Any]] = []
    response = table.query(**kwargs)
    items.extend(response.get("Items", []))
    while "LastEvaluatedKey" in response:
        kwargs["ExclusiveStartKey"] = response["LastEvaluatedKey"]
        response = table.query(**kwargs)
        items.extend(response.get("Items", []))
    return items


# ---------------------------------------------------------------------------
# Security: CSRF Protection, Session User & Auth Decorators
# ---------------------------------------------------------------------------
def get_csrf_token() -> str:
    """Return or generate a per-session CSRF token."""
    token = session.get("csrf_token")
    if not token:
        token = secrets.token_urlsafe(32)
        session["csrf_token"] = token
    return token


@app.context_processor
def inject_template_globals():
    """Make CSRF helper, current user summary, and currency symbol available to templates."""
    current_user = None
    if session.get("user_email"):
        current_user = {
            "user_id": session.get("user_id", ""),
            "email": session.get("user_email", ""),
            "full_name": session.get("user_name", "User"),
            "role": session.get("user_role", "customer"),
        }
    return {
        "csrf_token": get_csrf_token,
        "current_user": current_user,
        "currency_symbol": CURRENCY_SYMBOL,
        "aws_region": AWS_REGION,
    }


@app.before_request
def verify_csrf_on_post():
    """Verify CSRF token on every state-changing POST request."""
    if request.method == "POST":
        session_token = session.get("csrf_token", "")
        submitted_token = request.form.get("csrf_token", "")
        if (
            not session_token
            or not submitted_token
            or not hmac.compare_digest(session_token, submitted_token)
        ):
            logger.warning("CSRF validation failed on path=%s", request.path)
            flash("Your form session expired or was invalid. Please try again.", "error")
            return redirect(request.referrer or url_for("index"))


def login_required(view_func):
    """Require an authenticated user session."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please log in to continue.", "warning")
            return redirect(url_for("login", next=request.path))
        return view_func(*args, **kwargs)

    return wrapped


def admin_required(view_func):
    """Require an authenticated user with the 'admin' role."""

    @wraps(view_func)
    def wrapped(*args, **kwargs):
        if not session.get("user_email"):
            flash("Please log in as an administrator.", "warning")
            return redirect(url_for("login", next=request.path))
        if session.get("user_role") != "admin":
            logger.warning(
                "Unauthorized admin access attempt by user_id=%s on path=%s",
                session.get("user_id"),
                request.path,
            )
            abort(403)
        return view_func(*args, **kwargs)

    return wrapped


def is_safe_next_url(target: str | None) -> bool:
    """Allow redirects only to local relative paths to prevent open redirects."""
    if not target:
        return False
    return target.startswith("/") and not target.startswith("//") and "\\" not in target


# ---------------------------------------------------------------------------
# AWS Error Messaging Helper
# ---------------------------------------------------------------------------
def friendly_aws_error(exc: Exception, context_label: str) -> str:
    """Log full AWS error safely and return a non-sensitive message for the UI."""
    if isinstance(exc, NoCredentialsError):
        logger.error("AWS credentials missing during %s", context_label)
        return (
            "AWS credentials are not available. Attach the MovieMagic IAM Role "
            "to this EC2 instance (or configure AWS credentials locally)."
        )
    if isinstance(exc, ClientError):
        code = exc.response.get("Error", {}).get("Code", "UnknownError")
        msg = exc.response.get("Error", {}).get("Message", str(exc))
        logger.error("AWS ClientError during %s: code=%s message=%s", context_label, code, msg)
        if code in ("AccessDeniedException", "AccessDenied", "UnauthorizedOperation"):
            return (
                f"AWS permission denied while {context_label}. "
                "Verify the IAM role policy permissions."
            )
        if code == "ResourceNotFoundException":
            return (
                f"Required AWS resource not found while {context_label}. "
                "Verify your DynamoDB table names, SNS topic ARN, and AWS_REGION."
            )
        return f"An AWS service error ({code}) occurred while {context_label}."
    if isinstance(exc, BotoCoreError):
        logger.error("AWS BotoCoreError during %s: %s", context_label, exc)
        return f"Unable to connect to AWS services while {context_label}."
    logger.exception("Unexpected error during %s", context_label)
    return f"An unexpected error occurred while {context_label}."


# ---------------------------------------------------------------------------
# Business & SNS Helpers
# ---------------------------------------------------------------------------
def normalize_movie_for_view(item: dict[str, Any]) -> dict[str, Any]:
    """Ensure movie fields have consistent types for rendering templates."""
    seat_map = item.get("seat_map") or {}
    booked_seats = sorted(seat_map.keys())
    total_seats = int(item.get("total_seats", len(ALL_SEATS)))
    available_seats = int(item.get("available_seats", max(0, total_seats - len(booked_seats))))
    price = Decimal(str(item.get("ticket_price", "0.00")))
    return {
        "movie_id": item["movie_id"],
        "title": item.get("title", "Untitled Movie"),
        "genre": item.get("genre", "General"),
        "city": item.get("city", "Unknown"),
        "theater": item.get("theater", "Main Theater"),
        "show_date": item.get("show_date", ""),
        "show_time": item.get("show_time", ""),
        "duration_mins": int(item.get("duration_mins", 120)),
        "language": item.get("language", "English"),
        "rating": item.get("rating", "PG-13"),
        "description": item.get("description", ""),
        "ticket_price": f"{price:.2f}",
        "ticket_price_decimal": price,
        "total_seats": total_seats,
        "available_seats": available_seats,
        "booked_seats": booked_seats,
        "booked_seat_set": set(booked_seats),
    }


def publish_booking_sns(booking: dict[str, Any], event_type: str = "CONFIRMED") -> tuple[str, str]:
    """
    Publish a privacy-safe booking summary to Amazon SNS.

    IMPORTANT AWS ARCHITECTURE NOTE:
    An Amazon SNS Topic fans out messages to ALL confirmed subscribers.
    Therefore, this payload deliberately omits personal customer data
    (such as customer email or phone number) and shares only the booking
    reference, movie, showtime, seats, and status.

    Returns (status_code, message_id_or_reason).
    """
    if not SNS_TOPIC_ARN or "123456789012" in SNS_TOPIC_ARN:
        logger.warning(
            "SNS_TOPIC_ARN is missing or placeholder; skipping SNS publish for booking_id=%s",
            booking["booking_id"],
        )
        return ("SKIPPED_NOT_CONFIGURED", "SNS_TOPIC_ARN is not configured.")

    seats_str = ", ".join(booking["seats"])
    raw_subject = f"Movie Magic {event_type}: {booking['movie_title']} ({booking['booking_id']})"
    # Amazon SNS Subject limit is strictly < 100 ASCII characters, no newlines
    subject = raw_subject.replace("\n", " ").replace("\r", " ")[:95]

    message_lines = [
        f"Movie Magic - Ticket Booking {event_type}",
        "-" * 46,
        f"Booking Reference : {booking['booking_id']}",
        f"Status            : {event_type}",
        f"Movie             : {booking['movie_title']}",
        f"Theater & City    : {booking['theater']} ({booking['city']})",
        f"Showtime          : {booking['show_date']} at {booking['show_time']}",
        f"Seats             : {seats_str} ({booking['seat_count']} ticket(s))",
        f"Total Amount      : {CURRENCY_SYMBOL}{booking['total_amount']}",
        f"Timestamp (UTC)   : {utc_now_iso()}",
        "-" * 46,
        "Note: Email delivery occurs only for confirmed Amazon SNS topic subscriptions.",
        "Personal customer details are intentionally excluded from topic broadcasts.",
    ]
    message_body = "\n".join(message_lines)

    try:
        resp = get_sns_client().publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject=subject,
            Message=message_body,
        )
        message_id = resp.get("MessageId", "")
        logger.info(
            "SNS publish accepted for booking_id=%s event=%s message_id=%s",
            booking["booking_id"],
            event_type,
            message_id,
        )
        return ("PUBLISHED", message_id)
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        err_msg = friendly_aws_error(exc, "publishing booking notification to SNS")
        return ("FAILED", err_msg)


def get_sample_movies_data() -> list[dict[str, Any]]:
    """Synthetic sample catalog for initial setup (no real personal data)."""
    now = utc_now_iso()
    return [
        {
            "movie_id": "mov-001",
            "title": "Orbit of Echoes",
            "genre": "Sci-Fi",
            "city": "Hyderabad",
            "theater": "CineStar IMAX",
            "show_date": "2026-12-20",
            "show_time": "19:30",
            "duration_mins": 142,
            "language": "English",
            "rating": "PG-13",
            "description": "A deep-space telemetry engineer uncovers a signal looping backward from an abandoned relay.",
            "ticket_price": Decimal("12.50"),
            "total_seats": len(ALL_SEATS),
            "available_seats": len(ALL_SEATS),
            "seat_map": {},
            "created_at": now,
        },
        {
            "movie_id": "mov-002",
            "title": "Monsoon Express",
            "genre": "Drama",
            "city": "Mumbai",
            "theater": "Harborview Screen 2",
            "show_date": "2026-12-20",
            "show_time": "18:00",
            "duration_mins": 128,
            "language": "Hindi",
            "rating": "PG",
            "description": "Strangers stranded on an overnight coastal train race to deliver a forgotten parcel before dawn.",
            "ticket_price": Decimal("10.00"),
            "total_seats": len(ALL_SEATS),
            "available_seats": len(ALL_SEATS),
            "seat_map": {},
            "created_at": now,
        },
        {
            "movie_id": "mov-003",
            "title": "Neon Velocity",
            "genre": "Action",
            "city": "Bengaluru",
            "theater": "TechPark Multiplex",
            "show_date": "2026-12-21",
            "show_time": "21:00",
            "duration_mins": 134,
            "language": "English",
            "rating": "PG-13",
            "description": "An autonomous courier must outsmart a citywide gridlock hijack across rain-slicked skyways.",
            "ticket_price": Decimal("14.00"),
            "total_seats": len(ALL_SEATS),
            "available_seats": len(ALL_SEATS),
            "seat_map": {},
            "created_at": now,
        },
        {
            "movie_id": "mov-004",
            "title": "The Baker's Alibi",
            "genre": "Comedy",
            "city": "Chennai",
            "theater": "Marina Plaza Cinema",
            "show_date": "2026-12-21",
            "show_time": "16:30",
            "duration_mins": 112,
            "language": "English",
            "rating": "PG",
            "description": "A neighborhood pastry chef accidentally enters a national robotics competition with a bread mixer.",
            "ticket_price": Decimal("9.50"),
            "total_seats": len(ALL_SEATS),
            "available_seats": len(ALL_SEATS),
            "seat_map": {},
            "created_at": now,
        },
        {
            "movie_id": "mov-005",
            "title": "Cloud Kingdom",
            "genre": "Animation",
            "city": "Hyderabad",
            "theater": "Lakeside Dolby Atmos",
            "show_date": "2026-12-22",
            "show_time": "15:00",
            "duration_mins": 104,
            "language": "English",
            "rating": "G",
            "description": "Two young kite-makers sail above the storm clouds to rescue lost weather lanterns.",
            "ticket_price": Decimal("8.50"),
            "total_seats": len(ALL_SEATS),
            "available_seats": len(ALL_SEATS),
            "seat_map": {},
            "created_at": now,
        },
        {
            "movie_id": "mov-006",
            "title": "Cipher in the Mist",
            "genre": "Thriller",
            "city": "Delhi",
            "theater": "Capital Heritage Screen 1",
            "show_date": "2026-12-22",
            "show_time": "20:15",
            "duration_mins": 126,
            "language": "English",
            "rating": "PG-13",
            "description": "An archivist decodes a century-old ledger that predicts modern power-grid outages.",
            "ticket_price": Decimal("11.50"),
            "total_seats": len(ALL_SEATS),
            "available_seats": len(ALL_SEATS),
            "seat_map": {},
            "created_at": now,
        },
    ]


def seed_movies_into_dynamodb() -> tuple[int, int]:
    """Insert synthetic sample movies idempotently using conditional PutItem."""
    table = movies_table()
    inserted = 0
    skipped = 0
    for movie in get_sample_movies_data():
        try:
            table.put_item(
                Item=movie,
                ConditionExpression="attribute_not_exists(movie_id)",
            )
            inserted += 1
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                skipped += 1
            else:
                raise
    return inserted, skipped


# ---------------------------------------------------------------------------
# Routes: Health, Home & Search
# ---------------------------------------------------------------------------
@app.route("/health")
def health():
    """Lightweight health check for Nginx/EC2 verification."""
    return jsonify({"status": "ok", "service": "movie-magic", "region": AWS_REGION}), 200


@app.route("/")
def index():
    """Home page: browse and search movies by city/location, genre, or title."""
    selected_city = request.args.get("city", "").strip()
    selected_genre = request.args.get("genre", "").strip()
    search_query = request.args.get("q", "").strip()

    all_movies: list[dict[str, Any]] = []
    aws_error_msg = None

    try:
        raw_items = scan_all_items(movies_table())
        all_movies = [normalize_movie_for_view(item) for item in raw_items]
        all_movies.sort(key=lambda m: (m["show_date"], m["show_time"], m["title"]))
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        aws_error_msg = friendly_aws_error(exc, "loading movies from DynamoDB")

    cities = sorted({m["city"] for m in all_movies if m["city"]})
    genres = sorted({m["genre"] for m in all_movies if m["genre"]})

    filtered_movies = all_movies
    if selected_city:
        filtered_movies = [
            m for m in filtered_movies if m["city"].lower() == selected_city.lower()
        ]
    if selected_genre:
        filtered_movies = [
            m for m in filtered_movies if m["genre"].lower() == selected_genre.lower()
        ]
    if search_query:
        q_lower = search_query.lower()
        filtered_movies = [
            m
            for m in filtered_movies
            if q_lower in m["title"].lower()
            or q_lower in m["theater"].lower()
            or q_lower in m["city"].lower()
            or q_lower in m["genre"].lower()
        ]

    return render_template(
        "index.html",
        movies=filtered_movies,
        total_catalog_count=len(all_movies),
        cities=cities,
        genres=genres,
        selected_city=selected_city,
        selected_genre=selected_genre,
        search_query=search_query,
        aws_error_msg=aws_error_msg,
    )


# ---------------------------------------------------------------------------
# Routes: User Registration, Login, Logout
# ---------------------------------------------------------------------------
@app.route("/register", methods=["GET", "POST"])
def register():
    """Register a new customer account with conditional DynamoDB write."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    if request.method == "POST":
        full_name = request.form.get("full_name", "").strip()
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        confirm_password = request.form.get("confirm_password", "")

        errors: list[str] = []
        if len(full_name) < 2 or len(full_name) > 80:
            errors.append("Full name must be between 2 and 80 characters.")
        if not EMAIL_REGEX.match(email):
            errors.append("Please enter a valid email address.")
        if len(password) < 8:
            errors.append("Password must be at least 8 characters long.")
        if password != confirm_password:
            errors.append("Passwords do not match.")

        if errors:
            for err in errors:
                flash(err, "error")
            return render_template("register.html", full_name=full_name, email=email), 400

        user_id = f"usr-{uuid.uuid4().hex[:12]}"
        user_item = {
            "email": email,
            "user_id": user_id,
            "full_name": full_name,
            "password_hash": generate_password_hash(password),
            "role": "customer",
            "created_at": utc_now_iso(),
        }

        try:
            users_table().put_item(
                Item=user_item,
                ConditionExpression="attribute_not_exists(email)",
            )
            logger.info("Registered new user user_id=%s email=%s", user_id, mask_email(email))
            flash("Registration successful! Please log in to book tickets.", "success")
            return redirect(url_for("login"))
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                flash("An account with this email already exists. Please log in.", "error")
                return render_template("register.html", full_name=full_name, email=email), 409
            flash(friendly_aws_error(exc, "creating your account"), "error")
            return render_template("register.html", full_name=full_name, email=email), 500
        except (BotoCoreError, NoCredentialsError) as exc:
            flash(friendly_aws_error(exc, "creating your account"), "error")
            return render_template("register.html", full_name=full_name, email=email), 500

    return render_template("register.html", full_name="", email="")


@app.route("/login", methods=["GET", "POST"])
def login():
    """Authenticate user against MovieMagic_Users and establish secure session."""
    if session.get("user_email"):
        return redirect(url_for("index"))

    next_url = request.args.get("next", "") or request.form.get("next", "")

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")

        if not email or not password:
            flash("Email and password are required.", "error")
            return render_template("login.html", email=email, next_url=next_url), 400

        try:
            resp = users_table().get_item(Key={"email": email})
            user = resp.get("Item")
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            flash(friendly_aws_error(exc, "verifying your login"), "error")
            return render_template("login.html", email=email, next_url=next_url), 500

        if not user or not check_password_hash(user.get("password_hash", ""), password):
            logger.warning("Failed login attempt for email=%s", mask_email(email))
            flash("Invalid email or password.", "error")
            return render_template("login.html", email=email, next_url=next_url), 401

        # Reset session to prevent session fixation and rotate CSRF token
        session.clear()
        session.permanent = True
        session["user_id"] = user.get("user_id", "")
        session["user_email"] = user["email"]
        session["user_name"] = user.get("full_name", "User")
        session["user_role"] = user.get("role", "customer")
        session["csrf_token"] = secrets.token_urlsafe(32)

        logger.info("User logged in user_id=%s role=%s", session["user_id"], session["user_role"])
        flash(f"Welcome back, {session['user_name']}!", "success")

        if is_safe_next_url(next_url):
            return redirect(next_url)
        return redirect(url_for("index"))

    return render_template("login.html", email="", next_url=next_url)


@app.route("/logout", methods=["POST"])
def logout():
    """Log out the current user safely via CSRF-protected POST."""
    user_id = session.get("user_id")
    session.clear()
    if user_id:
        logger.info("User logged out user_id=%s", user_id)
    flash("You have been logged out.", "info")
    return redirect(url_for("index"))


# ---------------------------------------------------------------------------
# Routes: Seat Availability & Ticket Booking
# ---------------------------------------------------------------------------
@app.route("/movies/<movie_id>")
def movie_detail(movie_id: str):
    """Display movie details and interactive real-time seat availability map."""
    try:
        resp = movies_table().get_item(Key={"movie_id": movie_id}, ConsistentRead=True)
        raw_movie = resp.get("Item")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(friendly_aws_error(exc, "loading movie seat availability"), "error")
        return redirect(url_for("index"))

    if not raw_movie:
        abort(404)

    movie = normalize_movie_for_view(raw_movie)
    return render_template(
        "movie_detail.html",
        movie=movie,
        seat_rows=SEAT_ROWS,
        seat_cols=SEAT_COLS,
        max_seats=MAX_SEATS_PER_BOOKING,
    )


@app.route("/movies/<movie_id>/book", methods=["POST"])
@login_required
def book_tickets(movie_id: str):
    """
    Atomically reserve selected seats and create a booking in DynamoDB using
    TransactWriteItems, then publish a confirmation notification to Amazon SNS.
    """
    raw_seats = request.form.getlist("seats")
    # Deduplicate while preserving order
    selected_seats = list(dict.fromkeys(s.strip().upper() for s in raw_seats if s.strip()))

    if not selected_seats:
        flash("Please select at least one available seat before booking.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    if len(selected_seats) > MAX_SEATS_PER_BOOKING:
        flash(f"You can book at most {MAX_SEATS_PER_BOOKING} seats per transaction.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    invalid_seats = [s for s in selected_seats if s not in VALID_SEAT_SET]
    if invalid_seats:
        flash(f"Invalid seat selection detected: {', '.join(invalid_seats)}.", "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    # Fetch authoritative movie details (never trust client-submitted price)
    try:
        movie_resp = movies_table().get_item(Key={"movie_id": movie_id}, ConsistentRead=True)
        raw_movie = movie_resp.get("Item")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(friendly_aws_error(exc, "verifying movie availability"), "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    if not raw_movie:
        abort(404)

    # Ensure seat_map exists if a record was added manually in the AWS Console
    if "seat_map" not in raw_movie:
        try:
            movies_table().update_item(
                Key={"movie_id": movie_id},
                UpdateExpression="SET seat_map = if_not_exists(seat_map, :empty_map)",
                ConditionExpression="attribute_exists(movie_id)",
                ExpressionAttributeValues={":empty_map": {}},
            )
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            flash(friendly_aws_error(exc, "initializing movie seat map"), "error")
            return redirect(url_for("movie_detail", movie_id=movie_id))

    movie = normalize_movie_for_view(raw_movie)
    seat_count = len(selected_seats)
    total_amount = (movie["ticket_price_decimal"] * seat_count).quantize(Decimal("0.01"))

    timestamp_slug = datetime.now(timezone.utc).strftime("%Y%m%d%H%M%S")
    booking_id = f"BKG-{timestamp_slug}-{secrets.token_hex(3).upper()}"
    user_email = session["user_email"]
    created_at = utc_now_iso()

    booking_record = {
        "user_email": user_email,
        "booking_id": booking_id,
        "user_id": session.get("user_id", ""),
        "customer_name": session.get("user_name", ""),
        "movie_id": movie["movie_id"],
        "movie_title": movie["title"],
        "theater": movie["theater"],
        "city": movie["city"],
        "show_date": movie["show_date"],
        "show_time": movie["show_time"],
        "seats": selected_seats,
        "seat_count": seat_count,
        "unit_price": movie["ticket_price_decimal"],
        "total_amount": total_amount,
        "booking_status": "CONFIRMED",
        "sns_status": "PENDING",
        "sns_message_id": "",
        "created_at": created_at,
    }

    expr_names: dict[str, str] = {}
    expr_values: dict[str, Any] = {
        ":bid": _TYPE_SERIALIZER.serialize(booking_id),
        ":qty": _TYPE_SERIALIZER.serialize(seat_count),
    }
    set_clauses: list[str] = []
    cond_clauses = ["attribute_exists(movie_id)", "available_seats >= :qty"]

    for idx, seat in enumerate(selected_seats):
        alias = f"#seat{idx}"
        expr_names[alias] = seat
        set_clauses.append(f"seat_map.{alias} = :bid")
        cond_clauses.append(f"attribute_not_exists(seat_map.{alias})")

    update_expr = "SET " + ", ".join(set_clauses) + ", available_seats = available_seats - :qty"
    condition_expr = " AND ".join(cond_clauses)

    try:
        get_dynamodb_client().transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": MOVIES_TABLE_NAME,
                        "Key": {"movie_id": _TYPE_SERIALIZER.serialize(movie_id)},
                        "UpdateExpression": update_expr,
                        "ConditionExpression": condition_expr,
                        "ExpressionAttributeNames": expr_names,
                        "ExpressionAttributeValues": expr_values,
                    }
                },
                {
                    "Put": {
                        "TableName": BOOKINGS_TABLE_NAME,
                        "Item": to_ddb_item(booking_record),
                        "ConditionExpression": "attribute_not_exists(booking_id)",
                    }
                },
            ]
        )
        logger.info(
            "Booking committed in DynamoDB booking_id=%s movie_id=%s seats=%s",
            booking_id,
            movie_id,
            ",".join(selected_seats),
        )
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "")
        if code == "TransactionCanceledException":
            logger.info(
                "Booking conflict prevented by DynamoDB transaction movie_id=%s seats=%s",
                movie_id,
                ",".join(selected_seats),
            )
            flash(
                "One or more selected seats were just booked by another user. "
                "Please choose different seats.",
                "error",
            )
            return redirect(url_for("movie_detail", movie_id=movie_id))
        flash(friendly_aws_error(exc, "saving your booking in DynamoDB"), "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))
    except (BotoCoreError, NoCredentialsError) as exc:
        flash(friendly_aws_error(exc, "saving your booking in DynamoDB"), "error")
        return redirect(url_for("movie_detail", movie_id=movie_id))

    # Step 2: Publish confirmation summary to Amazon SNS (handle partial failure gracefully)
    sns_status, sns_detail = publish_booking_sns(booking_record, event_type="CONFIRMED")
    try:
        bookings_table().update_item(
            Key={"user_email": user_email, "booking_id": booking_id},
            UpdateExpression="SET sns_status = :st, sns_message_id = :mid",
            ExpressionAttributeValues={
                ":st": sns_status,
                ":mid": sns_detail if sns_status == "PUBLISHED" else "",
            },
        )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        logger.warning("Could not update sns_status for booking_id=%s: %s", booking_id, exc)

    if sns_status == "PUBLISHED":
        flash(
            f"Booking {booking_id} saved! Confirmation notification submitted to Amazon SNS "
            f"(MessageId: {sns_detail}). Email delivery depends on a confirmed SNS subscription.",
            "success",
        )
    else:
        flash(
            f"Booking {booking_id} was saved in DynamoDB, but the Amazon SNS notification "
            f"could not be sent ({sns_detail}).",
            "warning",
        )

    return redirect(url_for("booking_confirmation", booking_id=booking_id))


# ---------------------------------------------------------------------------
# Routes: Booking Confirmation, History, Cancellation & SNS Subscription
# ---------------------------------------------------------------------------
@app.route("/bookings/<booking_id>")
@login_required
def booking_confirmation(booking_id: str):
    """View a specific booking owned by the logged-in user."""
    user_email = session["user_email"]
    try:
        resp = bookings_table().get_item(
            Key={"user_email": user_email, "booking_id": booking_id},
            ConsistentRead=True,
        )
        booking = resp.get("Item")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(friendly_aws_error(exc, "loading booking confirmation"), "error")
        return redirect(url_for("my_bookings"))

    if not booking:
        abort(404)

    return render_template("booking_confirmation.html", booking=booking)


@app.route("/bookings")
@login_required
def my_bookings():
    """List all bookings for the authenticated user (paginated DynamoDB Query)."""
    user_email = session["user_email"]
    bookings: list[dict[str, Any]] = []
    aws_error_msg = None

    try:
        bookings = query_all_items(
            bookings_table(),
            KeyConditionExpression=Key("user_email").eq(user_email),
            ScanIndexForward=False,
        )
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        aws_error_msg = friendly_aws_error(exc, "retrieving your booking history")

    return render_template(
        "my_bookings.html",
        bookings=bookings,
        aws_error_msg=aws_error_msg,
        sns_configured=bool(SNS_TOPIC_ARN and "123456789012" not in SNS_TOPIC_ARN),
    )


@app.route("/bookings/<booking_id>/cancel", methods=["POST"])
@login_required
def cancel_booking(booking_id: str):
    """Cancel a confirmed booking owned by the current user and release its seats."""
    user_email = session["user_email"]

    try:
        resp = bookings_table().get_item(
            Key={"user_email": user_email, "booking_id": booking_id},
            ConsistentRead=True,
        )
        booking = resp.get("Item")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(friendly_aws_error(exc, "loading booking for cancellation"), "error")
        return redirect(url_for("my_bookings"))

    if not booking:
        abort(404)

    if booking.get("booking_status") != "CONFIRMED":
        flash("This booking is already cancelled.", "info")
        return redirect(url_for("booking_confirmation", booking_id=booking_id))

    seats = list(booking.get("seats", []))
    seat_count = len(seats)
    movie_id = booking["movie_id"]

    expr_names: dict[str, str] = {}
    expr_values: dict[str, Any] = {
        ":bid": _TYPE_SERIALIZER.serialize(booking_id),
        ":qty": _TYPE_SERIALIZER.serialize(seat_count),
    }
    remove_clauses: list[str] = []
    cond_clauses = ["attribute_exists(movie_id)"]

    for idx, seat in enumerate(seats):
        alias = f"#seat{idx}"
        expr_names[alias] = seat
        remove_clauses.append(f"seat_map.{alias}")
        cond_clauses.append(f"seat_map.{alias} = :bid")

    movie_update_expr = (
        "SET available_seats = available_seats + :qty REMOVE " + ", ".join(remove_clauses)
    )

    try:
        get_dynamodb_client().transact_write_items(
            TransactItems=[
                {
                    "Update": {
                        "TableName": BOOKINGS_TABLE_NAME,
                        "Key": {
                            "user_email": _TYPE_SERIALIZER.serialize(user_email),
                            "booking_id": _TYPE_SERIALIZER.serialize(booking_id),
                        },
                        "UpdateExpression": "SET booking_status = :cancelled, cancelled_at = :ts",
                        "ConditionExpression": "booking_status = :confirmed",
                        "ExpressionAttributeValues": {
                            ":cancelled": _TYPE_SERIALIZER.serialize("CANCELLED"),
                            ":confirmed": _TYPE_SERIALIZER.serialize("CONFIRMED"),
                            ":ts": _TYPE_SERIALIZER.serialize(utc_now_iso()),
                        },
                    }
                },
                {
                    "Update": {
                        "TableName": MOVIES_TABLE_NAME,
                        "Key": {"movie_id": _TYPE_SERIALIZER.serialize(movie_id)},
                        "UpdateExpression": movie_update_expr,
                        "ConditionExpression": " AND ".join(cond_clauses),
                        "ExpressionAttributeNames": expr_names,
                        "ExpressionAttributeValues": expr_values,
                    }
                },
            ]
        )
        logger.info("Booking cancelled booking_id=%s movie_id=%s", booking_id, movie_id)
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "TransactionCanceledException":
            flash("Booking could not be cancelled because its state changed.", "error")
            return redirect(url_for("booking_confirmation", booking_id=booking_id))
        flash(friendly_aws_error(exc, "cancelling your booking"), "error")
        return redirect(url_for("booking_confirmation", booking_id=booking_id))
    except (BotoCoreError, NoCredentialsError) as exc:
        flash(friendly_aws_error(exc, "cancelling your booking"), "error")
        return redirect(url_for("booking_confirmation", booking_id=booking_id))

    sns_status, sns_detail = publish_booking_sns(booking, event_type="CANCELLED")
    if sns_status == "PUBLISHED":
        flash(
            f"Booking {booking_id} cancelled and seats released. "
            f"Cancellation notice sent to Amazon SNS (MessageId: {sns_detail}).",
            "success",
        )
    else:
        flash(
            f"Booking {booking_id} cancelled and seats released in DynamoDB. "
            f"(SNS notification status: {sns_detail})",
            "warning",
        )

    return redirect(url_for("booking_confirmation", booking_id=booking_id))


@app.route("/notifications/subscribe", methods=["POST"])
@login_required
def subscribe_sns_email():
    """
    Request an Amazon SNS email subscription for the logged-in user's email.
    SNS places new email subscriptions in PendingConfirmation until the user
    clicks the confirmation link sent by AWS.
    """
    if not SNS_TOPIC_ARN or "123456789012" in SNS_TOPIC_ARN:
        flash("SNS_TOPIC_ARN is not configured on this server yet.", "error")
        return redirect(url_for("my_bookings"))

    user_email = session["user_email"]
    try:
        resp = get_sns_client().subscribe(
            TopicArn=SNS_TOPIC_ARN,
            Protocol="email",
            Endpoint=user_email,
            ReturnSubscriptionArn=True,
        )
        sub_arn = resp.get("SubscriptionArn", "pending confirmation")
        logger.info(
            "SNS email subscription requested for user_id=%s arn=%s",
            session.get("user_id"),
            sub_arn,
        )
        if sub_arn == "pending confirmation" or "PendingConfirmation" in sub_arn:
            flash(
                "Amazon SNS sent a subscription confirmation email to your address. "
                "You MUST click the 'Confirm subscription' link inside that email before "
                "SNS booking notifications can be delivered.",
                "success",
            )
        else:
            flash("Your email subscription with Amazon SNS is active.", "success")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(friendly_aws_error(exc, "subscribing your email to Amazon SNS"), "error")

    return redirect(url_for("my_bookings"))


# ---------------------------------------------------------------------------
# Routes: Admin Movie Management (Role-Protected)
# ---------------------------------------------------------------------------
@app.route("/admin/movies", methods=["GET", "POST"])
@admin_required
def admin_movies():
    """Admin dashboard to list, seed, or add movie showtimes in DynamoDB."""
    if request.method == "POST":
        action = request.form.get("action", "create")

        if action == "seed":
            try:
                inserted, skipped = seed_movies_into_dynamodb()
                flash(
                    f"Sample movies seeded: {inserted} inserted, {skipped} already existed.",
                    "success",
                )
            except (ClientError, BotoCoreError, NoCredentialsError) as exc:
                flash(friendly_aws_error(exc, "seeding sample movies"), "error")
            return redirect(url_for("admin_movies"))

        title = request.form.get("title", "").strip()
        genre = request.form.get("genre", "").strip()
        city = request.form.get("city", "").strip()
        theater = request.form.get("theater", "").strip()
        show_date = request.form.get("show_date", "").strip()
        show_time = request.form.get("show_time", "").strip()
        language = request.form.get("language", "English").strip() or "English"
        rating = request.form.get("rating", "PG-13").strip() or "PG-13"
        description = request.form.get("description", "").strip()
        price_raw = request.form.get("ticket_price", "").strip()
        duration_raw = request.form.get("duration_mins", "120").strip()

        errors: list[str] = []
        if not title or len(title) > 120:
            errors.append("Title is required (max 120 characters).")
        if not genre:
            errors.append("Genre is required.")
        if not city:
            errors.append("City is required.")
        if not theater:
            errors.append("Theater is required.")
        if not DATE_REGEX.match(show_date):
            errors.append("Show date must use YYYY-MM-DD format.")
        if not TIME_REGEX.match(show_time):
            errors.append("Show time must use HH:MM 24-hour format.")

        try:
            ticket_price = Decimal(price_raw).quantize(Decimal("0.01"))
            if ticket_price <= Decimal("0.00"):
                errors.append("Ticket price must be greater than 0.")
        except (InvalidOperation, ValueError):
            errors.append("Ticket price must be a valid decimal number.")
            ticket_price = Decimal("0.00")

        try:
            duration_mins = int(duration_raw)
            if duration_mins < 30 or duration_mins > 400:
                errors.append("Duration must be between 30 and 400 minutes.")
        except ValueError:
            errors.append("Duration must be a whole number of minutes.")
            duration_mins = 120

        if errors:
            for err in errors:
                flash(err, "error")
            return redirect(url_for("admin_movies"))

        movie_id = f"mov-{uuid.uuid4().hex[:8]}"
        new_movie = {
            "movie_id": movie_id,
            "title": title,
            "genre": genre,
            "city": city,
            "theater": theater,
            "show_date": show_date,
            "show_time": show_time,
            "duration_mins": duration_mins,
            "language": language,
            "rating": rating,
            "description": description,
            "ticket_price": ticket_price,
            "total_seats": len(ALL_SEATS),
            "available_seats": len(ALL_SEATS),
            "seat_map": {},
            "created_at": utc_now_iso(),
        }

        try:
            movies_table().put_item(
                Item=new_movie,
                ConditionExpression="attribute_not_exists(movie_id)",
            )
            logger.info("Admin added movie_id=%s title=%s", movie_id, title)
            flash(f"Movie '{title}' added successfully ({movie_id}).", "success")
        except (ClientError, BotoCoreError, NoCredentialsError) as exc:
            flash(friendly_aws_error(exc, "adding the movie"), "error")

        return redirect(url_for("admin_movies"))

    movies: list[dict[str, Any]] = []
    try:
        raw_items = scan_all_items(movies_table())
        movies = [normalize_movie_for_view(m) for m in raw_items]
        movies.sort(key=lambda m: (m["show_date"], m["show_time"], m["title"]))
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        flash(friendly_aws_error(exc, "loading movies for admin dashboard"), "error")

    return render_template("admin_movies.html", movies=movies)


@app.route("/admin/movies/<movie_id>/delete", methods=["POST"])
@admin_required
def admin_delete_movie(movie_id: str):
    """Delete a movie showtime only if no seats are currently booked."""
    try:
        movies_table().delete_item(
            Key={"movie_id": movie_id},
            ConditionExpression="available_seats = total_seats",
        )
        logger.info("Admin deleted movie_id=%s", movie_id)
        flash(f"Movie {movie_id} deleted.", "success")
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            flash(
                "Cannot delete a movie showtime that already has booked seats.",
                "error",
            )
        else:
            flash(friendly_aws_error(exc, "deleting movie"), "error")
    except (BotoCoreError, NoCredentialsError) as exc:
        flash(friendly_aws_error(exc, "deleting movie"), "error")

    return redirect(url_for("admin_movies"))


# ---------------------------------------------------------------------------
# Error Handlers
# ---------------------------------------------------------------------------
@app.errorhandler(403)
def forbidden(_err):
    return (
        render_template(
            "error.html",
            code=403,
            title="Access Denied",
            message="You do not have permission to view this page.",
        ),
        403,
    )


@app.errorhandler(404)
def not_found(_err):
    return (
        render_template(
            "error.html",
            code=404,
            title="Page Not Found",
            message="The requested movie, booking, or page could not be found.",
        ),
        404,
    )


@app.errorhandler(500)
def server_error(_err):
    return (
        render_template(
            "error.html",
            code=500,
            title="Server Error",
            message="An internal server error occurred. Check application logs for details.",
        ),
        500,
    )


# ---------------------------------------------------------------------------
# Flask CLI Administrative Initialization Commands
# ---------------------------------------------------------------------------
@app.cli.command("seed-movies")
def cli_seed_movies():
    """Insert synthetic sample movies into DynamoDB (idempotent)."""
    try:
        inserted, skipped = seed_movies_into_dynamodb()
        click.echo(f"Seed complete: {inserted} movie(s) inserted, {skipped} already existed.")
    except (ClientError, BotoCoreError, NoCredentialsError) as exc:
        raise click.ClickException(friendly_aws_error(exc, "seeding sample movies"))


@app.cli.command("create-admin")
@click.option("--email", required=True, help="Administrator email address")
@click.option("--name", required=True, help="Administrator display name")
@click.option(
    "--password",
    prompt=True,
    hide_input=True,
    confirmation_prompt=True,
    help="Administrator password (min 8 characters)",
)
def cli_create_admin(email: str, name: str, password: str):
    """Create an admin account securely in MovieMagic_Users."""
    clean_email = email.strip().lower()
    if not EMAIL_REGEX.match(clean_email):
        raise click.ClickException("Invalid email address format.")
    if len(password) < 8:
        raise click.ClickException("Password must be at least 8 characters.")

    user_id = f"adm-{uuid.uuid4().hex[:10]}"
    admin_item = {
        "email": clean_email,
        "user_id": user_id,
        "full_name": name.strip(),
        "password_hash": generate_password_hash(password),
        "role": "admin",
        "created_at": utc_now_iso(),
    }
    try:
        users_table().put_item(
            Item=admin_item,
            ConditionExpression="attribute_not_exists(email)",
        )
        click.echo(f"Admin account created: {clean_email} ({user_id})")
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
            raise click.ClickException(f"User {clean_email} already exists.")
        raise click.ClickException(friendly_aws_error(exc, "creating admin user"))
    except (BotoCoreError, NoCredentialsError) as exc:
        raise click.ClickException(friendly_aws_error(exc, "creating admin user"))


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "5000"))
    debug_mode = os.environ.get("FLASK_DEBUG", "false").strip().lower() == "true"
    app.run(host="0.0.0.0", port=port, debug=debug_mode)
