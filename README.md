# Movie Magic — Cloud-Based Movie Ticket Booking System

Movie Magic is a beginner-friendly, full-stack AWS cloud project built with **Python (Flask)**, **boto3**, **Amazon EC2**, **Amazon DynamoDB**, **Amazon SNS**, and **AWS IAM**, deployed behind **Gunicorn** and **Nginx**.

Users can register, log in, search movies by city/genre/keyword, inspect a live 40-seat theater map, reserve seats atomically via DynamoDB transactions, view or cancel their bookings, and receive booking summaries via Amazon SNS.

---

## Repository Structure

```text
MovieMagic/
├── templates/
│   ├── base.html
│   ├── index.html
│   ├── register.html
│   ├── login.html
│   ├── movie_detail.html
│   ├── booking_confirmation.html
│   ├── my_bookings.html
│   ├── admin_movies.html
│   └── error.html
├── app.py
├── requirements.txt
├── README.md
├── .gitignore
└── .env.example
```

---

## Prerequisites

- **AWS Account** (Default Region: `us-east-1`, tag resources with `Project=MovieMagic`)
- **Amazon DynamoDB Tables**:
  1. `MovieMagic_Users` — Partition key: `email` (`String`)
  2. `MovieMagic_Movies` — Partition key: `movie_id` (`String`)
  3. `MovieMagic_Bookings` — Partition key: `user_email` (`String`), Sort key: `booking_id` (`String`)
- **Amazon SNS Topic**: `MovieMagicBookingsTopic` (Standard topic) + at least one **confirmed** Email subscription for testing
- **AWS IAM Role for EC2**: Attached to the EC2 instance as an Instance Profile with least-privilege DynamoDB + SNS permissions (see IAM Policy below)
- **Amazon EC2 Instance**: Ubuntu 24.04 LTS (`t3.micro` or `t2.micro`) with SSH (`22`, restricted to your IP) and HTTP (`80`) allowed in the Security Group
- **Python 3.10+** (Ubuntu 24.04 includes Python 3.12)

---

## Configuration (`.env`)

Flask and Gunicorn do **not** read `.env.example` automatically. Copy `.env.example` to `.env` (for local testing) or `/etc/moviemagic.env` (for EC2 `systemd`) and replace every placeholder:

```bash
cp .env.example .env
python3 -c "import secrets; print(secrets.token_hex(32))"
```

Edit `.env`:

```ini
FLASK_SECRET_KEY=<paste-64-char-random-hex-key>
FLASK_DEBUG=false
SESSION_COOKIE_SECURE=false
PORT=5000
CURRENCY_SYMBOL=$
AWS_REGION=us-east-1
DYNAMODB_USERS_TABLE=MovieMagic_Users
DYNAMODB_MOVIES_TABLE=MovieMagic_Movies
DYNAMODB_BOOKINGS_TABLE=MovieMagic_Bookings
SNS_TOPIC_ARN=arn:aws:sns:us-east-1:<YOUR_ACCOUNT_ID>:MovieMagicBookingsTopic
```

> **Security Note:** Set `SESSION_COOKIE_SECURE=true` only when serving over HTTPS/TLS in production. Keep it `false` during restricted HTTP lab testing on EC2 port 80. Never commit `.env` to GitHub.

---

## Local Setup & Run (Development)

```bash
python3 -m venv .venv
source .venv/bin/activate        # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install --upgrade pip
pip install -r requirements.txt
cp .env.example .env             # Fill in FLASK_SECRET_KEY and SNS_TOPIC_ARN
```

Ensure local AWS credentials are available via `aws configure` (never hardcode keys in files), then seed sample movies and run locally:

```bash
flask --app app seed-movies
flask --app app create-admin --email admin@example.com --name "Lab Admin"
python app.py
```

Open `http://127.0.0.1:5000`.

---

## EC2 Deployment (Gunicorn + systemd + Nginx)

On an Ubuntu 24.04 LTS EC2 instance with the IAM role attached:

1. **Install system packages and clone repository**:
   ```bash
   sudo apt update && sudo apt install -y python3-pip python3-venv git nginx
   cd /home/ubuntu
   git clone https://github.com/<YOUR_GITHUB_USER>/MovieMagic.git
   cd /home/ubuntu/MovieMagic
   python3 -m venv .venv
   source .venv/bin/activate
   pip install --upgrade pip
   pip install -r requirements.txt
   ```

2. **Create secured environment file (`/etc/moviemagic.env`)**:
   ```bash
   sudo cp .env.example /etc/moviemagic.env
   sudo nano /etc/moviemagic.env
   sudo chown root:www-data /etc/moviemagic.env
   sudo chmod 640 /etc/moviemagic.env
   ```

3. **Seed initial sample movies**:
   ```bash
   set -a; source /etc/moviemagic.env; set +a
   /home/ubuntu/MovieMagic/.venv/bin/flask --app app seed-movies
   ```

4. **Create `systemd` service (`/etc/systemd/system/moviemagic.service`)**:
   ```ini
   [Unit]
   Description=Gunicorn instance to serve Movie Magic Flask app
   After=network.target

   [Service]
   User=ubuntu
   Group=www-data
   RuntimeDirectory=moviemagic
   WorkingDirectory=/home/ubuntu/MovieMagic
   EnvironmentFile=/etc/moviemagic.env
   Environment="PATH=/home/ubuntu/MovieMagic/.venv/bin"
   ExecStart=/home/ubuntu/MovieMagic/.venv/bin/gunicorn --workers 2 --bind unix:/run/moviemagic/moviemagic.sock -m 007 app:app
   Restart=always

   [Install]
   WantedBy=multi-user.target
   ```

   Enable and start:
   ```bash
   sudo systemctl daemon-reload
   sudo systemctl enable moviemagic
   sudo systemctl start moviemagic
   sudo systemctl status moviemagic
   ```

5. **Configure Nginx (`/etc/nginx/sites-available/moviemagic`)**:
   ```nginx
   server {
       listen 80;
       server_name _;

       location / {
           include proxy_params;
           proxy_pass http://unix:/home/ubuntu/MovieMagic/moviemagic.sock;
       }
   }
   ```

   Enable and reload Nginx:
   ```bash
   sudo ln -s /etc/nginx/sites-available/moviemagic /etc/nginx/sites-enabled/moviemagic
   sudo rm -f /etc/nginx/sites-enabled/default
   sudo nginx -t
   sudo systemctl restart nginx
   ```

6. **Verify live endpoints**:
   - `http://<EC2_PUBLIC_IP>/health` -> returns JSON `{"status": "ok", ...}`
   - `http://<EC2_PUBLIC_IP>/` -> displays Movie Magic search & movie catalog

7. **Update after code changes**:
   ```bash
   cd /home/ubuntu/MovieMagic
   git pull origin main
   source .venv/bin/activate && pip install -r requirements.txt
   sudo systemctl restart moviemagic
   ```

---

## Least-Privilege IAM Policy (EC2 Instance Role)

Attach an IAM role with trust principal `ec2.amazonaws.com` and this inline/customer-managed policy (replace `<AWS_REGION>` and `<AWS_ACCOUNT_ID>`):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "MovieMagicDynamoDBAccess",
      "Effect": "Allow",
      "Action": [
        "dynamodb:GetItem",
        "dynamodb:PutItem",
        "dynamodb:UpdateItem",
        "dynamodb:DeleteItem",
        "dynamodb:Query",
        "dynamodb:Scan"
      ],
      "Resource": [
        "arn:aws:dynamodb:<AWS_REGION>:<AWS_ACCOUNT_ID>:table/MovieMagic_Users",
        "arn:aws:dynamodb:<AWS_REGION>:<AWS_ACCOUNT_ID>:table/MovieMagic_Movies",
        "arn:aws:dynamodb:<AWS_REGION>:<AWS_ACCOUNT_ID>:table/MovieMagic_Bookings"
      ]
    },
    {
      "Sid": "MovieMagicSNSAccess",
      "Effect": "Allow",
      "Action": [
        "sns:Publish",
        "sns:Subscribe"
      ],
      "Resource": "arn:aws:sns:<AWS_REGION>:<AWS_ACCOUNT_ID>:MovieMagicBookingsTopic"
    }
  ]
}
```

---

## Testing & Verification

1. **Syntax & Import Check**:
   ```bash
   python3 -m py_compile app.py
   ```
2. **End-to-End Functional Checks**:
   - Register a new user -> verify item created in `MovieMagic_Users` with hashed password (`scrypt`/`pbkdf2`)
   - Filter movies by City and Genre -> verify matching showtimes appear
   - Open a movie -> select seats -> Confirm Booking -> verify seats turn red/booked, `MovieMagic_Bookings` has a `CONFIRMED` item, and `MovieMagic_Movies.available_seats` decreased
   - Confirm SNS email subscription link -> book again -> verify SNS confirmation email arrives
   - Cancel booking -> verify seats become available again and booking status updates to `CANCELLED`

---

## Troubleshooting

- **502 Bad Gateway from Nginx**: Check `sudo systemctl status moviemagic` and `sudo journalctl -u moviemagic -n 50`. Ensure `/home/ubuntu/MovieMagic/moviemagic.sock` exists and group is `www-data` (permission `-m 007`).
- **AWS Credentials Error**: Verify the EC2 instance has the IAM Role attached (`EC2 -> Instances -> Security -> IAM Role`).
- **AccessDeniedException**: Confirm `AWS_REGION`, account ID, table names, and `SNS_TOPIC_ARN` in `/etc/moviemagic.env` match the IAM policy ARNs exactly.
- **No SNS Email Received**: Open **Amazon SNS -> Topics -> MovieMagicBookingsTopic -> Subscriptions** and verify status is **Confirmed**, not **Pending confirmation**. Check spam/junk folders.
