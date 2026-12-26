# app/database.py
import os
from sqlalchemy import create_engine, inspect, text
from sqlalchemy.orm import sessionmaker, declarative_base

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./strava_glucose.db")

# SQLAlchemy 2.1 utilise désormais psycopg (v3) par défaut pour les URL
# postgresql://. Le projet installe psycopg2-binary : préciser explicitement le
# pilote évite qu'une mise à jour de SQLAlchemy casse le démarrage sur Render.
if DATABASE_URL.startswith("postgresql://"):
    DATABASE_URL = DATABASE_URL.replace("postgresql://", "postgresql+psycopg2://", 1)

connect_args = {"check_same_thread": False} if DATABASE_URL.startswith("sqlite") else {}

engine = create_engine(DATABASE_URL, connect_args=connect_args, hide_parameters=True)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


def _ensure_column(table_name: str, column_name: str, ddl: str):
    inspector = inspect(engine)
    if table_name not in inspector.get_table_names():
        return
    columns = {col["name"] for col in inspector.get_columns(table_name)}
    if column_name in columns:
        return
    with engine.begin() as conn:
        conn.execute(text(f"ALTER TABLE {table_name} ADD COLUMN {ddl}"))


def _run_local_schema_fixes():
    is_sqlite = DATABASE_URL.startswith("sqlite")
    strava_lock_datetime_type = "DATETIME" if is_sqlite else "TIMESTAMP"
    _ensure_column("strava_capacity_checkpoints", "local_count", "local_count INTEGER")
    _ensure_column("strava_capacity_checkpoints", "without_credentials_count", "without_credentials_count INTEGER")
    _ensure_column("strava_revocation_jobs", "captured_at", f"captured_at {strava_lock_datetime_type}")
    if "strava_revocation_jobs" in inspect(engine).get_table_names():
        with engine.begin() as conn:
            conn.execute(text("UPDATE strava_revocation_jobs SET captured_at = requested_at WHERE captured_at IS NULL"))
    _ensure_column("organizer_accounts", "phone", "phone VARCHAR(30) NOT NULL DEFAULT ''")
    _ensure_column("activities", "analytics_summary", "analytics_summary JSON")
    _ensure_column("strava_tokens", "refresh_lock_owner", "refresh_lock_owner VARCHAR(64)")
    _ensure_column(
        "strava_tokens",
        "refresh_lock_until",
        f"refresh_lock_until {strava_lock_datetime_type}",
    )
    for column, ddl in (
        ("user_id", "user_id INTEGER"),
        ("athlete_id", "athlete_id BIGINT"),
        ("reason", "reason VARCHAR(32)"),
        ("expired_access_tokens", "expired_access_tokens INTEGER NOT NULL DEFAULT 0"),
        ("activities_examined", "activities_examined INTEGER NOT NULL DEFAULT 0"),
        ("derived_records_examined", "derived_records_examined INTEGER NOT NULL DEFAULT 0"),
        ("last_error", "last_error VARCHAR(64)"),
    ):
        _ensure_column("strava_cleanup_runs", column, ddl)
    _ensure_column("activities", "activity_type_source", "activity_type_source VARCHAR(32)")
    _ensure_column("user_vam_prs", "source_strava_activity_id", "source_strava_activity_id BIGINT")
    for column in ("vam_observed_seconds", "cadence_observed_seconds", "velocity_observed_seconds"):
        _ensure_column("activity_zone_slope_aggs", column, f"{column} FLOAT")
    _ensure_column("activity_enrichment_jobs", "strava_report_suppressed", "strava_report_suppressed BOOLEAN NOT NULL DEFAULT FALSE")
    _ensure_column("user_settings", "desc_include_energy", "desc_include_energy BOOLEAN DEFAULT FALSE")
    for column in ("report_include_terrain", "report_include_pace", "report_include_cadence"):
        _ensure_column("user_settings", column, f"{column} BOOLEAN NOT NULL DEFAULT TRUE")
    _ensure_column("user_settings", "report_include_glucose", "report_include_glucose BOOLEAN NOT NULL DEFAULT FALSE")
    _ensure_column(
        "user_settings",
        "glucose_report_consent_at",
        f"glucose_report_consent_at {'DATETIME' if is_sqlite else 'TIMESTAMP'}",
    )
    libre_last_fetch_type = "DATETIME" if is_sqlite else "TIMESTAMP"
    carelink_datetime_type = "DATETIME" if is_sqlite else "TIMESTAMP"

    _ensure_column("users", "glucose_provider", "glucose_provider VARCHAR(32)")
    _ensure_column("users", "glucose_source_active", "glucose_source_active VARCHAR(32)")
    _ensure_column("users", "club_slug", "club_slug VARCHAR(128)")
    _ensure_column("users", "runner_comparison_opt_in", "runner_comparison_opt_in BOOLEAN NOT NULL DEFAULT FALSE")
    _ensure_column("users", "runner_comparison_consent_at", f"runner_comparison_consent_at {carelink_datetime_type}")
    _ensure_column("plan_payment_attempts", "payment_confirmation_sent_at", f"payment_confirmation_sent_at {carelink_datetime_type}")
    _ensure_column("plan_payment_attempts", "course_plan_id", "course_plan_id VARCHAR(36)")
    _ensure_column("course_plan_downloads", "course_plan_id", "course_plan_id VARCHAR(36)")
    _ensure_column("dexcom_tokens", "share_username", "share_username TEXT")
    _ensure_column("dexcom_tokens", "share_password", "share_password TEXT")
    _ensure_column("dexcom_tokens", "share_region", "share_region VARCHAR(16)")
    _ensure_column(
        "connection_daily_snapshots",
        "dexcom_users",
        "dexcom_users INTEGER NOT NULL DEFAULT 0",
    )
    _ensure_column(
        "libre_credentials",
        "last_fetch_at",
        f"last_fetch_at {libre_last_fetch_type}",
    )
    _ensure_column(
        "libre_credentials",
        "last_success_at",
        f"last_success_at {libre_last_fetch_type}",
    )
    _ensure_column(
        "libre_credentials",
        "last_fetch_context",
        "last_fetch_context VARCHAR(32)",
    )
    _ensure_column(
        "libre_credentials",
        "disabled_at",
        f"disabled_at {libre_last_fetch_type}",
    )
    _ensure_column(
        "libre_credentials",
        "disabled_reason",
        "disabled_reason VARCHAR(255)",
    )
    _ensure_column(
        "libre_credentials",
        "disabled_notified_at",
        f"disabled_notified_at {libre_last_fetch_type}",
    )
    _ensure_column(
        "user_settings",
        "desc_enable_auto_block",
        "desc_enable_auto_block BOOLEAN DEFAULT TRUE",
    )
    _ensure_column(
        "user_settings",
        "share_show_club_logo",
        "share_show_club_logo BOOLEAN DEFAULT FALSE",
    )
    _ensure_column("carelink_credentials", "password_encrypted", "password_encrypted TEXT")
    _ensure_column("carelink_credentials", "region", "region VARCHAR(8) DEFAULT 'EU'")
    _ensure_column("carelink_credentials", "patient_id", "patient_id TEXT")
    _ensure_column("carelink_credentials", "access_token", "access_token TEXT")
    _ensure_column("carelink_credentials", "refresh_token", "refresh_token TEXT")
    _ensure_column(
        "carelink_credentials",
        "token_expires_at",
        f"token_expires_at {carelink_datetime_type}",
    )
    _ensure_column(
        "carelink_credentials",
        "last_sync_at",
        f"last_sync_at {carelink_datetime_type}",
    )
    _ensure_column("carelink_credentials", "status", "status VARCHAR(32) DEFAULT 'not_configured'")
    _ensure_column("carelink_credentials", "error_message", "error_message VARCHAR(255)")
    _ensure_column("carelink_credentials", "scope", "scope TEXT")
    _ensure_column("carelink_credentials", "client_id", "client_id TEXT")
    _ensure_column("carelink_credentials", "client_secret", "client_secret TEXT")
    _ensure_column("carelink_credentials", "mag_identifier", "mag_identifier TEXT")
    _ensure_column("carelink_credentials", "bootstrap_payload", "bootstrap_payload JSON")

    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE libre_credentials "
                "SET last_success_at = last_fetch_at "
                "WHERE last_success_at IS NULL AND last_fetch_at IS NOT NULL"
            )
        )
        conn.execute(
            text(
                "UPDATE users "
                "SET glucose_provider = CASE "
                "WHEN cgm_source = 'libre' THEN 'abbott' "
                "WHEN cgm_source = 'dexcom' THEN 'dexcom' "
                "WHEN cgm_source = 'medtronic_carelink' THEN 'medtronic_carelink' "
                "ELSE glucose_provider END "
                "WHERE glucose_provider IS NULL"
            )
        )
        conn.execute(
            text(
                "UPDATE users "
                "SET glucose_source_active = CASE "
                "WHEN glucose_provider IN ('abbott', 'dexcom', 'medtronic_carelink', 'nightscout') THEN glucose_provider "
                "WHEN cgm_source = 'libre' THEN 'abbott' "
                "WHEN cgm_source IN ('dexcom', 'medtronic_carelink', 'nightscout') THEN cgm_source "
                "ELSE glucose_source_active END "
                "WHERE glucose_source_active IS NULL"
            )
        )

def get_db():
    db = SessionLocal()
    try:
        yield db
    finally:
        db.close()

def init_db():
    from app import models
    Base.metadata.create_all(bind=engine)
    _run_local_schema_fixes()
    for model in (models.Activity, models.ActivityStreamPoint):
        for index in model.__table__.indexes:
            index.create(bind=engine, checkfirst=True)
