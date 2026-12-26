# app/models.py
# -----------------------------------------------------------------------------
# Modèles SQLAlchemy : schéma DB + relations
# Ajouts :
# - Activity: activity_type, sport, max_vam_5m/15m/30m + *_start_ts
# - Nouvelles tables : ActivityVamPeak, ActivityZoneSlopeAgg, UserSettings, UserVamPR
# -----------------------------------------------------------------------------
from datetime import datetime, timezone
import uuid

from sqlalchemy import (
    Column,
    Integer,
    String,
    Boolean,
    BigInteger,
    ForeignKey,
    Text,
    DateTime,
    Float,
    UniqueConstraint,
    Date,
    JSON,
    Index,
)
from sqlalchemy.orm import relationship

from app.database import Base


def _utcnow_naive():
    return datetime.now(timezone.utc).replace(tzinfo=None)


# --- User ---------------------------------------------------------
class User(Base):
    __tablename__ = "users"

    id = Column(Integer, primary_key=True, index=True)
    email = Column(String, unique=True, index=True, nullable=False)
    password_hash = Column(String, nullable=False)

    # Profil
    first_name = Column(String, nullable=True)
    last_name = Column(String, nullable=True)
    location = Column(String, nullable=True)
    profile_image_url = Column(String, nullable=True)
    club_slug = Column(String(128), nullable=True)

    send_to_strava = Column(Boolean, default=True)
    created_at = Column(DateTime, default=datetime.utcnow)

    # Physio
    birthdate = Column(Date, nullable=True)
    sex = Column(String(10), nullable=True)
    max_heartrate = Column(Integer, nullable=True)
    height_cm = Column(Float, nullable=True)
    weight_kg = Column(Float, nullable=True)
    is_pro = Column(Boolean, nullable=False, default=False)
    runner_comparison_opt_in = Column(Boolean, nullable=False, default=False)
    runner_comparison_consent_at = Column(DateTime, nullable=True)

    # Source CGM active canonique : abbott / dexcom / medtronic_carelink / nightscout / none
    glucose_source_active = Column(String(32), nullable=True, default=None)

    # Compat historique : préférence/provider legacy
    cgm_source = Column(String(20), nullable=True, default=None)
    glucose_provider = Column(String(32), nullable=True, default=None)

    # Relations
    strava_tokens = relationship("StravaToken", back_populates="user")
    libre_credentials = relationship("LibreCredentials", back_populates="user", uselist=False)
    dexcom_tokens = relationship("DexcomToken", back_populates="user")
    carelink_credentials = relationship("CareLinkCredential", back_populates="user", uselist=False)
    nightscout_credentials = relationship("NightscoutCredential", back_populates="user", uselist=False)
    activities = relationship("Activity", back_populates="user")

    # NEW
    settings = relationship("UserSettings", back_populates="user", uselist=False)
    vam_prs = relationship("UserVamPR", back_populates="user")
    vam_peaks = relationship("ActivityVamPeak", back_populates="user")  # <-- ajout

    # glucose_points via backref sur GlucosePoint


class ApplicationSetting(Base):
    __tablename__ = "application_settings"

    key = Column(String(64), primary_key=True)
    value = Column(Text, nullable=False)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow)



class StravaToken(Base):
    __tablename__ = "strava_tokens"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)

    athlete_id = Column(BigInteger, index=True, nullable=True, unique=True)

    access_token = Column(Text, nullable=False)
    refresh_token = Column(Text, nullable=False)
    expires_at = Column(BigInteger, nullable=False)  # timestamp Unix
    refresh_lock_owner = Column(String(64), nullable=True)
    refresh_lock_until = Column(DateTime, nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User", back_populates="strava_tokens")


class StravaConnectionState(Base):
    __tablename__ = "strava_connection_states"

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, unique=True, index=True)
    athlete_id = Column(BigInteger, nullable=False, unique=True, index=True)
    granted_scopes = Column(String(255), nullable=True)
    connected_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    last_activity_received_at = Column(DateTime, nullable=True)
    last_sync_success_at = Column(DateTime, nullable=True)
    last_webhook_at = Column(DateTime, nullable=True)
    connection_status = Column(String(32), nullable=False, default="connected")
    refresh_failure_count = Column(Integer, nullable=False, default=0)
    last_refresh_failure_at = Column(DateTime, nullable=True)
    last_refresh_error = Column(String(64), nullable=True)
    updated_at = Column(DateTime, default=_utcnow_naive, onupdate=_utcnow_naive)


class StravaWebhookEvent(Base):
    __tablename__ = "strava_webhook_events"
    __table_args__ = (
        UniqueConstraint("event_key", name="uq_strava_webhook_event_key"),
        Index("ix_strava_webhook_status_retry", "status", "next_attempt_at"),
    )

    id = Column(Integer, primary_key=True)
    event_key = Column(String(64), nullable=False)
    subscription_id = Column(Integer, nullable=False)
    object_type = Column(String(16), nullable=False)
    object_id = Column(BigInteger, nullable=False)
    owner_id = Column(BigInteger, nullable=False)
    aspect_type = Column(String(16), nullable=False)
    event_time = Column(BigInteger, nullable=False)
    activity_private = Column(Boolean, nullable=True)
    athlete_authorized = Column(Boolean, nullable=True)
    status = Column(String(16), nullable=False, default="pending")
    attempts = Column(Integer, nullable=False, default=0)
    next_attempt_at = Column(DateTime, nullable=True)
    received_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    processed_at = Column(DateTime, nullable=True)
    expires_at = Column(DateTime, nullable=False, index=True)
    last_error = Column(String(64), nullable=True)


class StravaConnectionEvent(Base):
    """Durable authorization ledger. Never store OAuth payloads or credentials here."""

    __tablename__ = "strava_connection_events"
    __table_args__ = (
        Index("ix_strava_connection_event_time", "occurred_at", "id"),
        Index("ix_strava_connection_event_athlete", "athlete_id", "occurred_at"),
    )

    id = Column(Integer, primary_key=True)
    # Deliberately independent of account deletion; exports never include these IDs.
    user_id = Column(Integer, nullable=True)
    athlete_id = Column(BigInteger, nullable=True)
    event_type = Column(String(32), nullable=False)
    occurred_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    recorded_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    reason_code = Column(String(64), nullable=True)
    provider_error_code = Column(String(64), nullable=True)
    http_status = Column(Integer, nullable=True)
    source = Column(String(32), nullable=False)
    quality = Column(String(16), nullable=False, default="measured")
    deduplication_key = Column(String(128), nullable=False, unique=True)


class StravaCapacityCheckpoint(Base):
    """Aggregate observations, separate from credentials and health snapshots."""

    __tablename__ = "strava_capacity_checkpoints"

    id = Column(Integer, primary_key=True)
    observed_at = Column(DateTime, nullable=False, index=True)
    recorded_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    metric = Column(String(32), nullable=False, default="connected_athletes")
    count = Column(Integer, nullable=False)
    capacity = Column(Integer, nullable=False, default=999)
    local_count = Column(Integer, nullable=True)
    without_credentials_count = Column(Integer, nullable=True)
    source = Column(String(32), nullable=False)
    quality = Column(String(16), nullable=False)
    precision = Column(String(16), nullable=False, default="instant")
    deduplication_key = Column(String(128), nullable=False, unique=True)


class StravaRevocationJob(Base):
    """One explicitly requested authorization revocation. Never exported directly."""

    __tablename__ = "strava_revocation_jobs"
    __table_args__ = (Index("ix_strava_revocation_due", "status", "next_attempt_at"),)

    id = Column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    active_key = Column(String(64), nullable=True, unique=True)
    user_id = Column(Integer, nullable=True)
    athlete_id = Column(BigInteger, nullable=True, index=True)
    token_id = Column(Integer, nullable=True)
    token_created_at = Column(DateTime, nullable=True)
    authorization_at = Column(DateTime, nullable=True)
    client_id = Column(String(64), nullable=False)
    credential_encrypted = Column(Text, nullable=True)
    credential_kind = Column(String(16), nullable=False, default="refresh_token")
    purpose = Column(String(32), nullable=False)
    status = Column(String(32), nullable=False, default="pending")
    potentially_orphaned = Column(Boolean, nullable=False, default=False)
    attempts = Column(Integer, nullable=False, default=0)
    max_attempts = Column(Integer, nullable=False, default=5)
    next_attempt_at = Column(DateTime, nullable=True)
    lease_owner = Column(String(36), nullable=True)
    lease_until = Column(DateTime, nullable=True)
    last_http_status = Column(Integer, nullable=True)
    last_reason = Column(String(64), nullable=True)
    requested_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    captured_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    last_attempt_at = Column(DateTime, nullable=True)
    succeeded_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)


class StravaCapacityAudit(Base):
    """Validated aggregate output of the reviewed, read-only production queries."""

    __tablename__ = "strava_capacity_audits"
    id = Column(Integer, primary_key=True)
    observed_at = Column(DateTime, nullable=False)
    recorded_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    aggregate_counts = Column(JSON, nullable=False)
    source = Column(String(32), nullable=False, default="production_select")


class StravaApiRequestMetric(Base):
    __tablename__ = "strava_api_request_metrics"
    __table_args__ = (Index("ix_strava_api_metric_occurred", "occurred_at"),)

    id = Column(Integer, primary_key=True)
    occurred_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    method = Column(String(8), nullable=False)
    endpoint = Column(String(64), nullable=False)
    is_write = Column(Boolean, nullable=False, default=False)
    status_code = Column(Integer, nullable=True)
    duration_ms = Column(Integer, nullable=False)
    rate_limit_limit = Column(String(32), nullable=True)
    rate_limit_usage = Column(String(32), nullable=True)
    read_rate_limit_limit = Column(String(32), nullable=True)
    read_rate_limit_usage = Column(String(32), nullable=True)
    error_class = Column(String(32), nullable=True)


class StravaCleanupRun(Base):
    __tablename__ = "strava_cleanup_runs"

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=True, index=True)
    athlete_id = Column(BigInteger, nullable=True, index=True)
    reason = Column(String(32), nullable=True)
    mode = Column(String(16), nullable=False, default="dry_run")
    athletes_examined = Column(Integer, nullable=False, default=0)
    inactive_athletes = Column(Integer, nullable=False, default=0)
    invalid_tokens = Column(Integer, nullable=False, default=0)
    expired_access_tokens = Column(Integer, nullable=False, default=0)
    activities_examined = Column(Integer, nullable=False, default=0)
    derived_records_examined = Column(Integer, nullable=False, default=0)
    accounts_cleaned = Column(Integer, nullable=False, default=0)
    errors = Column(Integer, nullable=False, default=0)
    last_error = Column(String(64), nullable=True)
    started_at = Column(DateTime, nullable=False, default=_utcnow_naive)
    completed_at = Column(DateTime, nullable=True)


class LibreCredentials(Base):
    __tablename__ = "libre_credentials"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, unique=True)

    email = Column(String, nullable=False)
    password_encrypted = Column(Text, nullable=False)

    region = Column(String, default="fr", nullable=False)
    client_version = Column(String, default="4.16.0", nullable=False)
    last_fetch_at = Column(DateTime, nullable=True)
    last_success_at = Column(DateTime, nullable=True)
    last_fetch_context = Column(String(32), nullable=True)
    disabled_at = Column(DateTime, nullable=True)
    disabled_reason = Column(String(255), nullable=True)
    disabled_notified_at = Column(DateTime, nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User", back_populates="libre_credentials")


class DexcomToken(Base):
    __tablename__ = "dexcom_tokens"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)

    access_token = Column(Text, nullable=False)
    refresh_token = Column(Text, nullable=False)
    expires_at = Column(BigInteger, nullable=False)  # Unix

    share_username = Column(String, nullable=True)
    share_password = Column(Text, nullable=True)
    share_region = Column(String(16), nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User", back_populates="dexcom_tokens")


class CareLinkCredential(Base):
    __tablename__ = "carelink_credentials"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, unique=True)

    username = Column(String, nullable=False)
    password_encrypted = Column(Text, nullable=True)
    region = Column(String(8), nullable=False, default="EU")
    patient_id = Column(String, nullable=True)

    access_token = Column(Text, nullable=True)
    refresh_token = Column(Text, nullable=True)
    token_expires_at = Column(DateTime, nullable=True)
    last_sync_at = Column(DateTime, nullable=True)
    status = Column(String(32), nullable=False, default="not_configured")
    error_message = Column(String(255), nullable=True)

    scope = Column(String, nullable=True)
    client_id = Column(String, nullable=True)
    client_secret = Column(Text, nullable=True)
    mag_identifier = Column(String, nullable=True)
    bootstrap_payload = Column(JSON, nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User", back_populates="carelink_credentials")


class NightscoutCredential(Base):
    __tablename__ = "nightscout_credentials"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, unique=True)

    base_url = Column(Text, nullable=False)
    read_token_encrypted = Column(Text, nullable=True)
    last_success_at = Column(DateTime, nullable=True)
    last_error_message = Column(String(255), nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User", back_populates="nightscout_credentials")


class Activity(Base):
    __tablename__ = "activities"
    __table_args__ = (
        UniqueConstraint("user_id", "strava_activity_id", name="uq_user_activity"),
        Index("ix_activity_user_start", "user_id", "start_date"),
    )

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    athlete_id = Column(BigInteger, nullable=False)
    strava_activity_id = Column(BigInteger, index=True, nullable=False)
    name = Column(String, nullable=True)

    # NEW: type Strava brut + type normalisé
    activity_type = Column(String(50), nullable=True)   # ex: 'Run','TrailRun','Ride',...
    activity_type_source = Column(String(32), nullable=True)
    sport = Column(String(32), nullable=True)           # ex: 'run','ride','hike',...

    start_date = Column(DateTime, nullable=False)
    elapsed_time = Column(Integer, nullable=True)  # sec

    distance = Column(Float, nullable=True)
    total_elevation_gain = Column(Float, nullable=True)
    average_heartrate = Column(Float, nullable=True)

    difficulty_score = Column(Float, nullable=True)   # distance_km + D+/100
    level = Column(Integer, nullable=True)            # 1 à 5 (vert → or)

    # CGM
    avg_glucose = Column(Float, nullable=True)
    min_glucose = Column(Float, nullable=True)
    max_glucose = Column(Float, nullable=True)
    time_in_range_percent = Column(Float, nullable=True)
    hypo_count = Column(Integer, nullable=True)
    hyper_count = Column(Integer, nullable=True)
    glucose_summary_block = Column(Text, nullable=True)
    analytics_summary = Column(JSON(none_as_null=True), nullable=True)

    # NEW: caches VAM
    max_vam_5m = Column(Float, nullable=True)
    max_vam_15m = Column(Float, nullable=True)
    max_vam_30m = Column(Float, nullable=True)
    max_vam_5m_start_ts = Column(DateTime, nullable=True)
    max_vam_15m_start_ts = Column(DateTime, nullable=True)
    max_vam_30m_start_ts = Column(DateTime, nullable=True)

    last_synced_at = Column(DateTime, default=datetime.utcnow)
    created_at = Column(DateTime, default=datetime.utcnow)

    user = relationship("User", back_populates="activities")

    stream_points = relationship(
        "ActivityStreamPoint",
        back_populates="activity",
        cascade="all, delete-orphan",
    )
    # NEW: relations agrégats
    vam_peaks = relationship(
        "ActivityVamPeak",
        back_populates="activity",
        cascade="all, delete-orphan",
    )
    zone_slope_aggs = relationship(
        "ActivityZoneSlopeAgg",
        back_populates="activity",
        cascade="all, delete-orphan",
    )


class ActivityStreamPoint(Base):
    __tablename__ = "activity_stream_points"
    __table_args__ = (Index("ix_stream_activity_idx", "activity_id", "idx"),)

    id = Column(Integer, primary_key=True, index=True)

    activity_id = Column(
        Integer,
        ForeignKey("activities.id", ondelete="CASCADE"),
        nullable=False,
        index=True,
    )

    idx = Column(Integer, nullable=False)

    elapsed_time = Column(Integer, nullable=True)
    distance = Column(Float, nullable=True)
    altitude = Column(Float, nullable=True)
    heartrate = Column(Float, nullable=True)
    cadence = Column(Float, nullable=True)
    velocity = Column(Float, nullable=True)
    watts = Column(Float, nullable=True)
    grade = Column(Float, nullable=True)
    temp = Column(Float, nullable=True)
    moving = Column(Boolean, nullable=True)

    lat = Column(Float, nullable=True)
    lon = Column(Float, nullable=True)

    timestamp = Column(DateTime, nullable=True)

    glucose_mgdl = Column(Float, nullable=True)
    glucose_trend = Column(String, nullable=True)
    glucose_source = Column(String, nullable=True)

    slope_percent = Column(Float, nullable=True)
    vertical_speed_m_per_h = Column(Float, nullable=True)
    hr_zone = Column(String, nullable=True)

    activity = relationship("Activity", back_populates="stream_points")


# --- ActivityVamPeak ---------------------------------------------
class ActivityVamPeak(Base):
    __tablename__ = "activity_vam_peaks"

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=True, index=True)
    activity_id = Column(Integer, ForeignKey("activities.id", ondelete="CASCADE"), nullable=False, index=True)

    sport = Column(String(32), nullable=False)  # normalisé
    window_min = Column(Integer, nullable=False)  # 5, 15, 30

    max_vam_m_per_h = Column(Float, nullable=False)
    start_idx = Column(Integer, nullable=False)
    end_idx = Column(Integer, nullable=False)
    start_ts = Column(DateTime, nullable=True)
    end_ts = Column(DateTime, nullable=True)
    gain_m = Column(Float, nullable=False)
    loss_m = Column(Float, nullable=False)
    loss_pct_vs_gain = Column(Float, nullable=False)
    distance_m = Column(Float, nullable=True)
    method = Column(String, nullable=True)

    activity = relationship("Activity", back_populates="vam_peaks")
    user = relationship("User", back_populates="vam_peaks")  # <-- corrigé



class ActivityZoneSlopeAgg(Base):
    __tablename__ = "activity_zone_slope_aggs"

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=True, index=True)
    activity_id = Column(Integer, ForeignKey("activities.id", ondelete="CASCADE"), nullable=False, index=True)

    sport = Column(String(32), nullable=False)
    hr_zone = Column(String, nullable=False)       # 'Zone 1'...'Zone 5'
    slope_band = Column(String, nullable=False)    # 'S0_5','S5_10','S10_15','S15_20','S20_25','S25_30','S30_40','S40p'

    duration_sec = Column(Integer, nullable=False)
    num_points = Column(Integer, nullable=False)
    distance_m = Column(Float, nullable=True)
    elevation_gain_m = Column(Float, nullable=True)

    avg_vam_m_per_h = Column(Float, nullable=True)
    avg_cadence_spm = Column(Float, nullable=True)
    avg_velocity_m_s = Column(Float, nullable=True)
    avg_pace_s_per_km = Column(Float, nullable=True)
    vam_observed_seconds = Column(Float, nullable=True)
    cadence_observed_seconds = Column(Float, nullable=True)
    velocity_observed_seconds = Column(Float, nullable=True)

    __table_args__ = (
        UniqueConstraint("activity_id", "hr_zone", "slope_band"),
    )

    activity = relationship("Activity", back_populates="zone_slope_aggs")


class RunnerProfileMonthly(Base):
    __tablename__ = "runner_profile_monthly"
    __table_args__ = (
        UniqueConstraint(
            "user_id",
            "sport",
            "year_month",
            "metric_scope",
            "slope_band",
            "hr_zone",
            "fatigue_bucket",
            "window_label",
            name="uq_runner_profile_monthly_cell",
        ),
    )

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    sport = Column(String(32), nullable=False)
    year_month = Column(Date, nullable=False)
    metric_scope = Column(String(32), nullable=False)

    slope_band = Column(String(32), nullable=True)
    hr_zone = Column(String(32), nullable=True)
    fatigue_bucket = Column(String(32), nullable=True)
    window_label = Column(String(32), nullable=True)

    total_duration_sec = Column(Float, nullable=False, default=0.0)
    total_distance_m = Column(Float, nullable=False, default=0.0)
    total_elevation_gain_m = Column(Float, nullable=False, default=0.0)
    total_points = Column(Integer, nullable=False, default=0)

    sum_pace_x_duration = Column(Float, nullable=False, default=0.0)
    pace_duration_sec = Column(Float, nullable=False, default=0.0)

    sum_vam_x_duration = Column(Float, nullable=False, default=0.0)
    vam_duration_sec = Column(Float, nullable=False, default=0.0)

    sum_cadence_x_duration = Column(Float, nullable=False, default=0.0)
    cadence_duration_sec = Column(Float, nullable=False, default=0.0)

    sum_velocity_x_duration = Column(Float, nullable=False, default=0.0)
    velocity_duration_sec = Column(Float, nullable=False, default=0.0)

    avg_pace_s_per_km = Column(Float, nullable=True)
    avg_vam_m_per_h = Column(Float, nullable=True)
    avg_cadence_spm = Column(Float, nullable=True)
    avg_velocity_m_s = Column(Float, nullable=True)

    dplus_total_m = Column(Float, nullable=True)
    dminus_total_m = Column(Float, nullable=True)

    extra = Column(JSON, nullable=True)

    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User")


class RunnerProfileArchiveMonth(Base):
    __tablename__ = "runner_profile_archive_months"
    __table_args__ = (
        UniqueConstraint("user_id", "sport", "year_month", name="uq_runner_profile_archive_month"),
    )

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    sport = Column(String(32), nullable=False)
    year_month = Column(Date, nullable=False)
    reconstructible = Column(Boolean, nullable=False, default=False)
    stale = Column(Boolean, nullable=False, default=False)


class RunnerProfileActivityExclusion(Base):
    __tablename__ = "runner_profile_activity_exclusions"
    __table_args__ = (
        UniqueConstraint("user_id", "strava_activity_id", name="uq_runner_profile_activity_exclusion"),
    )

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    strava_activity_id = Column(BigInteger, nullable=False)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)


class RunnerProfileActivityContribution(Base):
    __tablename__ = "runner_profile_activity_contribs"
    __table_args__ = (
        UniqueConstraint(
            "user_id",
            "strava_activity_id",
            "metric_scope",
            "slope_band",
            "hr_zone",
            "fatigue_bucket",
            "window_label",
            name="uq_runner_profile_activity_contrib_cell",
        ),
    )

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    sport = Column(String(32), nullable=False)
    strava_activity_id = Column(BigInteger, nullable=False, index=True)
    activity_start_date = Column(DateTime, nullable=True, index=True)
    activity_name = Column(String, nullable=True)
    metric_scope = Column(String(32), nullable=False)

    slope_band = Column(String(32), nullable=True)
    hr_zone = Column(String(32), nullable=True)
    fatigue_bucket = Column(String(32), nullable=True)
    window_label = Column(String(32), nullable=True)

    total_duration_sec = Column(Float, nullable=False, default=0.0)
    total_distance_m = Column(Float, nullable=False, default=0.0)
    total_elevation_gain_m = Column(Float, nullable=False, default=0.0)
    total_points = Column(Integer, nullable=False, default=0)

    sum_pace_x_duration = Column(Float, nullable=False, default=0.0)
    pace_duration_sec = Column(Float, nullable=False, default=0.0)

    sum_vam_x_duration = Column(Float, nullable=False, default=0.0)
    vam_duration_sec = Column(Float, nullable=False, default=0.0)

    sum_cadence_x_duration = Column(Float, nullable=False, default=0.0)
    cadence_duration_sec = Column(Float, nullable=False, default=0.0)

    sum_velocity_x_duration = Column(Float, nullable=False, default=0.0)
    velocity_duration_sec = Column(Float, nullable=False, default=0.0)

    avg_pace_s_per_km = Column(Float, nullable=True)
    avg_vam_m_per_h = Column(Float, nullable=True)
    avg_cadence_spm = Column(Float, nullable=True)
    avg_velocity_m_s = Column(Float, nullable=True)

    dplus_total_m = Column(Float, nullable=True)
    dminus_total_m = Column(Float, nullable=True)

    extra = Column(JSON, nullable=True)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User")


class UserSettings(Base):
    __tablename__ = "user_settings"

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, unique=True)

    desc_include_glycemia = Column(Boolean, default=True)
    desc_include_vam = Column(Boolean, default=False)
    desc_include_pace = Column(Boolean, default=False)
    desc_include_cadence = Column(Boolean, default=False)
    desc_enable_auto_block = Column(Boolean, default=True)
    share_show_club_logo = Column(Boolean, default=False)

    desc_format = Column(String(32), default="gly_first")
    desc_include_energy = Column(Boolean, default=False)
    report_include_glucose = Column(Boolean, nullable=False, default=False)
    glucose_report_consent_at = Column(DateTime, nullable=True)
    report_include_terrain = Column(Boolean, default=True)
    report_include_pace = Column(Boolean, default=True)
    report_include_cadence = Column(Boolean, default=True)
    desc_max_lines = Column(Integer, nullable=True)

    user = relationship("User", back_populates="settings")


class UserVamPR(Base):
    __tablename__ = "user_vam_prs"

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    sport = Column(String(32), nullable=False)           # 'run','ride',...
    window_min = Column(Integer, nullable=False)         # 5, 15, 30
    vam_m_per_h = Column(Float, nullable=False)
    activity_id = Column(Integer, ForeignKey("activities.id"), nullable=True, index=True)
    source_strava_activity_id = Column(BigInteger, nullable=True)
    start_ts = Column(DateTime, nullable=True)
    updated_at = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("user_id", "sport", "window_min", name="uq_user_sport_win"),
    )

    user = relationship("User", back_populates="vam_prs")


class UserVamArchivedPeak(Base):
    __tablename__ = "user_vam_archived_peaks"
    __table_args__ = (
        UniqueConstraint("user_id", "source_activity_id", "sport", "window_min", name="uq_user_vam_archived_peak"),
    )

    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    source_activity_id = Column(BigInteger, nullable=False)
    sport = Column(String(32), nullable=False)
    window_min = Column(Integer, nullable=False)
    vam_m_per_h = Column(Float, nullable=False)
    start_ts = Column(DateTime, nullable=True)
    method = Column(String(32), nullable=False)


class GlucosePoint(Base):
    __tablename__ = "glucose_points"

    id = Column(Integer, primary_key=True, index=True)

    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)

    ts = Column(DateTime, nullable=False, index=True)  # UTC naïf
    mgdl = Column(Float, nullable=False)
    trend = Column(String, nullable=True)

    source = Column(String, nullable=False, default="realtime")

    created_at = Column(DateTime, default=datetime.utcnow)

    __table_args__ = (
        UniqueConstraint("user_id", "ts", name="uq_glucose_user_ts"),
    )

    user = relationship("User", backref="glucose_points")


class ActivityEnrichmentJob(Base):
    __tablename__ = "activity_enrichment_jobs"
    __table_args__ = (
        UniqueConstraint("user_id", "strava_activity_id", name="uq_enrichment_job_user_activity"),
    )

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    strava_activity_id = Column(BigInteger, nullable=False, index=True)
    strava_report_suppressed = Column(Boolean, nullable=False, default=False)

    status = Column(String(32), nullable=False, default="pending")
    trigger_source = Column(String(32), nullable=True)
    attempts = Column(Integer, nullable=False, default=0)
    next_retry_at = Column(DateTime, nullable=True)
    last_reason = Column(String(64), nullable=True)
    last_error = Column(Text, nullable=True)
    locked_at = Column(DateTime, nullable=True)
    started_at = Column(DateTime, nullable=True)
    completed_at = Column(DateTime, nullable=True)

    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User")


class SharedThrottleState(Base):
    __tablename__ = "shared_throttle_states"

    key = Column(String(64), primary_key=True)
    last_call_at = Column(DateTime, nullable=True)
    cooldown_until = Column(DateTime, nullable=True)
    rate_limit_streak = Column(Integer, nullable=False, default=0)
    lease_until = Column(DateTime, nullable=True)
    lease_owner = Column(String(128), nullable=True)
    lease_context = Column(String(64), nullable=True)
    lease_user_id = Column(Integer, nullable=True)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)


class OrganizerAccount(Base):
    __tablename__ = "organizer_accounts"

    id = Column(Integer, primary_key=True)
    email = Column(String(254), nullable=False, unique=True)
    password_hash = Column(String, nullable=False)
    name = Column(String(120), nullable=False)
    phone = Column(String(30), nullable=False, default="", server_default="")
    organization = Column(String(120), nullable=False, default="")
    race = Column(String(160), nullable=False, default="")
    sport = Column(String(100), nullable=False, default="")
    website = Column(String(300), nullable=False, default="")
    location = Column(String(160), nullable=False, default="")
    race_date = Column(Date, nullable=True)
    accepted_at = Column(DateTime, nullable=False)
    verified_at = Column(DateTime, nullable=True)
    verification_hash = Column(String(64), unique=True, nullable=True)
    verification_expires_at = Column(DateTime, nullable=True)
    reset_hash = Column(String(64), unique=True, nullable=True)
    reset_expires_at = Column(DateTime, nullable=True)
    session_version = Column(Integer, nullable=False, default=0)


class OrganizerSession(Base):
    __tablename__ = "organizer_sessions"

    token_hash = Column(String(64), primary_key=True)
    account_id = Column(Integer, ForeignKey("organizer_accounts.id", ondelete="CASCADE"), nullable=False, index=True)
    version = Column(Integer, nullable=False)
    expires_at = Column(DateTime, nullable=False, index=True)


class PasswordResetToken(Base):
    __tablename__ = "password_reset_tokens"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    token_hash = Column(String, nullable=False, index=True)
    expires_at = Column(DateTime, nullable=False)
    used_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)

    user = relationship("User")


class AuthRateLimitBucket(Base):
    __tablename__ = "auth_rate_limit_buckets"

    key = Column(String(64), primary_key=True)
    failure_count = Column(Integer, nullable=False, default=0)
    window_started_at = Column(DateTime, nullable=False)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow)


class CoursePlanDownload(Base):
    """Archive of delivered race plans, used for the administrator usage dashboard."""

    __tablename__ = "course_plan_downloads"

    id = Column(Integer, primary_key=True, index=True)
    course_plan_id = Column(String(36), ForeignKey("course_plans.id"), nullable=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    user_email = Column(String, nullable=False)
    first_name = Column(String, nullable=True)
    last_name = Column(String, nullable=True)
    course_name = Column(String(160), nullable=False)
    downloaded_at = Column(DateTime, nullable=False, default=datetime.utcnow, index=True)

    user = relationship("User")


class CoursePlan(Base):
    """Persistent user-owned race plan, from first draft through paid delivery."""

    __tablename__ = "course_plans"

    id = Column(String(36), primary_key=True, default=lambda: str(uuid.uuid4()))
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    course_id = Column(String(160), nullable=True, index=True)
    course_name = Column(String(160), nullable=False, default="Nouveau plan")
    source_type = Column(String(20), nullable=False, default="official")
    status = Column(String(24), nullable=False, default="draft", index=True)
    settings_payload = Column(JSON, nullable=False, default=dict)
    calculation_payload = Column(JSON, nullable=True)
    payment_attempt_id = Column(Integer, ForeignKey("plan_payment_attempts.id"), nullable=True, index=True)
    purchased_at = Column(DateTime, nullable=True)
    last_downloaded_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow, index=True)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow, index=True)

    user = relationship("User")


class PlanPaymentAttempt(Base):
    """Immutable plan snapshot and delivery trail for a paid race-plan request."""

    __tablename__ = "plan_payment_attempts"

    id = Column(Integer, primary_key=True, index=True)
    course_plan_id = Column(String(36), ForeignKey("course_plans.id"), nullable=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    user_email = Column(String, nullable=False)
    course_name = Column(String(160), nullable=False)
    plan_payload = Column(Text, nullable=False)
    amount_cents = Column(Integer, nullable=False)
    currency = Column(String(3), nullable=False, default="eur")
    status = Column(String(32), nullable=False, default="pending_payment", index=True)
    stripe_checkout_session_id = Column(String(255), nullable=True, unique=True, index=True)
    stripe_payment_intent_id = Column(String(255), nullable=True, index=True)
    admin_sent_at = Column(DateTime, nullable=True)
    customer_sent_at = Column(DateTime, nullable=True)
    payment_confirmation_sent_at = Column(DateTime, nullable=True)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow, index=True)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User")


class AnonymizedPaymentRecord(Base):
    """Accounting details retained after the owning account is erased."""

    __tablename__ = "anonymized_payment_records"

    id = Column(Integer, primary_key=True, index=True)
    source_attempt_id = Column(Integer, nullable=False, unique=True, index=True)
    course_name = Column(String(160), nullable=False)
    amount_cents = Column(Integer, nullable=False)
    currency = Column(String(3), nullable=False)
    status = Column(String(32), nullable=False)
    stripe_checkout_session_id = Column(String(255), nullable=True)
    stripe_payment_intent_id = Column(String(255), nullable=True)
    payment_confirmation_sent_at = Column(DateTime, nullable=True)
    created_at = Column(DateTime, nullable=False)
    updated_at = Column(DateTime, nullable=False)


class PlanCreditWallet(Base):
    """Credit balance for downloadable race plans."""

    __tablename__ = "plan_credit_wallets"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, unique=True, index=True)
    credits = Column(Integer, nullable=False, default=0)
    created_at = Column(DateTime, nullable=False, default=datetime.utcnow)
    updated_at = Column(DateTime, nullable=False, default=datetime.utcnow, onupdate=datetime.utcnow)

    user = relationship("User")


class UserLoginEvent(Base):
    """Minimal audit trail used to count unique authenticated users per day."""

    __tablename__ = "user_login_events"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    logged_at = Column(DateTime, nullable=False, default=datetime.utcnow, index=True)

    user = relationship("User")


class PurchaseClickEvent(Base):
    """Clic authentifié vers une source d'achat externe."""

    __tablename__ = "purchase_click_events"

    id = Column(Integer, primary_key=True, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    product_key = Column(String(64), nullable=False, index=True)
    clicked_at = Column(DateTime, nullable=False, default=datetime.utcnow, index=True)

    user = relationship("User")


class ConnectionDailySnapshot(Base):
    """Instantané quotidien des connexions aux services externes."""

    __tablename__ = "connection_daily_snapshots"

    id = Column(Integer, primary_key=True, index=True)
    snapshot_date = Column(Date, nullable=False, unique=True, index=True)
    strava_users = Column(Integer, nullable=False, default=0)
    cgm_users = Column(Integer, nullable=False, default=0)
    dexcom_users = Column(Integer, nullable=False, default=0)
    recorded_at = Column(DateTime, nullable=False, default=datetime.utcnow)
