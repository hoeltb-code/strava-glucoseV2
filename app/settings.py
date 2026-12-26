# app/settings.py
# -----------------------------------------------------------------------------
# Configuration centralisée de l’application via Pydantic.
# Chargement automatique depuis `.env`.
#
# 🔹 STRAVA : Authentification OAuth & Webhook
# 🔹 DATABASE : Connexion SQLAlchemy
# 🔹 LIBRELINKUP : Identifiants globaux (par défaut)
# 🔹 DEXCOM : Identifiants et endpoints OAuth2
# 🔹 AUTRES : Clé secrète, fuseau horaire, etc.
# -----------------------------------------------------------------------------
from pydantic_settings import BaseSettings, SettingsConfigDict
from pydantic import Field


class Settings(BaseSettings):
    # === STRAVA ===
    STRAVA_CLIENT_ID: str = Field(...)
    STRAVA_CLIENT_SECRET: str = Field(...)
    STRAVA_REDIRECT_URI: str = Field(...)
    STRAVA_VERIFY_TOKEN: str = Field(...)
    STRAVA_API_BASE_URL: str = Field(default="https://www.strava.com/api/v3")
    STRAVA_WEBHOOK_SUBSCRIPTION_ID: int | None = Field(default=None)
    STRAVA_WEBHOOKS_ENABLED: bool = Field(default=False)
    STRAVA_CLEANUP_EXECUTE: bool = Field(default=False)
    STRAVA_REVOCATION_RETRIES_ENABLED: bool = Field(default=True)

    # === DATABASE ===
    DATABASE_URL: str = Field(default="sqlite:///./strava_glucose.db")

    # === LIBRELINKUP (global pour fallback) ===
    LIBRE_EMAIL: str = Field(...)
    LIBRE_PASSWORD: str = Field(...)
    LIBRE_REGION: str = Field(default="fr")

    # === DEXCOM (OAuth2 historique / Dexcom Share local) ===
    # Identifiants (à placer dans .env)
    DEXCOM_CLIENT_ID: str = Field(...)
    DEXCOM_CLIENT_SECRET: str = Field(...)
    DEXCOM_REDIRECT_URI: str = Field(...)

    # Endpoints Dexcom (sandbox par défaut)
    DEXCOM_AUTH_URL: str = Field(default="https://sandbox-api.dexcom.com/v2/oauth2/login")
    DEXCOM_TOKEN_URL: str = Field(default="https://sandbox-api.dexcom.com/v2/oauth2/token")
    DEXCOM_EGV_URL: str = Field(default="https://sandbox-api.dexcom.com/v2/users/self/egvs")
    DEXCOM_SCOPE: str = Field(default="offline_access")
    DEXCOM_SHARE_REGION_DEFAULT: str = Field(default="ous")

    # === SÉCURITÉ / AUTRES ===
    SECRET_KEY: str = Field(...)
    TZ: str | None = "Europe/Paris"
    # Désactive les boucles et threads automatiques sur une instance locale.
    ENABLE_BACKGROUND_WORKERS: bool = Field(default=True)

    # === SMTP / Email ===
    SMTP_HOST: str | None = Field(default=None)
    SMTP_PORT: int | None = Field(default=None)
    SMTP_USER: str | None = Field(default=None)
    SMTP_PASS: str | None = Field(default=None)
    SMTP_FROM_NAME: str | None = Field(default=None)
    SMTP_FROM_EMAIL: str | None = Field(default=None)
    # Boîte qui reçoit les demandes envoyées depuis le formulaire d'assistance.
    # Si elle est absente, l'application utilise l'adresse d'envoi SMTP.
    SUPPORT_EMAIL: str | None = Field(default=None)
    APP_BASE_URL: str | None = Field(default=None)

    # === CARTOGRAPHIE (optionnel : démonstration Cesium / MapTiler) ===
    # La clé est limitée par domaine dans le tableau de bord MapTiler.
    MAPTILER_API_KEY: str | None = Field(default=None)
    # Clé navigateur Google Maps, à restreindre par domaine et à l'API
    # Maps JavaScript. Elle est utilisée par les vues 3D dans le navigateur.
    GOOGLE_MAPS_API_KEY: str | None = Field(default=None)

    # === PAIEMENTS STRIPE (désactivés par défaut) ===
    STRIPE_SECRET_KEY: str | None = Field(default=None)
    STRIPE_WEBHOOK_SECRET: str | None = Field(default=None)
    PLAN_BUILDER_ENABLED: bool = Field(default=True)
    PLAN_PAYMENTS_ENABLED: bool = Field(default=False)
    PLAN_PAYMENT_TEST_USER_ID: int | None = Field(default=None)
    PLAN_ADMIN_EMAIL: str | None = Field(default=None)
    # Destinataire des parcours validés sur la page organisateur GPS 3D.
    # À défaut : PLAN_ADMIN_EMAIL, SUPPORT_EMAIL puis l'adresse d'envoi SMTP.
    GPS_ORGANIZER_ADMIN_EMAIL: str | None = Field(default=None)
    TURNSTILE_SITE_KEY: str | None = Field(default=None)
    TURNSTILE_SECRET_KEY: str | None = Field(default=None)
    TURNSTILE_HOSTNAMES: str | None = Field(default=None)
    ORGANIZER_ACCOUNTS_ENABLED: bool = Field(default=False)
    ROUTE_GENERATOR_REQUEST_BUDGET: int = Field(default=20, ge=1, le=20)
    ROUTE_GENERATOR_REQUEST_INTERVAL: float = Field(default=1.0, ge=1, le=60)
    ROUTE_GENERATOR_SIMILARITY: float = Field(default=0.85, gt=0, le=1)
    ROUTE_GENERATOR_SIMILARITY_METERS: float = Field(default=25, ge=5, le=100)
    STRIPE_PRICE_FIRST_PLAN_ID: str | None = Field(default=None)
    STRIPE_PRICE_ONE_PLAN_ID: str | None = Field(default=None)
    STRIPE_PRICE_THREE_PLANS_ID: str | None = Field(default=None)

    # Lecture automatique du fichier .env
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")


settings = Settings()
