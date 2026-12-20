"""Read-only diagnostics for the global Strava notification/publication pipeline."""


def strava_automation_status(config) -> dict:
    issues = []
    if not config.ENABLE_BACKGROUND_WORKERS:
        issues.append("ENABLE_BACKGROUND_WORKERS est désactivé : les traitements automatiques ne démarrent pas.")
    if not config.STRAVA_WEBHOOKS_ENABLED:
        issues.append("STRAVA_WEBHOOKS_ENABLED est désactivé ou absent : les notifications Strava sont refusées.")
    if config.STRAVA_WEBHOOK_SUBSCRIPTION_ID is None or config.STRAVA_WEBHOOK_SUBSCRIPTION_ID <= 0:
        issues.append("STRAVA_WEBHOOK_SUBSCRIPTION_ID est absent ou invalide : l’abonnement Strava ne peut pas être validé.")
    return {"ready": not issues, "issues": issues}
