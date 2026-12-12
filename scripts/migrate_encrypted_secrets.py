"""Re-encrypt legacy XOR secrets; dry-run unless --apply is explicitly supplied."""

import argparse

from app.database import SessionLocal
from app.models import CareLinkCredential, DexcomToken, LibreCredentials, NightscoutCredential, StravaToken
from app.secrets import decrypt_secret, encrypt_secret


SECRET_FIELDS = (
    (LibreCredentials, ("password_encrypted",)),
    (DexcomToken, ("share_password",)),
    (CareLinkCredential, ("password_encrypted", "access_token", "refresh_token", "client_secret")),
    (NightscoutCredential, ("read_token_encrypted",)),
    (StravaToken, ("access_token", "refresh_token")),
)
CURRENT_PREFIX = "fernet1:"


def migrate(*, apply: bool) -> int:
    db = SessionLocal()
    migrated = 0
    try:
        for model, field_names in SECRET_FIELDS:
            for record in db.query(model).yield_per(100):
                for field_name in field_names:
                    value = getattr(record, field_name)
                    if not isinstance(value, str) or value.startswith(CURRENT_PREFIX):
                        continue
                    setattr(record, field_name, encrypt_secret(decrypt_secret(value)))
                    migrated += 1

        if apply:
            db.commit()
        else:
            db.rollback()
    except Exception:
        db.rollback()
        raise
    finally:
        db.close()
    return migrated


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--apply",
        action="store_true",
        help="persist updates (default is a read-only dry run)",
    )
    args = parser.parse_args()
    migrated = migrate(apply=args.apply)
    mode = "Migrated" if args.apply else "Would migrate"
    print(f"{mode} {migrated} legacy secret value(s).")


if __name__ == "__main__":
    main()
