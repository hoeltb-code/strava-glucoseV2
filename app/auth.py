# app/auth.py
from fastapi import APIRouter, Depends, HTTPException, Request
from pydantic import BaseModel
from sqlalchemy.orm import Session
from passlib.context import CryptContext

from app.database import get_db
from app import models
from app.auth_security import clear_login_failures, login_rate_limit_retry_after, record_login_failure

router = APIRouter(prefix="/auth", tags=["auth"])

# Contexte de hashage des mots de passe
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")


class AuthCredentials(BaseModel):
    email: str
    password: str


@router.post("/signup")
def signup(credentials: AuthCredentials, db: Session = Depends(get_db)):
    """
    Crée un nouvel utilisateur avec email + mot de passe.
    Le mot de passe est stocké sous forme hashée.
    """
    # Vérifie si l'email existe déjà
    existing_user = db.query(models.User).filter(models.User.email == credentials.email).first()
    if existing_user:
        raise HTTPException(status_code=400, detail="Email already registered")

    # Hash du mot de passe
    hashed_pw = pwd_context.hash(credentials.password)

    # Création du nouvel utilisateur
    user = models.User(email=credentials.email, password_hash=hashed_pw)
    db.add(user)
    db.commit()
    db.refresh(user)

    return {"message": "User created successfully", "user_id": user.id}


@router.post("/login")
def login(request: Request, credentials: AuthCredentials, db: Session = Depends(get_db)):
    """
    Vérifie l'email et le mot de passe.
    Pour l'instant, on renvoie juste un message + user_id si c'est ok.
    Ça suffit largement pour continuer le développement de la v6 en local.
    """
    retry_after = login_rate_limit_retry_after(db, request, credentials.email)
    if retry_after is not None:
        raise HTTPException(
            status_code=429,
            detail="Trop de tentatives de connexion. Réessayez plus tard.",
            headers={"Retry-After": str(retry_after)},
        )

    user = db.query(models.User).filter(models.User.email == credentials.email).first()

    # Si l'utilisateur n'existe pas ou que le mot de passe est mauvais
    if not user or not pwd_context.verify(credentials.password, user.password_hash):
        retry_after = record_login_failure(db, request, credentials.email)
        if retry_after is not None:
            raise HTTPException(
                status_code=429,
                detail="Trop de tentatives de connexion. Réessayez plus tard.",
                headers={"Retry-After": str(retry_after)},
            )
        raise HTTPException(status_code=400, detail="Invalid email or password")

    clear_login_failures(db, request, credentials.email)
    return {
        "message": "Login successful",
        "user_id": user.id,
        "email": user.email,
    }
