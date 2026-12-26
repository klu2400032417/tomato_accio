import uuid

from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.database import get_db
from app.core.errors import AppError
from app.core.models import Restaurant, Rider, User
from app.core.schemas import (
    AuthResponse,
    LoginRequest,
    RegisterRequest,
    UserMeResponse,
)
from app.core.security import (
    AuthUser,
    create_access_token,
    get_current_user,
    hash_password,
    verify_password,
)

router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.post("/register", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
async def register(payload: RegisterRequest, db: AsyncSession = Depends(get_db)) -> AuthResponse:
    user_id = uuid.uuid4()
    user = User(
        id=user_id,
        email=payload.email,
        password_hash=hash_password(payload.password),
        role=payload.role,
        name=payload.name or payload.email.split("@")[0],
    )
    db.add(user)
    try:
        await db.flush()
    except IntegrityError:
        await db.rollback()
        raise AppError(409, "EMAIL_ALREADY_EXISTS", "A user with this email already exists")

    if payload.role == "restaurant":
        db.add(
            Restaurant(
                id=user_id,
                name=user.name,
                lat=payload.lat if payload.lat is not None else 12.9716,
                lng=payload.lng if payload.lng is not None else 77.5946,
            )
        )
    elif payload.role == "rider":
        db.add(
            Rider(
                id=user_id,
                name=user.name,
                capacity=payload.capacity,
                active_order_count=0,
                is_online=False,
                lat=payload.lat,
                lng=payload.lng,
            )
        )

    await db.commit()

    token = create_access_token(user.id, user.role, user.email)
    return AuthResponse(
        id=user.id,
        email=user.email,
        role=user.role,  # type: ignore[arg-type]
        name=user.name,
        token=token,
    )


@router.post("/login", response_model=AuthResponse)
async def login(payload: LoginRequest, db: AsyncSession = Depends(get_db)) -> AuthResponse:
    email = payload.email.strip().lower()
    user = await db.scalar(select(User).where(User.email == email))
    if user is None or not verify_password(payload.password, user.password_hash):
        raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

    token = create_access_token(user.id, user.role, user.email)
    return AuthResponse(
        id=user.id,
        email=user.email,
        role=user.role,  # type: ignore[arg-type]
        name=user.name,
        token=token,
    )


@router.get("/me", response_model=UserMeResponse)
async def me(user: AuthUser = Depends(get_current_user)) -> UserMeResponse:
    return UserMeResponse(id=user.id, email=user.email, role=user.role)  # type: ignore[arg-type]
