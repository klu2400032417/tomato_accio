from app.core.errors import AppError

ALLOWED_TRANSITIONS: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}

TRANSITION_ROLES: dict[tuple[str, str], set[str]] = {
    ("PLACED", "ACCEPTED"): {"restaurant", "admin"},
    ("ACCEPTED", "READY"): {"restaurant", "admin"},
    ("READY", "PICKED_UP"): {"rider", "admin"},
    ("PICKED_UP", "DELIVERED"): {"rider", "admin"},
    ("PLACED", "CANCELLED"): {"customer", "restaurant", "admin"},
    ("ACCEPTED", "CANCELLED"): {"customer", "restaurant", "admin"},
    ("READY", "CANCELLED"): {"customer", "restaurant", "admin"},
}

TERMINAL_STATES = {"DELIVERED", "CANCELLED"}


def validate_transition(
    current_status: str,
    target_status: str,
    actor_role: str,
    payment_status: str,
) -> None:
    """Validate order status transition, actor role, and payment precondition.

    Raises AppError with appropriate HTTP status and machine-readable code.
    """
    allowed_next = ALLOWED_TRANSITIONS.get(current_status, set())
    if target_status not in allowed_next:
        raise AppError(
            409,
            "INVALID_STATE_TRANSITION",
            f"Cannot transition order from '{current_status}' to '{target_status}'",
            {
                "from": current_status,
                "to": target_status,
                "allowed_next": sorted(allowed_next),
            },
        )

    allowed_roles = TRANSITION_ROLES.get((current_status, target_status), {"admin"})
    if actor_role not in allowed_roles:
        raise AppError(
            403,
            "FORBIDDEN",
            f"Role '{actor_role}' cannot transition order from '{current_status}' to '{target_status}'",
            {"required_roles": sorted(allowed_roles)},
        )

    if target_status == "ACCEPTED" and payment_status != "SUCCEEDED":
        raise AppError(
            409,
            "PAYMENT_REQUIRED",
            f"Order cannot be accepted while payment_status is '{payment_status}'",
            {"payment_status": payment_status},
        )
