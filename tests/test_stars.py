"""Оплаты и незавершённые операции защищают записи в Remnawave."""

import pytest

from common.models.db import StarsCharge, StarsOrder
from rw_cleaner.cleanup import EXIT_AUTO_STOP, EXIT_OK
from rw_cleaner.rules import TIER_ALL, TIER_NEVER_PAID, load_db_facts
from tests.helpers import NOW, FakeRwms, add_user, days_ago
from tests.test_cleaner_run import make_config, run, seed
from tests.test_rules import expired, snap


def order(uid, **other):
    fields = {
        "id": "order",
        "user_id": uid,
        "telegram_id": 101,
        "bot_id": 123,
        "channel": "site",
        "price": 99,
        "days": 30,
        "tariff_id": "month",
        "created_at": days_ago(240),
        "expires_at": days_ago(240),
        "first_charge": "first",
        "checkout_id": "approved",
        "recurring": False,
    }
    return StarsOrder(**{**fields, **other})


def charge(status="paid", **other):
    return StarsCharge(
        **{
            "id": "first",
            "order_id": "order",
            "amount": 99,
            "paid_at": days_ago(200),
            "status": status,
            **other,
        }
    )


@pytest.mark.parametrize("status", ["paid", "refunded"])
def test_stars_only_is_not_never_paid(session_factory, status):
    with session_factory() as session:
        uid = add_user(session, "buyer", expire_at=days_ago(120)).id
        other = add_user(session, "other", expire_at=days_ago(120)).id
        session.add(order(uid))
        session.flush()
        session.add(
            charge(
                status,
                credited_at=days_ago(199),
                refunded_at=days_ago(160) if status == "refunded" else None,
            )
        )
        session.commit()
        facts = load_db_facts(session, snap("buyer"), NOW, 14)
        control = load_db_facts(session, snap("other"), NOW, 14)
    assert facts.ever_paid and facts.last_payment_at == days_ago(200)
    assert (
        not facts.recent_payment
        and not expired(db=facts, tier=TIER_NEVER_PAID).candidate
    )
    assert control.user_id == other and not control.ever_paid


@pytest.mark.parametrize(
    "extra",
    [
        {"status": "pending"},
        {"status": "review"},
        {"status": "unknown"},
        {},
        {"credited_at": days_ago(1)},
        {"credited_at": days_ago(200), "refund_requested_at": days_ago(70)},
        {"status": "refunded", "refunded_at": days_ago(100), "effects_pending": True},
        {"status": "refunded", "refunded_at": days_ago(1)},
    ],
)
def test_unfinished_payments_protect_remote_record(tmp_path, session_factory, extra):
    panel = FakeRwms()
    uid = seed(session_factory, panel, "buyer")
    seed(session_factory, panel, "plain")
    with session_factory() as session:
        session.add(order(uid))
        session.flush()
        session.add(charge(**extra))
        session.commit()
    _, summary = run(
        make_config(tmp_path, execute=True, tier=TIER_ALL), session_factory, panel
    )
    assert summary.exit_code == EXIT_OK and panel.deleted == ["plain"]


@pytest.mark.parametrize(
    "kind", ["recent", "active", "stopping", "cancelled", "precheckout"]
)
def test_subscription_and_order_protection_even_without_sales(
    session_factory, monkeypatch, kind
):
    monkeypatch.delenv("STARS_BOT_ID", raising=False)
    with session_factory() as session:
        uid = add_user(session, "buyer", expire_at=days_ago(120)).id
        session.add(
            order(
                uid,
                recurring=kind != "recent",
                first_charge=None if kind in ("precheckout", "recent") else "first",
                created_at=days_ago(1 if kind == "recent" else 240),
                expires_at=days_ago(-1 if kind == "precheckout" else 240),
                cancel_requested_at=days_ago(30) if kind == "stopping" else None,
                cancelled_at=days_ago(40) if kind == "cancelled" else None,
            )
        )
        session.commit()
        facts = load_db_facts(session, snap("buyer"), NOW, 14)
    assert facts.has_recurrent == (kind in ("active", "stopping", "precheckout"))
    assert expired(db=facts, tier=TIER_ALL).candidate == (kind == "cancelled")


@pytest.mark.parametrize("model", [StarsOrder, StarsCharge])
def test_missing_table_stops_scan_before_rwms(tmp_path, session_factory, engine, model):
    panel = FakeRwms()
    seed(session_factory, panel, "buyer")
    model.__table__.drop(engine)
    _, summary = run(make_config(tmp_path, execute=True), session_factory, panel)
    assert (
        summary.exit_code == EXIT_AUTO_STOP
        and summary.stop_reason == "payment_schema_unreadable"
    )
    assert not panel.stream_calls and not panel.delete_calls
