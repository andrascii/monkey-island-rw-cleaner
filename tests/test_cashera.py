"""Защита записей Cashera на локальной БД и поддельной панели."""

import pytest

from common.models.db import CasheraPayment, CasheraSubscription
from rw_cleaner.cleanup import EXIT_AUTO_STOP, EXIT_OK
from rw_cleaner.rules import TIER_ALL, TIER_NEVER_PAID, load_db_facts
from tests.helpers import NOW, FakeRwms, add_user, days_ago
from tests.test_cleaner_run import make_config, run, seed
from tests.test_rules import expired, snap


def cashera_row(model, user_id, status, **other):
    return model(
        id=1, user_id=user_id, external_id="order", amount=24900, days=30,
        tariff_id="month", currency="RUB", status=status, created_at=days_ago(240),
        **other,
    )


@pytest.mark.parametrize("status", [
    "creating", "creation_unknown", "pending_agreement", "active", "past_due", "unknown",
    "cancelled", "failed",
])
def test_unconfirmed_cancellation_stays_protected(session_factory, status):
    with session_factory() as session:
        uid = add_user(session, "buyer", expire_at=days_ago(120)).id
        session.add(cashera_row(
            CasheraSubscription, uid, status, interval="monthly", renewal_days=30,
            renewal_tariff_id="month", renewal_amount=24900, cancel_requested_at=days_ago(40),
        ))
        session.commit()
        facts = load_db_facts(session, snap("buyer"), NOW, 14)
    assert facts.has_recurrent == (status not in ("failed", "cancelled"))
    assert expired(db=facts, tier=TIER_ALL).candidate != facts.has_recurrent


@pytest.mark.parametrize("status", ["paid", "refunded", "chargeback"])
def test_cashera_payment_history_includes_refunds(session_factory, status):
    with session_factory() as session:
        uid = add_user(session, "buyer", expire_at=days_ago(120)).id
        session.add(cashera_row(
            CasheraPayment, uid, status, credited_at=days_ago(199), paid_at=days_ago(200),
        ))
        session.commit()
        facts = load_db_facts(session, snap("buyer"), NOW, 14)
    assert facts.last_payment_at == days_ago(200) and facts.ever_paid
    assert facts.recent_payment is None
    assert not expired(db=facts, tier=TIER_NEVER_PAID).candidate


@pytest.mark.parametrize("status, extra", [
    ("paid", {"credited_at": days_ago(1)}), ("pending", {}), ("paid", {}),
    ("unknown", {}), ("refunded", {"refunded_at": days_ago(1)}),
])
def test_open_and_recent_cashera_payments_stop_cleanup(tmp_path, session_factory, status, extra):
    rwms = FakeRwms()
    uid = seed(session_factory, rwms, "buyer")
    seed(session_factory, rwms, "plain")
    with session_factory() as session:
        session.add(cashera_row(CasheraPayment, uid, status, **extra))
        session.commit()
    _, summary = run(make_config(tmp_path, execute=True, tier=TIER_ALL), session_factory, rwms)
    assert summary.exit_code == EXIT_OK
    assert rwms.deleted == ["plain"]


@pytest.mark.parametrize("model", [CasheraPayment, CasheraSubscription])
def test_missing_cashera_table_stops_scan(tmp_path, session_factory, engine, model):
    rwms = FakeRwms()
    seed(session_factory, rwms, "buyer")
    model.__table__.drop(engine)
    _, summary = run(make_config(tmp_path, execute=True), session_factory, rwms)
    assert summary.exit_code == EXIT_AUTO_STOP
    assert summary.stop_reason == "payment_schema_unreadable"
    assert not rwms.stream_calls
    assert not rwms.delete_calls
