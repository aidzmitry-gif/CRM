"""Evidence for fixed-window conversion and the current sales board."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from math import ceil
from zoneinfo import ZoneInfo

MINSK = ZoneInfo("Europe/Minsk")


@dataclass(frozen=True)
class DeferredTask:
    task_id: int
    assignee_id: int
    stage: str
    due_at: datetime


def business_day(value: datetime) -> date:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(MINSK).date()


def after_business_day(day: date) -> datetime:
    midnight = datetime.combine(day + timedelta(days=1), datetime.min.time(), MINSK)
    return midnight.astimezone(timezone.utc).replace(tzinfo=None)


def _history(events):
    first = {}
    missing = set()
    previous = None
    last_day = None
    broken = False
    for index, event in enumerate(events):
        origin, target = event.from_stage, event.to_stage
        if origin == target:
            continue
        if previous is not None and origin != previous:
            broken = True
        if origin and origin not in first:
            missing.add(origin)
        last_day = business_day(event.changed_at)
        first.setdefault(target, (index, last_day))
        previous = target
    return first, missing, previous, last_day, broken


def effective_history(events, reversals, *, through=None):
    """Ignore both halves of a confirmed undo when both are visible at this cutoff."""
    if not reversals or not events:
        return events
    by_id = {event.id: (position, event) for position, event in enumerate(events)}
    cancelled = set()
    for undo_id, original_id in reversals.items():
        if undo_id not in by_id or original_id not in by_id:
            continue
        undo_position, undo = by_id[undo_id]
        original_position, original = by_id[original_id]
        if (original_position < undo_position and (through is None or undo.changed_at <= through)
                and original.from_stage != original.to_stage
                and (original.from_stage, original.to_stage) == (undo.to_stage, undo.from_stage)):
            cancelled.update((undo_id, original_id))
    return [event for event in events if event.id not in cancelled] if cancelled else events


def effective_entry_time(deal, events):
    latest = next((event for event in reversed(events) if event.from_stage != event.to_stage), None)
    return latest.changed_at if latest and latest.to_stage == deal.stage else None


def _due_status(due, as_of):
    if due is None:
        return "unknown_due_date"
    if due < as_of:
        return "overdue"
    return "today" if due == as_of else "planned"


def _step(action, due, as_of):
    return _due_status(due, as_of) if (action or "").strip() else "missing"


def _stage_attention(stages, active, steps, stage_days):
    problems = defaultdict(lambda: defaultdict(list))
    for state in ("overdue", "missing"):
        for step in steps[state]:
            problems[step["stage"]][state].append(step)

    rows = []
    for stage in stages:
        code = stage["id"]
        if stage["kind"] not in {"normal", "cond_lost"}:
            continue
        overdue = problems.get(code, {}).get("overdue", [])
        missing = problems.get(code, {}).get("missing", [])
        norm = stage_days.get(code) if stage["kind"] == "normal" else None
        active_deals = active[code]
        over_norm = [] if norm is None else [
            deal for deal in active_deals if deal["days_on_stage"] is not None and deal["days_on_stage"] > norm
        ]
        if not (overdue or missing or over_norm):
            continue
        owners = {
            row["owner_id"] for row in (*overdue, *missing, *over_norm) if row["owner_id"] is not None
        }
        rows.append({
            "stage": code, "title": stage["title"], "active_count": len(active_deals),
            "overdue_count": len(overdue), "missing_count": len(missing),
            "norm_days": norm, "over_norm_count": len(over_norm),
            "overdue_deal_ids": [step["deal_id"] for step in overdue],
            "missing_deal_ids": [step["deal_id"] for step in missing],
            "over_norm_deal_ids": [deal["deal_id"] for deal in over_norm],
            "affected_owner_ids": sorted(owners),
        })
    return sorted(rows, key=lambda row: (
        -row["overdue_count"], -row["missing_count"], -row["over_norm_count"], -row["active_count"],
    ))


def observe(stages, deals, events_by_deal, *, funnel, start, end, as_of, today, window_days,
            stage_days=None, deferred_tasks=None, reversals_by_deal=None, unverified_due_ids=frozenset()):
    stage_kinds = {stage["id"]: stage["kind"] for stage in stages}
    current = defaultdict(list)
    active = defaultdict(list)
    current_unknown = []
    steps = defaultdict(list)
    deferred_contacts = []
    deferred_tasks = deferred_tasks or {}
    reversals_by_deal = reversals_by_deal or {}
    live = as_of == today
    progress_stages = [stage for stage in stages if stage["kind"] in {"normal", "won"}]
    pairs = {
        (source["id"], target["id"]): {"completed": [], "observing": [], "excluded": []}
        for source, target in zip(progress_stages, progress_stages[1:])
        if source["kind"] == "normal"
    }
    for deal in deals:
        raw_history = events_by_deal.get(deal.id, ())
        history = effective_history(raw_history, reversals_by_deal.get(deal.id, {}))
        first, missing, last_stage, event_day, broken = _history(history)
        restored = history is not raw_history and (not history or history[-1].id != raw_history[-1].id)
        if restored and last_stage is None:
            last_stage = raw_history[-1].to_stage
        stage_day = business_day(deal.stage_changed_at) if deal.stage_changed_at else None
        evidence_stage = deal.stage if deal.funnel == funnel else None
        snapshot = live or (stage_day is not None and stage_day <= as_of)
        stage = evidence_stage if snapshot else (None if broken else last_stage)
        if stage in stage_kinds:
            entered = event_day if stage == last_stage and not broken else None if restored else stage_day
            current_deal = {
                "deal_id": deal.id, "owner_id": deal.owner_id,
                "days_on_stage": (as_of - entered).days if entered and entered <= as_of else None,
            }
            current[stage].append(current_deal)
            if live and not deal.closed_date and stage_kinds[stage] in {"normal", "cond_lost"}:
                active[stage].append(current_deal)
                if stage_kinds[stage] == "normal":
                    due = None if deal.id in unverified_due_ids or not deal.next_step_at else business_day(deal.next_step_at)
                    steps[_step(deal.next_step, due, as_of)].append({
                        "deal_id": deal.id, "stage": stage, "owner_id": deal.owner_id, "due_on": due,
                    })
                elif ((contact := deferred_tasks.get(deal.id)) and contact.stage == stage
                      and contact.assignee_id == deal.owner_id):
                    due = business_day(contact.due_at)
                    status = _due_status(due, as_of)
                    item = {"deal_id": deal.id, "stage": stage, "owner_id": contact.assignee_id, "due_on": due,
                            "task_id": contact.task_id, "source": "deferred_contact"}
                    steps[status].append(item)
                    deferred_contacts.append({**item, "status": status})
        elif evidence_stage is not None and (live or stage is None):
            current_unknown.append(deal.id)

        for (source, target), rows in pairs.items():
            entry = first.get(source)
            if entry is None:
                if source in missing or (evidence_stage == source and not history):
                    rows["excluded"].append({"deal_id": deal.id, "reason": "missing_entry"})
                continue
            _, entered = entry
            if not start <= entered <= end:
                continue
            if source in missing:
                rows["excluded"].append({"deal_id": deal.id, "reason": "missing_entry"})
                continue
            destination = first.get(target)
            if broken or (destination is not None and destination[0] < entry[0]):
                rows["excluded"].append({"deal_id": deal.id, "reason": "inconsistent_history"})
                continue
            reached = destination[1] if destination else None
            row = {"deal_id": deal.id, "entered_on": entered, "reached_on": reached}
            if (as_of - entered).days < window_days:
                rows["observing"].append(row)
            else:
                row["duration_days"] = (reached - entered).days if reached else None
                row["within_window"] = row["duration_days"] is not None and row["duration_days"] <= window_days
                rows["completed"].append(row)

    transitions = []
    for (source, target), rows in pairs.items():
        complete = rows["completed"]
        durations = sorted(row["duration_days"] for row in complete if row["within_window"])
        count = len(durations)
        transitions.append({
            "from_stage": source, "to_stage": target, "eligible_count": len(complete),
            "reached_count": count, "observing_count": len(rows["observing"]),
            "conversion_pct": round(100 * count / len(complete), 1) if complete else None,
            "half_within_days": durations[ceil(count * 0.5) - 1] if count else None,
            "ninety_percent_within_days": durations[ceil(count * 0.9) - 1] if count else None,
            **rows,
        })
    counts = {kind: 0 for kind in ("normal", "won", "lost", "cond_lost")}
    for code, kind in stage_kinds.items():
        counts[kind] += len(current[code])
    return {
        "transitions": transitions,
        "current": [{**stage, "count": len(current[stage["id"]]), "deals": current[stage["id"]]} for stage in stages],
        "current_unknown": current_unknown,
        "current_totals": {**counts, "unknown": len(current_unknown), "total": sum(counts.values()) + len(current_unknown)},
        "steps": {state: steps[state] for state in ("overdue", "today", "missing", "unknown_due_date")}
        if live else None,
        "deferred_contacts": deferred_contacts if live else None,
        "attention": _stage_attention(stages, active, steps, stage_days or {}) if live else None,
    }


def _compare_transition(current, previous, minimum_sample):
    current_count, previous_count = current["eligible_count"], previous["eligible_count"]
    change = None
    if not current_count or not previous_count:
        status = "no_completed_observations"
    elif minimum_sample is None:
        status = "threshold_required"
    elif min(current_count, previous_count) < minimum_sample:
        status = "small_sample"
    else:
        status = "comparable"
        current_rate = Decimal(current["reached_count"]) / current_count
        previous_rate = Decimal(previous["reached_count"]) / previous_count
        change = float(round((current_rate - previous_rate) * 100, 1))
    metrics = ("eligible_count", "reached_count", "observing_count", "conversion_pct")
    return {
        "from_stage": current["from_stage"], "to_stage": current["to_stage"],
        "current": {key: current[key] for key in metrics},
        "previous": {key: previous[key] for key in metrics},
        "status": status, "change_percentage_points": change,
    }


def compare_quarter(stages, deals, events_by_deal, current, *,
                    quarter, funnel, start, end, as_of, today, window_days, minimum_sample,
                    reversals_by_deal=None):
    year, number = int(quarter[:4]), int(quarter[-1])
    quarter_start = date(year, (number - 1) * 3 + 1, 1)
    if as_of.year != year or (as_of.month - 1) // 3 + 1 != number:
        return {"available": False, "reason": "cutoff_outside_quarter"}
    if start != quarter_start or end != as_of:
        return {"available": False, "reason": "period_mismatch"}

    days = (as_of - quarter_start).days + 1
    previous_start = quarter_start - timedelta(days=days)
    previous_end = quarter_start - timedelta(days=1)
    cutoff = after_business_day(previous_end)
    prior_deals = [deal for deal in deals if deal.created_at < cutoff]
    prior_events = {
        deal.id: [event for event in events_by_deal.get(deal.id, ()) if event.changed_at < cutoff]
        for deal in prior_deals
    }
    previous_params = {"date_from": previous_start, "date_to": previous_end, "as_of": previous_end}
    stage_codes = {stage["id"] for stage in stages}
    reversals_by_deal = reversals_by_deal or {}
    has_history = any(
        event.from_stage != event.to_stage
        and (event.from_stage in stage_codes or event.to_stage in stage_codes)
        and business_day(event.changed_at) >= previous_start
        for deal_id, events in prior_events.items()
        for event in effective_history(events, reversals_by_deal.get(deal_id, {}))
    )
    result = {"available": has_history, "days": days, "previous_period": previous_params,
              "minimum_sample": minimum_sample, "transitions": []}
    if not has_history:
        return {**result, "reason": "no_previous_history"}

    previous = observe(stages, prior_deals, prior_events, funnel=funnel, start=previous_start,
                       end=previous_end, as_of=previous_end, today=today, window_days=window_days,
                       reversals_by_deal=reversals_by_deal)
    result["transitions"] = [
        _compare_transition(main, earlier, minimum_sample)
        for main, earlier in zip(current["transitions"], previous["transitions"], strict=True)
    ]
    return result
