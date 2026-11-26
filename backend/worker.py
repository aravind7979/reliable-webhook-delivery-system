import time
import httpx
from datetime import datetime, timezone
from database import SessionLocal
from models import Event

def claim_next_event(db):
    now = datetime.now(timezone.utc)
    
    event = (
        db.query(Event).filter(Event.status.in_(["pending", "failed"]))
        .filter(Event.next_retry_at <= now)
        .order_by(Event.created_at.asc())
        .with_for_update(skip_locked=True).first()
    )

    if not event:
        return None

    event.status = "processing"
    event.attempts += 1
    db.commit()
    db.refresh(event)

    return event

def delivery_event(event, db):
    print(f"[Worker] Delivering Event {event.id} to {event.destination_url} (Attempt {event.attempts})...")

    try:
        with httpx.Client(timeout=10.0) as client:
            response = client.post(
                event.destination_url,
                json = event.payload,
                headers = {"Content-Type": "application/json"}
            )

        if 200 <= response.status_code < 300:
            event.status = "delivered"
            print(f"[Worker] SUCCESS: Event {event.id} is delivered with HTTP {response.status_code}!")
        else:
            event.status = "failed"
            print(f"[Worker] FAILED: Event {event.id} returned HTTP {response.status_code}")

    except Exception as e:
        event.status = "failed"
        print(f"[Worker] ERROR: Event {event.id} failed due to network exception: {str(e)}")

    finally:
        db.commit()

def run_worker():
    print("=" * 50)
    print("🚀 Background Webhook Worker is running...")
    print("Polling database for pending events. Press Ctrl+C to stop.")
    print("=" * 50)

    while True:
        db = SessionLocal()
        try:
            event = claim_next_event(db)
            if event:
                delivery_event(event, db)
            else:
                time.sleep(2)

        except Exception as err:
            print(f"[Worker] Unexcepted error in worker lopp: {err}")
            time.sleep(2)

        finally:
            db.close()

if __name__ == "__main__":
    run_worker()