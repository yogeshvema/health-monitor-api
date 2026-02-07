import asyncio
import re
import time
from typing import Optional, Dict
from datetime import datetime
import socket

import httpx
from fastapi import FastAPI, HTTPException, Query, Depends, Header
from pydantic import BaseModel, EmailStr, HttpUrl, Field, field_validator

# Internal imports
from app.telegram_utils import send_telegram_alert
from app.email_utils import send_email_alert

# DynamoDB integration - NO CHANGES TO YOUR CODE!
from app.database import monitor_sync, db_manager

app = FastAPI()

# --- Shared State ---
monitors: Dict[int, dict] = {}
monitors_lock = asyncio.Lock() 

service_health = {
    "last_check_time": None,
    "background_loop_running": False,
    "total_checks_performed": 0,
    "last_error": None,
    "startup_time": datetime.utcnow().isoformat()
}
is_leader = False
leader_election_task = None

def get_instance_id():
    """Get instance identifier (guaranteed unique)"""
    try:
        import requests
        response = requests.get(
            "http://169.254.169.254/latest/meta-data/instance-id",
            timeout=1
        )
        return response.text
    except:
        # Fallback: hostname + unique ID
        import uuid
        return f"{socket.gethostname()}-{str(uuid.uuid4())[:8]}"

INSTANCE_ID = get_instance_id()
print(f"🆔 Instance ID: {INSTANCE_ID}")

# --- Models ---

class ConfigureRequest(BaseModel):
    # Must be provided
    user_id: str
    url: HttpUrl
    # Optional with sensible defaults
    pass_threshold: int = Field(default=1, gt=0)
    fail_threshold: int = Field(default=1, gt=0)
    # Interval in minutes (decimals allowed), default = 1 minute
    interval: float = Field(default=1.0, gt=0)
    # Optional features
    auth_token: Optional[str] = None
    chat_id: Optional[str] = None
    email: Optional[EmailStr] = Field(default=None, example="user@gmail.com")

    @field_validator("email")
    @classmethod
    def validate_flexible_email(cls, v):
        if v is None:
            return v
        v = v.lower().strip()
        local_part = v.split("@")[0]

        if re.search(r"[asdfghjkl]{5,}", local_part):
            raise ValueError("Email looks like random typing. Please provide a valid address.")
        if "." not in v.split("@")[-1]:
            raise ValueError("Email must have a valid domain (e.g., @hyperverge.co)")

        return v

    @field_validator("url", mode="before")
    @classmethod
    def strict_url_validation(cls, v):
        if v is None:
            raise ValueError("URL is compulsory. Please provide a valid URL to monitor.")
        if isinstance(v, str) and not v.startswith(("http://", "https://")):
            raise ValueError("URL must start with http:// or https://")
        return v
    
    @field_validator("user_id")
    @classmethod
    def validate_user_id(cls, v: str):
        v = v.strip()
        # Allows only letters and numbers
        if not re.match(r"^[a-zA-Z0-9]+$", v):
            raise ValueError("User ID can only contain letters and numbers.")
        return v
    
class UpdateRequest(BaseModel):
    user_id: str
    pass_threshold: Optional[int] = Field(None, gt=0)
    fail_threshold: Optional[int] = Field(None, gt=0)
    interval: Optional[float] = Field(None, gt=0)

# --- Monitoring Logic ---
async def check_single_monitor(mid: int, client: httpx.AsyncClient):
    async with monitors_lock:
        if mid not in monitors:
            return
        m = monitors[mid]

    try:
        # 1. Add a User-Agent so websites don't block you as a bot
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "*/*"
        }
        
        # Only add Authorization if the token isn't the placeholder "string"
        if m["auth_token"] and m["auth_token"] != "string":
            headers["Authorization"] = f"Bearer {m['auth_token']}"

        # 2. Tell httpx to follow redirects (follow_redirects=True)
        response = await client.get(
            str(m["url"]), 
            timeout=5, 
            headers=headers, 
            follow_redirects=True 
        )
        
        success = 200 <= response.status_code < 400 
        response_time = response.elapsed.total_seconds() * 1000
    except Exception as e:
        success = False
        response_time = None
        service_health["last_error"] = {"time": datetime.utcnow().isoformat(), "error": str(e)}

    async with monitors_lock:
        if mid not in monitors: return
        m = monitors[mid]
        
        m["last_checked"] = datetime.utcnow().isoformat()
        if response_time: m["last_response_time"] = round(response_time, 2)
        
        if success:
            m["pass_count"] += 1
            m["fail_count"] = 0
        else:
            m["fail_count"] += 1
            m["pass_count"] = 0

        m["recent_results"].append("pass" if success else "fail")
        if len(m["recent_results"]) > 6: m["recent_results"].pop(0)

    # Logic: Priority to consecutive fail threshold
    previous_status = m["status"]
    current_status = "healthy" if success else "unhealthy"


# 1️⃣ FIRST CHECK (new monitor)
    if m.get("is_first_check", False):
        # Use distributed lock to prevent duplicate notifications
        if db_manager.record_notification_sent(mid, 'FIRST_CHECK'):
            try:
                if m.get("chat_id"):
                    await send_telegram_alert(
                        m["chat_id"],
                        f"✅ Monitor added successfully\n"
                        f"🔍 Initial check completed\n"
                        f"Service is currently {'UP' if current_status == 'healthy' else 'DOWN'}: {m['url']}"
                    )
                if m.get("email"):
                    send_email_alert(
                        m["email"],
                        "Monitor Added",
                        f"Initial check completed.\n"
                        f"Service status: {current_status.upper()}\n"
                        f"URL: {m['url']}"
                    )
            except Exception as e:
                service_health["last_error"] = {
                    "time": datetime.utcnow().isoformat(),
                    "error": f"Alert failed (FIRST CHECK): {str(e)}"
                }
        else:
            print(f"⏭️ Skipping duplicate FIRST_CHECK notification for monitor {mid}")
        
        m["is_first_check"] = False
        m["status"] = current_status

    # 2️⃣ SERVICE DOWN (UP → DOWN)
    elif previous_status == "healthy" and current_status == "unhealthy":
        # Prevent duplicate DOWN alerts across instances
        if db_manager.record_notification_sent(mid, 'SERVICE_DOWN'):
            try:
                if m.get("chat_id"):
                    await send_telegram_alert(
                        m["chat_id"],
                        f"🚨 Service DOWN: {m['url']}"
                    )
                if m.get("email"):
                    send_email_alert(
                        m["email"],
                        "Service DOWN Alert",
                        f"Your service is down: {m['url']}"
                    )
            except Exception as e:
                service_health["last_error"] = {
                    "time": datetime.utcnow().isoformat(),
                    "error": f"Alert failed (DOWN): {str(e)}"
                }
            m["status"] = "unhealthy"
        else:
            print(f"⏭️ Skipping duplicate DOWN notification for monitor {mid}")
            m["status"] = "unhealthy"

    # 3️⃣ SERVICE RECOVERED (DOWN → UP)
    elif previous_status == "unhealthy" and current_status == "healthy":
        # Prevent duplicate RECOVERY alerts
        if db_manager.record_notification_sent(mid, 'SERVICE_RECOVERED'):
            try:
                if m.get("chat_id"):
                    await send_telegram_alert(
                        m["chat_id"],
                        f"🟢 Service RECOVERED\nService is UP again: {m['url']}"
                    )
                if m.get("email"):
                    send_email_alert(
                        m["email"],
                        "Service Recovered",
                        f"Your service is back up: {m['url']}"
                    )
            except Exception as e:
                service_health["last_error"] = {
                    "time": datetime.utcnow().isoformat(),
                    "error": f"Alert failed (RECOVERY): {str(e)}"
                }
            m["status"] = "healthy"
        else:
            print(f"⏭️ Skipping duplicate RECOVERY notification for monitor {mid}")
            m["status"] = "healthy"

    # 4️⃣ No state change
    else:
        m["status"] = current_status

    
    # 🆕 Save updated monitor to DynamoDB
    try:
        await monitor_sync.update_monitor_in_db(mid, m)
    except Exception as e:
        print(f"⚠️ Failed to sync monitor {mid} to DynamoDB: {e}")


async def health_check_loop():
    """Only the LEADER instance runs health checks"""
    global is_leader
    service_health["background_loop_running"] = True
    
    # Track the last time each monitor was checked
    last_run_time: Dict[int, float] = {} 

    async with httpx.AsyncClient() as client:
        while True:
            # ✅ Exit loop if no longer leader
            if not is_leader:
                print(f"🛑 {INSTANCE_ID} is no longer leader - stopping health checks")
                service_health["background_loop_running"] = False
                return
            
            now = time.time()
            to_check = []

            async with monitors_lock:
                for mid, m in monitors.items():
                    # Check if enough time has passed based on the user's custom interval
                    last_check = last_run_time.get(mid, 0)
                    interval = m.get("interval", 60)
                    if now - last_check >= interval:
                        to_check.append(mid)
                        last_run_time[mid] = now

            if to_check:
                await asyncio.gather(*(check_single_monitor(mid, client) for mid in to_check))
                service_health["total_checks_performed"] += len(to_check)
            
            # Update service health timestamp
            service_health["last_check_time"] = datetime.utcnow().isoformat()
            
            # 🆕 Periodically save service health to DynamoDB (every 60 seconds)
            if int(now) % 60 == 0:
                try:
                    await monitor_sync.save_service_health(INSTANCE_ID, service_health)
                except Exception as e:
                    print(f"⚠️ Failed to save service health: {e}")
            
            # Sleep for a small "tick" (1 second) to re-evaluate who is due
            await asyncio.sleep(1)

async def leader_election_loop():
    """Continuously try to become/stay leader"""
    global is_leader
    
    while True:
        try:
            # Try to acquire leadership
            became_leader = db_manager.try_acquire_leadership(INSTANCE_ID, lease_duration=60)
            
            if became_leader and not is_leader:
                print(f"👑 {INSTANCE_ID} became LEADER - starting health checks")
                is_leader = True
                # Start health check loop
                asyncio.create_task(health_check_loop())
            
            elif not became_leader and is_leader:
                print(f"👋 {INSTANCE_ID} lost leadership")
                is_leader = False
                # health_check_loop will exit on next iteration
            
            # Check leadership status
            is_leader = db_manager.am_i_leader(INSTANCE_ID)
            
            if is_leader:
                print(f"✅ {INSTANCE_ID} is still LEADER")
            else:
                print(f"⏳ {INSTANCE_ID} is FOLLOWER (waiting...)")
        
        except Exception as e:
            print(f"❌ Leader election error: {e}")
            is_leader = False
        
        # Renew leadership every 30 seconds
        await asyncio.sleep(30)            
async def sync_monitors_from_db():
    """Periodically reload monitors from DB (for multi-instance consistency)"""
    while True:
        try:
            loaded_monitors = await monitor_sync.load_monitors_from_db()
            
            async with monitors_lock:
                # Merge with existing monitors (keep in-memory state fresh)
                for mid, monitor_data in loaded_monitors.items():
                    if mid not in monitors:
                        print(f"📥 New monitor detected: {mid}")
                    monitors[mid] = monitor_data
                
                # Remove deleted monitors
                to_remove = [mid for mid in monitors if mid not in loaded_monitors]
                for mid in to_remove:
                    print(f"🗑️ Monitor {mid} deleted remotely")
                    del monitors[mid]
            
            print(f"🔄 Synced {len(loaded_monitors)} monitors from DynamoDB")
        
        except Exception as e:
            print(f"⚠️ Failed to sync monitors: {e}")
        
        # Sync every 30 seconds
        await asyncio.sleep(30)

@app.on_event("startup")
async def startup_event():
    global monitors
    print("🚀 Starting monitoring service...")

    try:
        # 1️⃣ Load existing monitors
        loaded_monitors = await monitor_sync.load_monitors_from_db()

        # 2️⃣ Patch old monitors (BACKWARD COMPATIBILITY)
        for mid, m in loaded_monitors.items():
            m.setdefault("interval", 60)          # default 60 seconds
            m.setdefault("user_id", "unknown")
            m.setdefault("pass_threshold", 1)
            m.setdefault("fail_threshold", 1)
            m.setdefault("pass_count", 0)
            m.setdefault("fail_count", 0)
            m.setdefault("recent_results", [])
            m.setdefault("status", "unknown")
            m.setdefault("last_checked", None)
            m.setdefault("last_response_time", None)
            m.setdefault("is_first_check", False)

        # 3️⃣ Save patched monitors back to DynamoDB (one-time migration)
        for mid, m in loaded_monitors.items():
            try:
                await monitor_sync.update_monitor_in_db(mid, m)
            except Exception as e:
                print(f"⚠️ Failed to patch monitor {mid}: {e}")

        # 4️⃣ Load into memory
        async with monitors_lock:
            monitors = loaded_monitors

        print(f"✅ Loaded {len(monitors)} monitors from DynamoDB")
    except Exception as e:
        print(f"⚠️ Warning: Could not load monitors from DynamoDB: {e}")
        async with monitors_lock:
            monitors = {}

    asyncio.create_task(leader_election_loop())
    print("✅ Leader election started")
    
    # 6️⃣ Start monitor sync task (all instances stay updated)
    asyncio.create_task(sync_monitors_from_db())
    print("✅ Monitor sync task started")

# --- API Endpoints ---

@app.post("/api/configure")
async def configure(req: ConfigureRequest):
    url_str = str(req.url).rstrip('/')
    
    existing_user_monitors = db_manager.get_monitors_by_user(req.user_id)
    if existing_user_monitors:
        for m in existing_user_monitors:
            if str(m["url"]).rstrip('/') != url_str:
                raise HTTPException(
                    status_code=400, 
                    detail=f"The User ID '{req.user_id}' is already taken by another user."
                )
            else:
                raise HTTPException(
                    status_code=400, 
                    detail="This monitor configuration already exists for your ID."
                )
    current_id = await monitor_sync.get_next_monitor_id()
        
    monitor_data = {
            "user_id": req.user_id,
            "url": url_str,
            "interval": req.interval * 60,  # User defined time
            "pass_threshold": req.pass_threshold,
            "fail_threshold": req.fail_threshold,
            "auth_token": req.auth_token,
            "chat_id": req.chat_id,
            "email": req.email,
            "pass_count": 0,
            "fail_count": 0,
            "recent_results": [],
            "status": "unknown",
            "last_checked": None,
            "last_response_time": None,
            "is_first_check":True
        }
    try:
        await monitor_sync.save_monitor_to_db(current_id, monitor_data)
        print(f"✅ Monitor {current_id} saved to DynamoDB")
    except Exception as e:
        print(f"❌ Failed to save monitor to DynamoDB: {e}")
        raise HTTPException(status_code=500, detail="Failed to save monitor")
    
    # 4. Then update local cache
    async with monitors_lock:
        monitors[current_id] = monitor_data

    return {
        "message": "Monitor added successfully",  
        "monitor_id": current_id,
        "user_id": req.user_id,
        "interval_seconds": req.interval * 60
    }

    
@app.put("/api/update")
async def update_monitor(req: UpdateRequest):
    updated = False
    updated_monitor_id = None

    async with monitors_lock:
        for mid, m in monitors.items():
            if m["user_id"] == req.user_id:
                if req.pass_threshold is not None:
                    m["pass_threshold"] = req.pass_threshold
                if req.fail_threshold is not None:
                    m["fail_threshold"] = req.fail_threshold
                if req.interval is not None:
                    m["interval"] = req.interval * 60

                updated = True
                updated_monitor_id = mid
                
                # 🆕 Update in DynamoDB
                try:
                    await monitor_sync.update_monitor_in_db(mid, m)
                    print(f"✅ Monitor {mid} updated in DynamoDB")
                except Exception as e:
                    print(f"⚠️ Failed to update monitor in DynamoDB: {e}")
                
                break

    if not updated:
        raise HTTPException(
            status_code=404,
            detail=f"No monitor exists for user_id '{req.user_id}'"
        )

    return {
        "message": "Monitor updated successfully",
        "monitor_id": updated_monitor_id,
        "user_id": req.user_id
    }
 

@app.get("/api/my-status")
async def get_my_status(
    user_id: str = Query(..., description="Your unique User ID"),
    url: Optional[str] = Query(None, description="Optional URL for verification")
):
    async with monitors_lock:
        found_monitor = None

        for m in monitors.values():
            if m["user_id"] == user_id:
                found_monitor = m
                break

        # If no monitor exists for this user_id
        if not found_monitor:
            raise HTTPException(
                status_code=404,
                detail=f"No monitor found for user_id '{user_id}'"
            )

        # If user provided URL, validate it matches
        if url:
            url_normalized = url.strip().rstrip('/')
            stored_url = str(found_monitor["url"]).rstrip('/')

            if url_normalized != stored_url:
                raise HTTPException(
                    status_code=404,
                    detail="Monitor not found for this URL"
                )

        # Normal response
        recent = found_monitor["recent_results"]
        uptime_pct = (recent.count("pass") / len(recent) * 100) if recent else 0

        status_icon = "✅" if found_monitor["status"] == "healthy" else "🚨"
        if found_monitor["status"] == "unknown":
            status_icon = "⏳"

        return {
            "user_id": user_id,
            "url": found_monitor["url"],
            "status": found_monitor["status"],
            "message": f"{status_icon} Service is currently {found_monitor['status']}",
            "last_checked": found_monitor["last_checked"],
            "stats": {
                "uptime_percentage": f"{round(uptime_pct, 2)}%",
                "response_time_ms": found_monitor["last_response_time"],
                "check_interval_seconds": found_monitor["interval"]
            }
        }

@app.delete("/api/monitor")
async def delete_monitor(
    user_id: str = Query(..., description="User ID"),
    url: Optional[str] = Query(None, description="Optional URL")
):
    deleted = []

    async with monitors_lock:
        if url:
            # Delete only specific monitor
            url_normalized = url.strip().rstrip('/')

            for mid, m in list(monitors.items()):
                if m["user_id"] == user_id and str(m["url"]).rstrip('/') == url_normalized:
                    del monitors[mid]
                    deleted.append(mid)
                    
                    # 🆕 Delete from DynamoDB
                    try:
                        await monitor_sync.delete_monitor_from_db(mid)
                        print(f"✅ Monitor {mid} deleted from DynamoDB")
                    except Exception as e:
                        print(f"⚠️ Failed to delete monitor from DynamoDB: {e}")
                    
                    break

            if not deleted:
                raise HTTPException(status_code=404, detail="Monitor not found for this user and URL")

        else:
            # Delete ALL monitors for this user_id
            for mid, m in list(monitors.items()):
                if m["user_id"] == user_id:
                    del monitors[mid]
                    deleted.append(mid)
                    
                    # 🆕 Delete from DynamoDB
                    try:
                        await monitor_sync.delete_monitor_from_db(mid)
                        print(f"✅ Monitor {mid} deleted from DynamoDB")
                    except Exception as e:
                        print(f"⚠️ Failed to delete monitor from DynamoDB: {e}")

            if not deleted:
                raise HTTPException(status_code=404, detail="No monitors found for this user_id")

    return {
        "message": "Monitor deleted successfully",
        "user_id": user_id,
        "deleted_monitor_ids": deleted
    }

def get_current_user(authorization: str = Header(...)):
    if not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Invalid token")

    token = authorization.replace("Bearer ", "")

    # Example: fake token decoding
    # Replace with JWT decode or database lookup
    fake_users = {
        "token123": "user1",
        "token456": "user2",
    }

    if token not in fake_users:
        raise HTTPException(status_code=401, detail="Invalid token")

    return fake_users[token]

@app.get("/health")
async def health_check():
    """Health check endpoint for load balancers"""
    
    # Check DynamoDB connectivity
    db_healthy = True
    try:
        # Try to read from DynamoDB
        db_manager.monitors_table.load()
    except Exception as e:
        db_healthy = False
    
    status = {
        "status": "healthy" if db_healthy else "degraded",
        "timestamp": datetime.utcnow().isoformat(),
        "instance_id": INSTANCE_ID,
        "checks": {
            "database": {
                "status": "healthy" if db_healthy else "unhealthy",
                "type": "DynamoDB",
                "message": "Connected" if db_healthy else "Connection failed"
            },
            "background_loop": {
                "status": "healthy" if service_health["background_loop_running"] else "unhealthy",
                "running": service_health["background_loop_running"]
            },
            "monitors": {
                "active_count": len(monitors),
                "total_checks": service_health["total_checks_performed"]
            }
        },
        "uptime": {
            "started_at": service_health["startup_time"],
            "last_check": service_health["last_check_time"]
        }
    }
    
    return status