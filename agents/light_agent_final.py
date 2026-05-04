"""
================================================================================
  LIGHTING AGENT v2 — Ayuvanaa Smart Lighting Workshop
================================================================================
  ROLE     : Decision + Action Layer — receives named events, maintains state
             machine, decides brightness, controls LED, stores behaviour patterns
  UPGRADES :
    1. Fixed 5-minute timeout bug (light now actually turns off)
    2. Proper State Machine with named states
    3. Comfort level + time period used in brightness decision
    4. Behaviour pattern storage in SQLite (LTM)
    5. Detailed section comments for teaching
  AUTHOR   : Pragyatmika Workshop
================================================================================

  AGENT PIPELINE POSITION:

  [SENSOR AGENT]
       |
       | named event JSON via MQTT (home/agents/events)
       v
  [LIGHTING AGENT]  <-- YOU ARE HERE
       |
       | command JSON via MQTT (home/actuators/light)
       v
  [ESP32 LED Actuator]

================================================================================

  STATE MACHINE DIAGRAM:
  
  ┌─────────────┐   motion_detected    ┌─────────────┐
  │             │ ──────────────────►  │             │
  │    IDLE     │                      │    ACTIVE   │
  │  light=OFF  │ ◄──────────────────  │  light=ON   │
  └─────────────┘   no_motion > 5min   └─────────────┘
        │                                     │
        │                                     │ no_motion
        │                                     ▼
        │                              ┌─────────────┐
        │                              │   WAITING   │
        └──────────────────────────────│ light=ON    │
                  5 min elapsed        │ countdown   │
                                       └─────────────┘

================================================================================
"""

# ─────────────────────────────────────────────────────────────────────────────
# SECTION 1 — IMPORTS
# ─────────────────────────────────────────────────────────────────────────────

import json
import time
import datetime
import sqlite3
import threading                       # For the timeout watchdog loop
from enum import Enum                  # For named states in state machine
import paho.mqtt.client as mqtt

# ─────────────────────────────────────────────────────────────────────────────
# SECTION 2 — MQTT CONFIGURATION
# ─────────────────────────────────────────────────────────────────────────────

BROKER   = "b89840b25a1a4ec595b4f31d1b09fea3.s1.eu.hivemq.cloud"
PORT     = 8883
USERNAME = "Pragyatmika"
PASSWORD = "Pragyatmika1"

EVENT_TOPIC = "home/agents/events"        # named events IN from Sensor Agent
LIGHT_TOPIC = "home/actuators/light"      # light commands OUT to ESP32

# ─────────────────────────────────────────────────────────────────────────────
# SECTION 3 — STATE MACHINE DEFINITION
# ─────────────────────────────────────────────────────────────────────────────
#
#  WHY A STATE MACHINE?
#  Without a state machine, the agent reacts to each message independently.
#  It has no memory of what it was doing before.
#  A state machine gives the agent CONTEXT — it knows what state it is in
#  and only allows transitions that make logical sense.
#
#  STATES:
#  IDLE    — no motion, light is OFF, agent is waiting
#  ACTIVE  — motion detected, light is ON, agent is serving
#  WAITING — motion stopped, light is still ON, counting down to turn off
#
#  VALID TRANSITIONS:
#  IDLE    → ACTIVE   (motion detected)
#  ACTIVE  → WAITING  (motion stopped)
#  WAITING → ACTIVE   (motion detected again — reset countdown)
#  WAITING → IDLE     (5 minutes elapsed with no motion — turn off)

class RoomState(Enum):
    IDLE    = "idle"      # No motion, light OFF
    ACTIVE  = "active"    # Motion detected, light ON
    WAITING = "waiting"   # No motion but light still ON, counting down

# ─────────────────────────────────────────────────────────────────────────────
# SECTION 4 — BRIGHTNESS POLICY
# ─────────────────────────────────────────────────────────────────────────────
#
#  WHY A POLICY FUNCTION?
#  Brightness is not a fixed rule. It depends on multiple inputs:
#  - comfort_level (from temperature + humidity combined)
#  - time_period   (morning needs softer light, afternoon needs more)
#
#  This is the Decision Policy in action — multiple inputs → one decision.
#
#  BRIGHTNESS TABLE:
#
#  Time Period  | Comfort Level | Brightness
#  ─────────────┼───────────────┼───────────
#  morning      | any           | 40  (soft wake-up light)
#  night        | any           | 20  (minimal, sleep-friendly)
#  afternoon    | comfortable   | 50
#  afternoon    | warm          | 65
#  afternoon    | hot           | 80
#  afternoon    | very_hot      | 95  (bright so fans/AC feel justified)
#  evening      | comfortable   | 55
#  evening      | warm          | 70
#  evening      | hot/very_hot  | 85

def calculate_brightness(comfort_level, time_period):
    """
    Determine LED brightness based on comfort level and time of day.
    
    INPUTS:
        comfort_level (str): "comfortable" / "warm" / "hot" / "very_hot"
        time_period   (str): "morning" / "afternoon" / "evening" / "night"
    
    OUTPUT:
        brightness (int): 0 to 100
    
    TEACHING NOTE:
    This function represents the Decision Policy Agent concept.
    It takes multiple inputs and produces one calibrated output.
    It is not a single if/else — it is a policy table.
    """

    # Night and morning override comfort — time takes priority
    if time_period == "night":
        return 20   # Always dim at night
    if time_period == "morning":
        return 40   # Always soft in morning

    # Afternoon and evening — comfort level determines brightness
    brightness_map = {
        ("afternoon", "comfortable") : 50,
        ("afternoon", "warm")        : 65,
        ("afternoon", "hot")         : 80,
        ("afternoon", "very_hot")    : 95,
        ("evening",   "comfortable") : 55,
        ("evening",   "warm")        : 70,
        ("evening",   "hot")         : 85,
        ("evening",   "very_hot")    : 85,
    }

    return brightness_map.get((time_period, comfort_level), 60)  # 60 is safe default


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 5 — BEHAVIOUR PATTERN STORAGE (LTM)
# ─────────────────────────────────────────────────────────────────────────────
#
#  WHY STORE BEHAVIOUR PATTERNS?
#  Over time the system learns:
#  - When does motion typically happen in this room?
#  - What brightness was used at what times?
#  - How long does the person typically stay in the room?
#
#  This data can later be used to:
#  - Pre-warm the light before expected arrival
#  - Adjust timeout duration based on historical stay time
#  - Detect anomalies (no motion at 8am when person is always active)

DB_PATH = "lighting_ltm.db"


def init_ltm():
    """
    Create LTM table for behaviour pattern storage.
    
    TABLE: lighting_events
    - timestamp     : exact time of event
    - hour          : hour of day for pattern learning
    - state_from    : which state we were in
    - state_to      : which state we moved to
    - brightness    : what brightness was set
    - comfort_level : what comfort level triggered this
    - time_period   : morning/afternoon/evening/night
    """
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS lighting_events (
            id            INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp     TEXT,
            hour          INTEGER,
            state_from    TEXT,
            state_to      TEXT,
            brightness    INTEGER,
            comfort_level TEXT,
            time_period   TEXT
        )
    """)
    conn.commit()
    conn.close()
    print("[LTM] Lighting behaviour database initialised")


def store_behaviour(state_from, state_to, brightness, comfort_level, time_period):
    """
    Record every state transition into LTM.
    Over many days, this builds a map of room behaviour patterns.
    """
    now = datetime.datetime.now()
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO lighting_events 
        (timestamp, hour, state_from, state_to, brightness, comfort_level, time_period)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    """, (now.isoformat(), now.hour,
          state_from, state_to, brightness, comfort_level, time_period))
    conn.commit()
    conn.close()


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 6 — AGENT STATE (Short Term Memory — STM)
# ─────────────────────────────────────────────────────────────────────────────
#
#  WHY A STATE DICTIONARY?
#  This is the agent's Short Term Memory — what it remembers RIGHT NOW.
#  It persists across MQTT messages within the same session.
#  Without this, the agent forgets everything between messages.
#
#  FIELDS:
#  current_state  : current state machine state
#  light_on       : is the LED currently on?
#  brightness     : current brightness level
#  last_motion_ts : timestamp of last motion detection (fixes the 5-min bug)
#  last_comfort   : last known comfort level (for logging)
#  last_period    : last known time period   (for logging)

agent_state = {
    "current_state"  : RoomState.IDLE,
    "light_on"       : False,
    "brightness"     : 0,
    "last_motion_ts" : None,
    "last_comfort"   : "comfortable",
    "last_period"    : "morning"
}

NO_MOTION_TIMEOUT = 300   # 5 minutes in seconds — time before light turns off


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 7 — LIGHT CONTROL FUNCTIONS
# ─────────────────────────────────────────────────────────────────────────────

def turn_light_on(client, brightness, comfort_level, time_period):
    """
    Send ON command to ESP32 LED actuator via MQTT.
    Updates agent STM.
    Records transition in LTM.
    """
    command = {
        "command"    : "ON",
        "brightness" : brightness
    }
    client.publish(LIGHT_TOPIC, json.dumps(command))

    prev_state = agent_state["current_state"].value
    agent_state["light_on"]     = True
    agent_state["brightness"]   = brightness
    agent_state["current_state"] = RoomState.ACTIVE
    agent_state["last_comfort"] = comfort_level
    agent_state["last_period"]  = time_period

    print(f"[LIGHTING AGENT] ✅ Light ON  | Brightness: {brightness} | "
          f"Comfort: {comfort_level} | Period: {time_period}")

    store_behaviour(prev_state, RoomState.ACTIVE.value,
                    brightness, comfort_level, time_period)


def turn_light_off(client):
    """
    Send OFF command to ESP32 LED actuator via MQTT.
    Updates agent STM.
    Records transition in LTM.
    Transitions state machine back to IDLE.
    """
    command = {
        "command"    : "OFF",
        "brightness" : 0
    }
    client.publish(LIGHT_TOPIC, json.dumps(command))

    prev_state = agent_state["current_state"].value
    agent_state["light_on"]      = False
    agent_state["brightness"]    = 0
    agent_state["current_state"] = RoomState.IDLE
    agent_state["last_motion_ts"] = None   # Reset motion timestamp

    print(f"[LIGHTING AGENT] ❌ Light OFF | No motion for {NO_MOTION_TIMEOUT}s | "
          f"State → IDLE")

    store_behaviour(prev_state, RoomState.IDLE.value,
                    0, agent_state["last_comfort"], agent_state["last_period"])


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 8 — TIMEOUT WATCHDOG (Fixes the 5-Minute Bug)
# ─────────────────────────────────────────────────────────────────────────────
#
#  WHY THE ORIGINAL CODE FAILED:
#  The original lighting_agent.py only checked the timeout WHEN a message arrived.
#  If no motion is happening, MQTT messages from ESP32 still come (motion=0).
#  BUT if the broker is slow, messages gap out, or timing is off,
#  the idle check never triggers properly.
#
#  THE FIX:
#  A separate background thread runs every 10 seconds independently.
#  It checks: "Has it been more than 5 minutes since last motion?"
#  If YES, it turns off the light — regardless of what MQTT is doing.
#  This is a WATCHDOG pattern — a safety loop that runs independently.
#
#  This is also an important Agentic AI concept:
#  Slow loops and fast loops running in parallel, each doing their own job.

def timeout_watchdog(client):
    """
    Background thread that checks for motion timeout every 10 seconds.
    
    TEACHING CONCEPT: This is the SLOW LOOP.
    The MQTT message handler is the FAST LOOP.
    Both run in parallel. Neither blocks the other.
    
    LOGIC:
    - Run every 10 seconds
    - If state is WAITING and last_motion was more than 5 min ago → turn off
    - If state is IDLE → nothing to do
    - If state is ACTIVE → should not happen (active means motion is present)
    """
    print("[WATCHDOG] Timeout watchdog started — checking every 10 seconds")

    while True:
        time.sleep(10)   # Check every 10 seconds

        current = agent_state["current_state"]
        last_ts = agent_state["last_motion_ts"]

        if current == RoomState.WAITING and last_ts is not None:
            elapsed = time.time() - last_ts

            print(f"[WATCHDOG] State: WAITING | "
                  f"Elapsed since last motion: {int(elapsed)}s / {NO_MOTION_TIMEOUT}s")

            if elapsed >= NO_MOTION_TIMEOUT:
                print("[WATCHDOG] ⏰ Timeout reached — turning light OFF")
                turn_light_off(client)

        elif current == RoomState.IDLE:
            pass   # Nothing to do — light is already off


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 9 — MQTT CALLBACKS AND STATE MACHINE LOGIC
# ─────────────────────────────────────────────────────────────────────────────

def on_connect(client, userdata, flags, rc):
    """Called when agent connects to MQTT broker."""
    if rc == 0:
        print("[LIGHTING AGENT] Connected to MQTT broker successfully")
        client.subscribe(EVENT_TOPIC)
        print(f"[LIGHTING AGENT] Listening for events on: {EVENT_TOPIC}")
    else:
        print(f"[LIGHTING AGENT] Connection failed: {rc}")


def on_message(client, userdata, msg):
    """
    Called when a named event arrives from Sensor Agent.
    
    THIS IS THE STATE MACHINE IN ACTION.
    
    FLOW:
    1. Decode named event from Sensor Agent
    2. Check confidence — ignore low confidence events
    3. Apply state machine transitions based on event type
    4. Control light based on new state
    
    STATE TRANSITIONS:
    
    Event: motion_detected
        IDLE    → turn ON  → ACTIVE
        ACTIVE  → adjust brightness if changed (stay ACTIVE)
        WAITING → turn ON  → ACTIVE (reset countdown)
    
    Event: no_motion
        IDLE    → do nothing (light already off)
        ACTIVE  → start countdown → WAITING
        WAITING → do nothing (watchdog handles the timeout)
    """

    # Step 1 — Decode event
    try:
        event = json.loads(msg.payload.decode())
    except json.JSONDecodeError:
        print("[LIGHTING AGENT] ERROR: Could not decode event")
        return

    event_type    = event.get("event_type", "")
    comfort_level = event.get("comfort_level", "comfortable")
    time_period   = event.get("time_period", "afternoon")
    confidence    = event.get("confidence", 0.0)

    print(f"\n[LIGHTING AGENT] Event received: {event_type} | "
          f"Confidence: {confidence} | Comfort: {comfort_level} | Period: {time_period}")

    # Step 2 — Confidence gate
    # If confidence is below 0.6, ignore the event — sensor might be noisy
    if confidence < 0.60:
        print(f"[LIGHTING AGENT] ⚠️  Low confidence ({confidence}) — event ignored")
        return

    current = agent_state["current_state"]
    print(f"[LIGHTING AGENT] Current state: {current.value}")

    # Step 3 — State machine transitions

    # ── EVENT: MOTION DETECTED ──────────────────────────────────────────────
    if event_type == "motion_detected":

        agent_state["last_motion_ts"] = time.time()   # Always update motion timestamp
        brightness = calculate_brightness(comfort_level, time_period)

        if current == RoomState.IDLE:
            # IDLE → ACTIVE: First motion, turn light on
            print("[LIGHTING AGENT] Transition: IDLE → ACTIVE")
            turn_light_on(client, brightness, comfort_level, time_period)

        elif current == RoomState.ACTIVE:
            # ACTIVE → ACTIVE: Still in motion, adjust brightness if needed
            if brightness != agent_state["brightness"]:
                print(f"[LIGHTING AGENT] Adjusting brightness: "
                      f"{agent_state['brightness']} → {brightness}")
                turn_light_on(client, brightness, comfort_level, time_period)
            else:
                print("[LIGHTING AGENT] State: ACTIVE | Brightness unchanged")

        elif current == RoomState.WAITING:
            # WAITING → ACTIVE: Motion resumed, reset countdown
            print("[LIGHTING AGENT] Transition: WAITING → ACTIVE | Countdown reset")
            turn_light_on(client, brightness, comfort_level, time_period)

    # ── EVENT: NO MOTION ────────────────────────────────────────────────────
    elif event_type == "no_motion":

        if current == RoomState.IDLE:
            # Already idle — nothing to do
            print("[LIGHTING AGENT] State: IDLE | No action needed")

        elif current == RoomState.ACTIVE:
            # ACTIVE → WAITING: Motion stopped, start countdown
            print("[LIGHTING AGENT] Transition: ACTIVE → WAITING | "
                  f"Watchdog will turn off after {NO_MOTION_TIMEOUT}s")
            agent_state["current_state"] = RoomState.WAITING
            # DO NOT turn off yet — watchdog will handle the timeout

        elif current == RoomState.WAITING:
            # Still waiting — watchdog is counting
            elapsed = time.time() - (agent_state["last_motion_ts"] or time.time())
            print(f"[LIGHTING AGENT] State: WAITING | "
                  f"Elapsed: {int(elapsed)}s | Watchdog counting...")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 10 — AGENT STARTUP
# ─────────────────────────────────────────────────────────────────────────────

print("=" * 60)
print("  LIGHTING AGENT v2 — Starting up")
print("=" * 60)

# Initialise LTM database
init_ltm()

# Setup MQTT client
client = mqtt.Client()
client.username_pw_set(USERNAME, PASSWORD)
client.tls_set()
client.on_connect = on_connect
client.on_message = on_message

# Connect to broker
print("[LIGHTING AGENT] Connecting to broker...")
client.connect(BROKER, PORT)

# Start the timeout watchdog in a background thread
# daemon=True means it stops automatically when main program stops
watchdog_thread = threading.Thread(
    target=timeout_watchdog,
    args=(client,),
    daemon=True
)
watchdog_thread.start()

# Start MQTT loop — this runs forever and handles all messages
client.loop_forever()