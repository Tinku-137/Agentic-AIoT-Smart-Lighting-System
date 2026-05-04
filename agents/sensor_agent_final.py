"""
================================================================================
  SENSOR AGENT v2 — Ayuvanaa Smart Lighting Workshop
================================================================================
  ROLE     : Perception Layer — converts raw sensor data into named events
  UPGRADES : Added Event Detection, Confidence Scoring, Humidity usage,
             Time-of-Day awareness, Pattern Storage (SQLite LTM)
  AUTHOR   : Pragyatmika Workshop
================================================================================

  AGENT PIPELINE POSITION:
  
  [ESP32 Hardware]
       |
       | raw JSON via MQTT (home/sensors/environment)
       v
  [SENSOR AGENT]  <-- YOU ARE HERE
       |
       | named event JSON via MQTT (home/agents/events)
       v
  [LIGHTING AGENT]

================================================================================
"""

# ─────────────────────────────────────────────────────────────────────────────
# SECTION 1 — IMPORTS
# ─────────────────────────────────────────────────────────────────────────────

import json
import time
import datetime
import sqlite3                        # For LTM — Long Term Memory storage
import paho.mqtt.client as mqtt

# ─────────────────────────────────────────────────────────────────────────────
# SECTION 2 — MQTT CONFIGURATION
# ─────────────────────────────────────────────────────────────────────────────

BROKER   = "b89840b25a1a4ec595b4f31d1b09fea3.s1.eu.hivemq.cloud"
PORT     = 8883
USERNAME = "Pragyatmika"
PASSWORD = "Pragyatmika1"

SENSOR_TOPIC = "home/sensors/environment"   # raw data IN from ESP32
EVENT_TOPIC  = "home/agents/events"         # named events OUT to Lighting Agent

# ─────────────────────────────────────────────────────────────────────────────
# SECTION 3 — LONG TERM MEMORY (LTM) SETUP — SQLite Database
# ─────────────────────────────────────────────────────────────────────────────
#
#  WHY LTM HERE?
#  The sensor agent needs to learn normal baseline values over time.
#  Example: normal temperature at 9am is 28°C, at 2pm is 33°C.
#  Without LTM, every reading is treated fresh with no historical context.
#  With LTM, the agent knows what is "normal" and what is "unusual".

DB_PATH = "sensor_ltm.db"   # SQLite file — stores pattern history


def init_ltm():
    """
    Create the LTM database table if it does not exist.
    This runs once when the agent starts.
    
    TABLE: sensor_readings
    - timestamp   : when the reading was taken
    - hour        : hour of day (0-23) for time-of-day pattern learning
    - temperature : raw temperature value
    - humidity    : raw humidity value
    - motion      : 0 or 1
    - event_type  : what event was detected from this reading
    """
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS sensor_readings (
            id          INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp   TEXT,
            hour        INTEGER,
            temperature REAL,
            humidity    REAL,
            motion      INTEGER,
            event_type  TEXT
        )
    """)
    conn.commit()
    conn.close()
    print("[LTM] Database initialised at:", DB_PATH)


def store_reading(temperature, humidity, motion, event_type):
    """
    Store every sensor reading into LTM.
    Over time this builds a behavioural pattern of the room.
    
    WHAT THIS ENABLES LATER:
    - "What is the average temperature at 9am in this room?"
    - "How often does motion happen between 6pm and 8pm?"
    - "Is today's humidity unusually high?"
    """
    now = datetime.datetime.now()
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO sensor_readings (timestamp, hour, temperature, humidity, motion, event_type)
        VALUES (?, ?, ?, ?, ?, ?)
    """, (now.isoformat(), now.hour, temperature, humidity, motion, event_type))
    conn.commit()
    conn.close()


def get_average_temp_for_hour(hour):
    """
    Retrieve the historical average temperature for a given hour.
    
    EXAMPLE USE:
    Current hour is 14 (2pm). What was the average temp at 2pm over past readings?
    If current temp is much higher than average, confidence of "high temp" event increases.
    
    Returns None if not enough data yet.
    """
    conn = sqlite3.connect(DB_PATH)
    cursor = conn.cursor()
    cursor.execute("""
        SELECT AVG(temperature) FROM sensor_readings
        WHERE hour = ?
    """, (hour,))
    result = cursor.fetchone()[0]
    conn.close()
    return result  # None if no data yet


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 4 — TIME OF DAY HELPER
# ─────────────────────────────────────────────────────────────────────────────
#
#  WHY TIME OF DAY?
#  The same temperature means different things at different times.
#  30°C at 2pm is normal. 30°C at 3am is unusual.
#  The same motion at 9am is routine. Motion at 3am is a concern.
#  Time is a slow variable that gives context to fast variables.

def get_time_period():
    """
    Returns a human-readable time period based on current hour.
    
    PERIODS:
    - morning   : 6am  to 11am
    - afternoon : 11am to 5pm
    - evening   : 5pm  to 9pm
    - night     : 9pm  to 6am
    
    Used in event naming and brightness decisions.
    """
    hour = datetime.datetime.now().hour

    if 6 <= hour < 11:
        return "morning"
    elif 11 <= hour < 17:
        return "afternoon"
    elif 17 <= hour < 21:
        return "evening"
    else:
        return "night"


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 5 — COMFORT LEVEL FROM TEMPERATURE AND HUMIDITY
# ─────────────────────────────────────────────────────────────────────────────
#
#  WHY HUMIDITY NOW?
#  Previous version ignored humidity completely.
#  But comfort is not just temperature — it is heat index (temp + humidity together).
#  A room at 30°C with 80% humidity feels much worse than 30°C at 40% humidity.
#  This makes the brightness decision more accurate and more useful.

def get_comfort_level(temperature, humidity):
    """
    Compute comfort level from temperature AND humidity together.
    
    Returns: "comfortable", "warm", "hot", "very_hot"
    
    LOGIC:
    - Heat index combines both values
    - High humidity amplifies the effect of high temperature
    - This is used by Lighting Agent to decide brightness level
    
    COMFORT TABLE:
    Temp < 26 and Humidity < 60    → comfortable
    Temp 26-30 or Humidity 60-75   → warm
    Temp 30-34 or Humidity 75-85   → hot
    Temp > 34 or Humidity > 85     → very_hot
    """
    if temperature > 34 or humidity > 85:
        return "very_hot"
    elif temperature > 30 or humidity > 75:
        return "hot"
    elif temperature > 26 or humidity > 60:
        return "warm"
    else:
        return "comfortable"


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 6 — EVENT DETECTION — THE CORE AGENT FUNCTION
# ─────────────────────────────────────────────────────────────────────────────
#
#  THIS IS WHAT MAKES THIS AN AGENT, NOT JUST A RELAY.
#
#  RAW DATA IN  : {"motion": 1, "temperature": 31.7, "humidity": 48.9}
#  NAMED EVENT OUT: {
#                    "event_type": "motion_detected",
#                    "comfort_level": "hot",
#                    "time_period": "afternoon",
#                    "confidence": 0.88,
#                    "context": {...}
#                   }
#
#  CONFIDENCE SCORE LOGIC:
#  Not all sensor readings are equally trustworthy.
#  A single motion spike could be noise.
#  Temperature far outside historical average has higher certainty of being real.
#  Confidence (0.0 to 1.0) tells the Lighting Agent how certain this event is.

def detect_event(data):
    """
    Convert raw sensor dictionary into a named event with confidence score.
    
    INPUT:
        data (dict): {"motion": int, "temperature": float, "humidity": float}
    
    OUTPUT:
        event (dict): full named event with confidence and context
                      OR None if no meaningful event detected
    
    EVENT TYPES:
        - "motion_detected"     : motion is 1
        - "no_motion"           : motion is 0
        - (future) "temp_anomaly": temp far outside historical average
    """

    motion      = data.get("motion", 0)
    temperature = data.get("temperature", 0.0)
    humidity    = data.get("humidity", 0.0)

    # --- Get contextual information ---
    time_period    = get_time_period()
    comfort_level  = get_comfort_level(temperature, humidity)
    current_hour   = datetime.datetime.now().hour
    historical_avg = get_average_temp_for_hour(current_hour)  # from LTM

    # --- Compute confidence score ---
    #
    #  Start with base confidence of 0.7 (sensor is generally reliable)
    #  Adjust based on how unusual the reading is vs historical pattern
    #
    confidence = 0.70

    if historical_avg is not None:
        deviation = abs(temperature - historical_avg)
        if deviation > 5:
            # Temperature is very different from historical average at this hour
            # High deviation means this reading is definitely real and significant
            confidence = min(confidence + 0.20, 1.0)
        elif deviation > 2:
            confidence = min(confidence + 0.10, 1.0)
        # If temperature is close to historical average, confidence stays at base
    else:
        # No historical data yet — slightly lower confidence
        confidence = 0.65

    # --- Build the named event ---

    event_type = "motion_detected" if motion == 1 else "no_motion"

    event = {
        "event_type"    : event_type,
        "comfort_level" : comfort_level,      # comfortable / warm / hot / very_hot
        "time_period"   : time_period,        # morning / afternoon / evening / night
        "confidence"    : round(confidence, 2),
        "context": {
            "temperature"    : temperature,
            "humidity"       : humidity,
            "historical_avg" : round(historical_avg, 1) if historical_avg else None,
            "hour"           : current_hour
        }
    }

    return event


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 7 — MQTT CALLBACKS
# ─────────────────────────────────────────────────────────────────────────────

def on_connect(client, userdata, flags, rc):
    """
    Called automatically when agent connects to MQTT broker.
    Subscribes to raw sensor topic.
    """
    if rc == 0:
        print("[SENSOR AGENT] Connected to MQTT broker successfully")
        client.subscribe(SENSOR_TOPIC)
        print(f"[SENSOR AGENT] Listening on topic: {SENSOR_TOPIC}")
    else:
        print(f"[SENSOR AGENT] Connection failed with code: {rc}")


def on_message(client, userdata, msg):
    """
    Called automatically when a new sensor message arrives.
    
    FLOW:
    1. Decode raw JSON from ESP32
    2. Run event detection — convert raw data to named event
    3. Store reading in LTM database
    4. Publish named event to Lighting Agent
    """

    # Step 1 — Decode raw sensor data
    try:
        data = json.loads(msg.payload.decode())
    except json.JSONDecodeError:
        print("[SENSOR AGENT] ERROR: Could not decode sensor message")
        return

    print(f"\n[SENSOR AGENT] Raw data received: {data}")

    # Step 2 — Detect named event with confidence
    event = detect_event(data)

    print(f"[SENSOR AGENT] Event detected   : {event['event_type']}")
    print(f"[SENSOR AGENT] Comfort level     : {event['comfort_level']}")
    print(f"[SENSOR AGENT] Time period       : {event['time_period']}")
    print(f"[SENSOR AGENT] Confidence        : {event['confidence']}")
    print(f"[SENSOR AGENT] Context           : {event['context']}")

    # Step 3 — Store in LTM for pattern learning
    store_reading(
        temperature = data.get("temperature", 0),
        humidity    = data.get("humidity", 0),
        motion      = data.get("motion", 0),
        event_type  = event["event_type"]
    )
    print(f"[SENSOR AGENT] Stored in LTM database")

    # Step 4 — Publish named event to Lighting Agent
    client.publish(EVENT_TOPIC, json.dumps(event))
    print(f"[SENSOR AGENT] Event published to: {EVENT_TOPIC}")


# ─────────────────────────────────────────────────────────────────────────────
# SECTION 8 — AGENT STARTUP
# ─────────────────────────────────────────────────────────────────────────────

print("=" * 60)
print("  SENSOR AGENT v2 — Starting up")
print("=" * 60)

# Initialise LTM database
init_ltm()

# Setup MQTT client
client = mqtt.Client()
client.username_pw_set(USERNAME, PASSWORD)
client.tls_set()
client.on_connect = on_connect
client.on_message = on_message

# Connect and start listening
print("[SENSOR AGENT] Connecting to broker...")
client.connect(BROKER, PORT)
client.loop_forever()