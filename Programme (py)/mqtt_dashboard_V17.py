import threading
import random
from datetime import datetime, timedelta

from flask import Flask, render_template_string
from flask_socketio import SocketIO, emit
import paho.mqtt.client as mqtt

# -----------------------
# Flask App Setup
# -----------------------
app = Flask(__name__)
app.config["SECRET_KEY"] = "mqtt-dashboard"
socketio = SocketIO(app, cors_allowed_origins="*", async_mode="threading")

# -----------------------
# Global variables
# -----------------------
mqtt_broker = None
mqtt_client = None
topic_data = {}
active_charts = {}
chart_names = {}
known_topics = set()
button_configs = {}   # button_id -> config dict
button_states = {}    # topic -> current payload string
last_emit = {}        # topic -> datetime  (Throttle: max 1 Emit/s pro Topic)
MAX_HOURS = 48
MAX_POINTS_STORED = 2000   # max. gespeicherte Punkte pro Topic
MAX_POINTS_SEND   = 300    # max. Punkte pro Dataset beim Senden an Client

def decimate(points, max_pts):
    """Gleichmaessig ausduennen: aus 'points' max 'max_pts' Punkte auswaehlen."""
    if len(points) <= max_pts:
        return points
    step = len(points) / float(max_pts)
    result = []
    i = 0.0
    while int(i) < len(points):
        result.append(points[int(i)])
        i += step
    # Letzten Punkt immer einschliessen
    if result[-1] is not points[-1]:
        result.append(points[-1])
    return result

# -----------------------
# MQTT Callback
# -----------------------
def on_mqtt_message(client, userdata, msg):
    try:
        raw = msg.payload.decode()
    except Exception:
        return

    topic = msg.topic
    known_topics.add(topic)
    now = datetime.now()

    # --- Button / Slider state handling ---
    for bid, cfg in list(button_configs.items()):
        if cfg["topic"] == topic:
            button_states[topic] = raw
            is_slider = (cfg.get("device_type") == "lampe" and
                         cfg.get("lamp_mode") == "slider")
            if is_slider:
                try:
                    num_val = float(raw)
                except Exception:
                    num_val = float(cfg.get("slider_min", 0))
                socketio.emit("button_state", {
                    "button_id": bid,
                    "value":  raw,
                    "active": num_val > float(cfg.get("slider_min", 0)),
                    "slider_value": num_val,
                })
            else:
                socketio.emit("button_state", {
                    "button_id": bid,
                    "value":  raw,
                    "active": raw == cfg["payload_on"],
                })

    # --- Chart / numeric handling ---
    try:
        value = float(raw)
    except Exception:
        return

    topic_data.setdefault(topic, [])
    topic_data[topic].append((now, value))
    cutoff = now - timedelta(hours=MAX_HOURS)
    topic_data[topic] = [(t, v) for t, v in topic_data[topic] if t >= cutoff]
    # Speicher-Deckel: nie mehr als MAX_POINTS_STORED Punkte pro Topic
    if len(topic_data[topic]) > MAX_POINTS_STORED:
        topic_data[topic] = topic_data[topic][-MAX_POINTS_STORED:]

    # Throttle: maximal 1 Socket-Emit pro Topic pro Sekunde
    last = last_emit.get(topic)
    if last is not None and (now - last).total_seconds() < 1.0:
        return
    last_emit[topic] = now

    socketio.emit("mqtt_update", {
        "topic":     topic,
        "timestamp": now.strftime("%Y-%m-%dT%H:%M:%S"),
        "value":     value,
    })

# -----------------------
# MQTT Loop
# -----------------------
def mqtt_loop(broker):
    global mqtt_client
    mqtt_client = mqtt.Client()
    mqtt_client.on_message = on_mqtt_message
    mqtt_client.connect(broker, 1883, 60)
    mqtt_client.subscribe("#")
    mqtt_client.loop_forever()

# -----------------------
# SocketIO Events
# -----------------------
@socketio.on("set_broker")
def set_broker(data):
    global mqtt_broker
    if mqtt_broker:
        return
    mqtt_broker = data["broker"]
    threading.Thread(target=mqtt_loop, args=(mqtt_broker,), daemon=True).start()

@socketio.on("request_topics")
def request_topics():
    emit("topic_list", sorted(known_topics))

@socketio.on("add_topics")
def add_topics(data):
    chart_id = data["chart_id"]
    topics   = data["topics"]
    name     = data.get("name", "Multi-Topic Diagramm")
    chart_names[chart_id] = name

    if chart_id not in active_charts:
        active_charts[chart_id] = {}

    datasets = []
    for topic in topics:
        color = "hsl(" + str(random.randint(0, 360)) + ",70%,50%)"
        active_charts[chart_id][topic] = color
        topic_data.setdefault(topic, [])
        pts = decimate(topic_data[topic], MAX_POINTS_SEND)
        datasets.append({
            "topic": topic,
            "color": color,
            "data":  [
                {"x": t.strftime("%Y-%m-%dT%H:%M:%S"), "y": v}
                for t, v in pts
            ],
        })

    emit("init_chart", {"chart_id": chart_id, "datasets": datasets, "name": name},
         broadcast=True)

@socketio.on("remove_chart")
def remove_chart(data):
    chart_id = data["chart_id"]
    active_charts.pop(chart_id, None)
    chart_names.pop(chart_id, None)
    emit("remove_chart", {"chart_id": chart_id}, broadcast=True)

@socketio.on("add_button")
def add_button(data):
    button_id = data["button_id"]
    button_configs[button_id] = {
        "topic":       data["topic"],
        "label":       data["label"],
        "device_type": data["device_type"],
        "payload_on":  data.get("payload_on",  ""),
        "payload_off": data.get("payload_off", ""),
        "lamp_mode":   data.get("lamp_mode",   "schalter"),
        "widget_type": data.get("widget_type", "button"),
        "slider_min":  data.get("slider_min",  0),
        "slider_max":  data.get("slider_max",  255),
        "slider_step": data.get("slider_step", 1),
    }
    cfg     = button_configs[button_id]
    current = button_states.get(data["topic"], "")
    is_sl   = cfg["lamp_mode"] == "slider"

    if is_sl:
        try:
            num_val = float(current) if current else float(cfg["slider_min"])
        except Exception:
            num_val = float(cfg["slider_min"])
        active = num_val > float(cfg["slider_min"])
        emit("init_button", dict(
            button_id   = button_id,
            topic       = cfg["topic"],
            label       = cfg["label"],
            device_type = cfg["device_type"],
            lamp_mode   = "slider",
            slider_min  = cfg["slider_min"],
            slider_max  = cfg["slider_max"],
            slider_step = cfg["slider_step"],
            active        = active,
            slider_value  = num_val,
        ), broadcast=True)
    else:
        active = current == cfg["payload_on"]
        emit("init_button", dict(
            button_id   = button_id,
            topic       = cfg["topic"],
            label       = cfg["label"],
            device_type = cfg["device_type"],
            lamp_mode   = "schalter",
            widget_type = cfg.get("widget_type", "button"),
            payload_on  = cfg["payload_on"],
            payload_off = cfg["payload_off"],
            active      = active,
        ), broadcast=True)

@socketio.on("toggle_button")
def toggle_button(data):
    button_id = data["button_id"]
    cfg = button_configs.get(button_id)
    if not cfg or not mqtt_client:
        return
    current     = button_states.get(cfg["topic"], cfg["payload_off"])
    new_payload = cfg["payload_off"] if current == cfg["payload_on"] else cfg["payload_on"]
    mqtt_client.publish(cfg["topic"], new_payload)
    button_states[cfg["topic"]] = new_payload
    socketio.emit("button_state", {
        "button_id": button_id,
        "value":     new_payload,
        "active":    new_payload == cfg["payload_on"],
    })

@socketio.on("slider_change")
def slider_change(data):
    button_id = data["button_id"]
    value     = str(data["value"])
    cfg = button_configs.get(button_id)
    if not cfg or not mqtt_client:
        return
    mqtt_client.publish(cfg["topic"], value)
    button_states[cfg["topic"]] = value
    try:
        num_val = float(value)
    except Exception:
        num_val = float(cfg.get("slider_min", 0))
    socketio.emit("button_state", {
        "button_id":    button_id,
        "value":        value,
        "active":       num_val > float(cfg.get("slider_min", 0)),
        "slider_value": num_val,
    })

@socketio.on("remove_button")
def remove_button(data):
    button_id = data["button_id"]
    button_configs.pop(button_id, None)
    emit("remove_button", {"button_id": button_id}, broadcast=True)

@socketio.on("request_state")
def request_state():
    charts_state = []
    for chart_id, topics in list(active_charts.items()):
        datasets = []
        for topic, color in list(topics.items()):
            pts = decimate(topic_data.get(topic, []), MAX_POINTS_SEND)
            datasets.append({
                "topic": topic,
                "color": color,
                "data":  [
                    {"x": ts.strftime("%Y-%m-%dT%H:%M:%S"), "y": v}
                    for ts, v in pts
                ],
            })
        charts_state.append({
            "chart_id": chart_id,
            "datasets": datasets,
            "name":     chart_names.get(chart_id, "Multi-Topic Diagramm"),
        })

    buttons_state = []
    for button_id, cfg in list(button_configs.items()):
        current = button_states.get(cfg["topic"], "")
        is_sl   = cfg.get("lamp_mode") == "slider"
        if is_sl:
            try:
                num_val = float(current) if current else float(cfg.get("slider_min", 0))
            except Exception:
                num_val = float(cfg.get("slider_min", 0))
            buttons_state.append(dict(
                button_id    = button_id,
                topic        = cfg["topic"],
                label        = cfg["label"],
                device_type  = cfg["device_type"],
                lamp_mode    = "slider",
                slider_min   = cfg.get("slider_min",  0),
                slider_max   = cfg.get("slider_max",  255),
                slider_step  = cfg.get("slider_step", 1),
                active        = num_val > float(cfg.get("slider_min", 0)),
                slider_value  = num_val,
            ))
        else:
            buttons_state.append(dict(
                button_id   = button_id,
                topic       = cfg["topic"],
                label       = cfg["label"],
                device_type = cfg["device_type"],
                lamp_mode   = "schalter",
                widget_type = cfg.get("widget_type", "button"),
                payload_on  = cfg.get("payload_on",  ""),
                payload_off = cfg.get("payload_off", ""),
                active      = current == cfg.get("payload_on", ""),
            ))

    emit("restore_state", {
        "broker_set": mqtt_broker is not None,
        "charts":     charts_state,
        "buttons":    buttons_state,
    })

# -----------------------
# HTML + JS  (ES5 / iOS 9 kompatibel) – V11
# -----------------------
HTML = r"""
<!doctype html>
<html lang="de">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0, maximum-scale=1.0">
<meta name="apple-mobile-web-app-capable" content="yes">
<title>MQTT Dashboard V17</title>
<script src="https://cdn.socket.io/4.7.5/socket.io.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/moment@2.29.4/moment.min.js"></script>
<script src="https://cdn.jsdelivr.net/npm/chart.js@2.9.4/dist/Chart.min.js"></script>
<style>
* { -webkit-box-sizing: border-box; box-sizing: border-box; }

body {
  background: #2b2b2b;
  color: white;
  font-family: sans-serif;
  margin: 0;
  -webkit-text-size-adjust: 100%;
}

#charts { padding-bottom: 90px; }

.chart {
  background: #1e1e1e;
  margin: 20px;
  padding: 10px;
  border-radius: 8px;
}

.chart-header {
  display: -webkit-box;
  display: -webkit-flex;
  display: flex;
  -webkit-box-pack: justify;
  -webkit-justify-content: space-between;
  justify-content: space-between;
  -webkit-box-align: center;
  -webkit-align-items: center;
  align-items: center;
  margin-bottom: 5px;
}

/* ---- Floating Add button ---- */
#add {
  position: fixed;
  bottom: 20px;
  right: 20px;
  font-size: 32px;
  width: 54px;
  height: 54px;
  border-radius: 50%;
  cursor: pointer;
  z-index: 100;
  background: #444;
  color: white;
  border: none;
  line-height: 54px;
  padding: 0;
  text-align: center;
}

/* ---- Range selector ---- */
#rangeSelect {
  position: fixed;
  top: 10px;
  right: 20px;
  width: 120px;
  font-size: 16px;
  z-index: 100;
}

/* ---- Modal ---- */
#modal {
  position: fixed;
  top: 0; left: 0;
  width: 100%; height: 100%;
  background: rgba(0,0,0,0.65);
  display: none;
  -webkit-box-pack: center;
  -webkit-justify-content: center;
  justify-content: center;
  -webkit-box-align: center;
  -webkit-align-items: center;
  align-items: center;
  z-index: 200;
}
#modal.open {
  display: -webkit-box;
  display: -webkit-flex;
  display: flex;
}
#modal-content {
  background: #1e1e1e;
  padding: 20px;
  border-radius: 10px;
  width: 90%;
  max-width: 380px;
  max-height: 90vh;
  overflow-y: auto;
  -webkit-overflow-scrolling: touch;
}
#modal-content h3 { margin-top: 0; }

/* ---- Form elements ---- */
select, input {
  width: 100%;
  padding: 9px;
  margin-top: 8px;
  font-size: 16px;
  background: #2b2b2b;
  color: white;
  border: 1px solid #555;
  border-radius: 5px;
}
button {
  width: 100%;
  padding: 10px;
  margin-top: 10px;
  font-size: 16px;
  border-radius: 5px;
  cursor: pointer;
  border: none;
  background: #3a3a3a;
  color: white;
}
button:active { opacity: 0.75; }
label { display: block; margin-top: 10px; font-size: 13px; color: #aaa; }

/* ---- Type-selection buttons in Step 1 ---- */
.type-btn {
  font-size: 17px;
  background: #2d4a6e;
  color: white;
  border-radius: 7px;
  padding: 14px;
}
.type-btn:active { background: #3a6090; }

/* ---- Lamp-mode radio row ---- */
#lampModeRow {
  display: none;
  margin-top: 10px;
  background: #242424;
  border-radius: 7px;
  padding: 10px;
}
#lampModeRow p {
  margin: 0 0 8px 0;
  font-size: 13px;
  color: #aaa;
}
.lamp-mode-btn {
  display: inline-block;
  width: 48%;
  margin: 1%;
  padding: 10px 4px;
  font-size: 15px;
  text-align: center;
  border-radius: 6px;
  cursor: pointer;
  background: #3a3a3a;
  color: #fff;
  border: 2px solid transparent;
  -webkit-transition: border-color 0.15s;
  transition: border-color 0.15s;
}
.lamp-mode-btn.selected {
  border-color: #3d9fd4;
  background: #1b3a52;
}

/* Slider fields (hidden unless lamp+slider) */
#sliderFields { display: none; }

/* ---- Remove button on charts ---- */
.remove-btn {
  width: 26px;
  height: 26px;
  font-size: 13px;
  line-height: 26px;
  padding: 0;
  margin: 0;
  border-radius: 5px;
  text-align: center;
  cursor: pointer;
}

/* ===============================
   Button Widgets
   =============================== */
#buttons {
  display: -webkit-box;
  display: -webkit-flex;
  display: flex;
  -webkit-flex-wrap: wrap;
  flex-wrap: wrap;
  padding: 12px 12px 0 12px;
}

.btn-widget {
  position: relative;
  border-radius: 10px;
  text-align: center;
  padding: 16px 8px 13px 8px;
  width: -webkit-calc(25% - 16px);
  width: calc(25% - 16px);
  margin: 8px;
  min-height: 90px;
  -webkit-transition: background-color 0.25s;
  transition: background-color 0.25s;
  -webkit-user-select: none;
  -moz-user-select: none;
  user-select: none;
  display: -webkit-box;
  display: -webkit-flex;
  display: flex;
  -webkit-box-orient: vertical;
  -webkit-box-direction: normal;
  -webkit-flex-direction: column;
  flex-direction: column;
  -webkit-box-align: center;
  -webkit-align-items: center;
  align-items: center;
  -webkit-box-pack: center;
  -webkit-justify-content: center;
  justify-content: center;
}

/* Toggle-Schaltfläche → klickbar */
.btn-widget.is-toggle { cursor: pointer; }

/* Active = heller blaugruen */
.btn-widget.state-active {
  background: #3d9fd4;
  color: #ffffff;
}
/* Inactive = dunkler stahlblau */
.btn-widget.state-inactive {
  background: #1b3a52;
  color: #8db8cc;
}

.btn-icon {
  font-size: 28px;
  line-height: 1;
  margin-bottom: 7px;
  display: block;
}

.btn-label {
  font-size: 12px;
  font-weight: bold;
  word-break: break-word;
  line-height: 1.3;
  text-shadow: 0 1px 2px rgba(0,0,0,0.5);
}

/* ---- Slider inside widget ---- */
.btn-slider-wrap {
  width: 100%;
  padding: 6px 4px 0 4px;
}

.btn-range {
  -webkit-appearance: none;
  width: 100%;
  height: 6px;
  border-radius: 3px;
  background: rgba(255,255,255,0.25);
  outline: none;
  cursor: pointer;
  margin: 4px 0 2px 0;
  padding: 0;
  border: none;
}
.btn-range::-webkit-slider-thumb {
  -webkit-appearance: none;
  width: 18px;
  height: 18px;
  border-radius: 50%;
  background: #ffffff;
  cursor: pointer;
  -webkit-box-shadow: 0 1px 4px rgba(0,0,0,0.4);
  box-shadow: 0 1px 4px rgba(0,0,0,0.4);
}
.btn-range::-moz-range-thumb {
  width: 18px;
  height: 18px;
  border-radius: 50%;
  background: #ffffff;
  cursor: pointer;
  border: none;
}
.btn-slider-val {
  font-size: 11px;
  color: rgba(255,255,255,0.75);
  text-align: right;
  text-shadow: 0 1px 2px rgba(0,0,0,0.5);
}

.btn-del {
  position: absolute;
  top: 4px;
  right: 4px;
  width: 18px;
  height: 18px;
  font-size: 10px;
  line-height: 18px;
  text-align: center;
  cursor: pointer;
  border-radius: 50%;
  background: rgba(0,0,0,0.35);
  color: #fff;
  border: none;
  padding: 0;
  margin: 0;
}

/* ---- Responsive breakpoints ---- */
@media screen and (max-width: 640px) {
  .btn-widget {
    width: -webkit-calc(50% - 16px);
    width: calc(50% - 16px);
  }
}
@media screen and (max-width: 320px) {
  .btn-widget {
    width: -webkit-calc(100% - 16px);
    width: calc(100% - 16px);
  }
}
</style>
</head>
<body>

<select id="rangeSelect">
  <option value="48">48h</option>
  <option value="24" selected>24h</option>
  <option value="12">12h</option>
</select>

<button id="add">+</button>

<!-- Button widgets area -->
<div id="buttons"></div>

<!-- Charts area -->
<div id="charts"></div>

<!-- =================== MODAL =================== -->
<div id="modal">
  <div id="modal-content">

    <!-- Schritt 1: Typ waehlen -->
    <div id="step-type">
      <h3>Neues Element</h3>
      <button class="type-btn" id="btnGoChart">&#x1F4C8; Diagramm anlegen</button>
      <button class="type-btn" id="btnGoButton">&#x1F4A1; Schaltfl&auml;che anlegen</button>
      <button class="type-btn" id="btnGoDisplay">&#x1F4CB; Anzeige anlegen</button>
      <button id="btnCancelType">Abbrechen</button>
    </div>

    <!-- Schritt 2a: Diagramm -->
    <div id="step-chart" style="display:none">
      <h3>Diagramm anlegen</h3>
      <input type="text" id="chartName" placeholder="Diagramm-Name">
      <label>Topics ausw&auml;hlen (Mehrfachauswahl)</label>
      <select id="topicSelect" multiple size="7"></select>
      <button id="btnConfirmChart">Hinzuf&uuml;gen</button>
      <button id="btnCancelChart">Abbrechen</button>
    </div>

    <!-- Schritt 2b: Schaltflaeche -->
    <div id="step-button" style="display:none">
      <h3>Schaltfl&auml;che anlegen</h3>
      <label>Bezeichnung <span style="color:#e06c75">*</span></label>
      <input type="text" id="btnLabel" placeholder="z.B. Wohnzimmer Licht">
      <label>Topic</label>
      <select id="btnTopic"></select>
      <label>Ger&auml;tetyp</label>
      <select id="btnDeviceType">
        <option value="lampe">&#x1F4A1; Lampe</option>
        <option value="luefter">&#x1F300; L&uuml;fter</option>
        <option value="kamera">&#x1F4F7; Kamera</option>
        <option value="steckdose">&#x1F50C; Steckdose</option>
        <option value="heizung">&#x1F525; Heizung</option>
        <option value="rollladen">&#x2B06; Rollladen</option>
        <option value="musik">&#x1F3B5; Musik</option>
        <option value="tuer">&#x1F6AA; T&uuml;r</option>
        <option value="schalter">&#x26A1; Schalter</option>
      </select>

      <!-- Modus-Auswahl (bei Lampe und Rollladen) -->
      <div id="lampModeRow">
        <p>Steuerungsart w&auml;hlen:</p>
        <span class="lamp-mode-btn selected" id="lampModeSchalter"
              onclick="setLampMode('schalter')">&#x26A1; Schalter</span>
        <span class="lamp-mode-btn"          id="lampModeSlider"
              onclick="setLampMode('slider')">&#x1F321; Slider</span>
      </div>

      <!-- Felder fuer normalen Schalter -->
      <div id="switchFields">
        <label>Payload &ndash; Aktiv (Ein)</label>
        <input type="text" id="btnPayloadOn"  placeholder="z.B. ON oder 1">
        <label>Payload &ndash; Inaktiv (Aus)</label>
        <input type="text" id="btnPayloadOff" placeholder="z.B. OFF oder 0">
      </div>

      <!-- Felder fuer Slider -->
      <div id="sliderFields">
        <label>Minimalwert</label>
        <input type="number" id="sliderMin"  value="0"   min="0">
        <label>Maximalwert</label>
        <input type="number" id="sliderMax"  value="255" min="1">
        <label>Schrittweite</label>
        <input type="number" id="sliderStep" value="1"   min="1">
      </div>

      <button id="btnConfirmButton">Hinzuf&uuml;gen</button>
      <button id="btnCancelButton">Abbrechen</button>
    </div>

    <!-- Schritt 2c: Anzeige -->
    <div id="step-display" style="display:none">
      <h3>Anzeige anlegen</h3>
      <label>Bezeichnung <span style="color:#e06c75">*</span></label>
      <input type="text" id="dispLabel" placeholder="z.B. Heizung Status">
      <label>Topic</label>
      <select id="dispTopic"></select>
      <label>Ger&auml;tetyp</label>
      <select id="dispDeviceType">
        <option value="lampe">&#x1F4A1; Lampe</option>
        <option value="luefter">&#x1F300; L&uuml;fter</option>
        <option value="kamera">&#x1F4F7; Kamera</option>
        <option value="steckdose">&#x1F50C; Steckdose</option>
        <option value="heizung">&#x1F525; Heizung</option>
        <option value="rollladen">&#x2B06; Rollladen</option>
        <option value="musik">&#x1F3B5; Musik</option>
        <option value="tuer">&#x1F6AA; T&uuml;r</option>
        <option value="schalter">&#x26A1; Schalter</option>
      </select>
      <label>Payload &ndash; Aktiv (f&uuml;r Farbanzeige)</label>
      <input type="text" id="dispPayloadOn" placeholder="z.B. ON oder 1">
      <button id="btnConfirmDisplay">Hinzuf&uuml;gen</button>
      <button id="btnCancelDisplay">Abbrechen</button>
    </div>

  </div>
</div>
<!-- ============================================= -->

<script>
/* ================================================
   Globale Variablen  (ES5 / var)
   ================================================ */
/* transports: polling zuerst, dann WebSocket-Upgrade --
   verhindert Haengen auf iOS 9 beim WebSocket-Handshake */
var socket = io({transports: ['polling', 'websocket']});
var charts = {};
var selectedRange = 24;
var currentLampMode = 'schalter';  // 'schalter' | 'slider'
var filterTimer = null;            // Debounce-Handle fuer filterAllCharts

var DEVICE_ICONS = {
  'lampe':     '\uD83D\uDCA1',
  'luefter':   '\uD83C\uDF00',
  'kamera':    '\uD83D\uDCF7',
  'steckdose': '\uD83D\uDD0C',
  'heizung':   '\uD83D\uDD25',
  'rollladen': '\u2B06',
  'musik':     '\uD83C\uDFB5',
  'tuer':      '\uD83D\uDEAA',
  'schalter':  '\u26A1'
};

/* ================================================
   Hilfsfunktionen
   ================================================ */
function showStep(step) {
  document.getElementById('step-type').style.display    = (step === 'type')    ? '' : 'none';
  document.getElementById('step-chart').style.display   = (step === 'chart')   ? '' : 'none';
  document.getElementById('step-button').style.display  = (step === 'button')  ? '' : 'none';
  document.getElementById('step-display').style.display = (step === 'display') ? '' : 'none';
}

function openModal() {
  showStep('type');
  document.getElementById('modal').className = 'open';
}

function closeModal() {
  document.getElementById('modal').className = '';
  showStep('type');
  /* Reset Lampen-Modus */
  setLampMode('schalter');
}

/* Lampen-Modus umschalten */
function setLampMode(mode) {
  currentLampMode = mode;
  var btnS = document.getElementById('lampModeSchalter');
  var btnR = document.getElementById('lampModeSlider');
  var sf   = document.getElementById('switchFields');
  var slF  = document.getElementById('sliderFields');

  if (mode === 'schalter') {
    btnS.className = 'lamp-mode-btn selected';
    btnR.className = 'lamp-mode-btn';
    sf.style.display  = 'block';
    slF.style.display = 'none';
  } else {
    btnS.className = 'lamp-mode-btn';
    btnR.className = 'lamp-mode-btn selected';
    sf.style.display  = 'none';
    slF.style.display = 'block';
  }
}

/* Geratetyp-Auswahl → Modus-Zeile ein-/ausblenden */
function onDeviceTypeChange() {
  var val = document.getElementById('btnDeviceType').value;
  var lampRow = document.getElementById('lampModeRow');
  if (val === 'lampe' || val === 'rollladen') {
    lampRow.style.display = 'block';
    setLampMode(currentLampMode);
  } else {
    lampRow.style.display = 'none';
    /* Immer Switch-Felder zeigen bei anderen Geraeten */
    document.getElementById('switchFields').style.display  = 'block';
    document.getElementById('sliderFields').style.display  = 'none';
  }
}

/* ================================================
   Initialisierung
   ================================================ */
socket.emit('request_state');

socket.on('restore_state', function(data) {
  if (!data.broker_set) {
    var broker = prompt('MQTT Broker IP:');
    if (broker) {
      socket.emit('set_broker', {broker: broker});
    }
  }
  var i;
  for (i = 0; i < data.charts.length; i++) {
    try {
      var c = data.charts[i];
      createChart(c.chart_id, c.datasets, c.name);
    } catch(e) { /* Diagramm-Fehler isolieren */ }
  }
  for (i = 0; i < data.buttons.length; i++) {
    try {
      var b = data.buttons[i];
      createButton(b);
    } catch(e) { /* Button-Fehler isolieren */ }
  }
});

/* ================================================
   Zeitbereich-Auswahl
   ================================================ */
document.getElementById('rangeSelect').onchange = function(e) {
  selectedRange = parseInt(e.target.value, 10);
  scheduleFilter();
};

/* ================================================
   Modal – Add-Button
   ================================================ */
document.getElementById('add').onclick = function() {
  socket.emit('request_topics');
  openModal();
};

socket.on('topic_list', function(topics) {
  var selMulti  = document.getElementById('topicSelect');
  var selSingle = document.getElementById('btnTopic');
  var selDisp   = document.getElementById('dispTopic');
  selMulti.innerHTML  = '';
  selSingle.innerHTML = '';
  selDisp.innerHTML   = '';
  for (var i = 0; i < topics.length; i++) {
    var o1 = document.createElement('option');
    o1.value = topics[i]; o1.innerHTML = topics[i];
    selMulti.appendChild(o1);
    var o2 = document.createElement('option');
    o2.value = topics[i]; o2.innerHTML = topics[i];
    selSingle.appendChild(o2);
    var o3 = document.createElement('option');
    o3.value = topics[i]; o3.innerHTML = topics[i];
    selDisp.appendChild(o3);
  }
});

/* Geraetetyp onChange */
document.getElementById('btnDeviceType').onchange = onDeviceTypeChange;

/* Schritt-1-Buttons */
document.getElementById('btnGoChart').onclick  = function() { showStep('chart');  };
document.getElementById('btnGoButton').onclick = function() {
  showStep('button');
  currentLampMode = 'schalter';
  onDeviceTypeChange();
};
document.getElementById('btnGoDisplay').onclick = function() { showStep('display'); };
document.getElementById('btnCancelType').onclick    = closeModal;
document.getElementById('btnCancelChart').onclick   = closeModal;
document.getElementById('btnCancelButton').onclick  = closeModal;
document.getElementById('btnCancelDisplay').onclick = closeModal;

/* ================================================
   Anzeige hinzufuegen
   ================================================ */
document.getElementById('btnConfirmDisplay').onclick = function() {
  var label = document.getElementById('dispLabel').value.trim();
  if (!label) { alert('Bitte eine Bezeichnung eingeben.'); return; }
  var topic = document.getElementById('dispTopic').value;
  if (!topic) { alert('Bitte ein Topic ausw\u00e4hlen.'); return; }
  var deviceType = document.getElementById('dispDeviceType').value;
  var payloadOn  = document.getElementById('dispPayloadOn').value;
  var button_id  = 'disp_' + Date.now();
  socket.emit('add_button', {
    button_id:   button_id,
    topic:       topic,
    label:       label,
    device_type: deviceType,
    lamp_mode:   'schalter',
    widget_type: 'display',
    payload_on:  payloadOn,
    payload_off: '',
  });
  closeModal();
};

/* ================================================
   Diagramm
   ================================================ */
document.getElementById('btnConfirmChart').onclick = function() {
  var sel = document.getElementById('topicSelect');
  var selected = [];
  for (var i = 0; i < sel.options.length; i++) {
    if (sel.options[i].selected) {
      selected.push(sel.options[i].value);
    }
  }
  if (selected.length === 0) { return; }
  var name = document.getElementById('chartName').value || 'Multi-Topic Diagramm';
  var chart_id = 'chart_' + Date.now();
  socket.emit('add_topics', {chart_id: chart_id, topics: selected, name: name});
  closeModal();
};

socket.on('init_chart', function(d) {
  try { createChart(d.chart_id, d.datasets, d.name); } catch(e) {}
});

socket.on('remove_chart', function(d) {
  if (charts[d.chart_id]) {
    charts[d.chart_id].destroy();
    var el = document.getElementById(d.chart_id);
    if (el) { el.parentNode.removeChild(el); }
    delete charts[d.chart_id];
  }
});

socket.on('mqtt_update', function(d) {
  for (var cid in charts) {
    if (!Object.prototype.hasOwnProperty.call(charts, cid)) { continue; }
    var ds_list = charts[cid].data.datasets;
    for (var i = 0; i < ds_list.length; i++) {
      if (ds_list[i].label === d.topic) {
        ds_list[i].originalData.push({t: d.timestamp, y: d.value});
      }
    }
  }
  scheduleFilter();
});

/* scheduleFilter: Debounce – filterAllCharts wird frühestens 500 ms nach
   dem letzten Aufruf ausgeführt, um Burst-Updates abzufangen */
function scheduleFilter() {
  if (filterTimer !== null) {
    clearTimeout(filterTimer);
  }
  filterTimer = setTimeout(function() {
    filterTimer = null;
    filterAllCharts();
  }, 500);
}

/* filterAllCharts: filtert und trimmt originalData in einem Durchgang */
function filterAllCharts() {
  /* moment() korrekt auf iOS 9 Safari - kein new Date() mit Strings */
  var cutoffMs = moment().valueOf() - selectedRange * 3600000;
  /* Trim-Grenze: etwas großzügiger als das Anzeigefenster */
  var trimMs   = moment().valueOf() - (selectedRange * 3600000 * 1.1);
  for (var cid in charts) {
    if (!Object.prototype.hasOwnProperty.call(charts, cid)) { continue; }
    var chart = charts[cid];
    var ds_list = chart.data.datasets;
    for (var i = 0; i < ds_list.length; i++) {
      var orig = ds_list[i].originalData;
      /* originalData trimmen: Punkte die deutlich ausserhalb des Fensters
         liegen dauerhaft entfernen, damit das Array nicht unbegrenzt waechst */
      var trimmed = [];
      for (var k = 0; k < orig.length; k++) {
        if (moment(orig[k].t).valueOf() >= trimMs) {
          trimmed.push(orig[k]);
        }
      }
      ds_list[i].originalData = trimmed;
      /* Anzeigefilter anwenden */
      var filtered = [];
      for (var j = 0; j < trimmed.length; j++) {
        if (moment(trimmed[j].t).valueOf() >= cutoffMs) {
          filtered.push(trimmed[j]);
        }
      }
      ds_list[i].data = filtered;
    }
    chart.update();
  }
}

function createChart(chart_id, datasets, name) {
  if (charts[chart_id]) { return; }

  var div = document.createElement('div');
  div.className = 'chart';
  div.id = chart_id;

  var header = document.createElement('div');
  header.className = 'chart-header';

  var title = document.createElement('div');
  title.innerHTML = name;

  var btn = document.createElement('button');
  btn.innerHTML = 'X';
  btn.className = 'remove-btn';
  (function(cid) {
    btn.onclick = function() { socket.emit('remove_chart', {chart_id: cid}); };
  }(chart_id));

  header.appendChild(title);
  header.appendChild(btn);
  div.appendChild(header);

  var canvas = document.createElement('canvas');
  div.appendChild(canvas);
  document.getElementById('charts').appendChild(div);

  var ds_arr = [];
  for (var i = 0; i < datasets.length; i++) {
    var ds = datasets[i];
    /* Chart.js 2.x time scale expects {t, y} */
    var orig = [];
    for (var j = 0; j < ds.data.length; j++) {
      orig.push({t: ds.data[j].x, y: ds.data[j].y});
    }
    ds_arr.push({
      label:           ds.topic,
      data:            [],
      originalData:    orig,
      borderColor:     ds.color,
      backgroundColor: 'transparent',
      fill:            false,
      pointRadius:     2
    });
  }

  charts[chart_id] = new Chart(canvas, {
    type: 'line',
    data: {datasets: ds_arr},
    options: {
      animation: false,
      responsive: true,
      scales: {
        xAxes: [{
          type: 'time',
          time: {
            parser:         'YYYY-MM-DDTHH:mm:ss',
            unit:           'minute',
            tooltipFormat:  'HH:mm',
            displayFormats: {minute: 'HH:mm', hour: 'HH:mm'}
          }
        }],
        yAxes: [{
          ticks: { beginAtZero: false }
        }]
      }
    }
  });

  filterAllCharts();   /* direkt aufrufen beim Anlegen (kein Debounce noetig) */
}

/* ================================================
   Schaltflaeche hinzufuegen
   ================================================ */
document.getElementById('btnConfirmButton').onclick = function() {
  var label = document.getElementById('btnLabel').value.trim();
  if (!label) { alert('Bitte eine Bezeichnung eingeben.'); return; }

  var topic      = document.getElementById('btnTopic').value;
  if (!topic) { alert('Bitte ein Topic ausw\u00e4hlen.'); return; }

  var deviceType = document.getElementById('btnDeviceType').value;
  var button_id  = 'btn_' + Date.now();
  var isLampe    = (deviceType === 'lampe' || deviceType === 'rollladen');
  var lampMode   = isLampe ? currentLampMode : 'schalter';

  if (lampMode === 'slider') {
    socket.emit('add_button', {
      button_id:   button_id,
      topic:       topic,
      label:       label,
      device_type: deviceType,
      lamp_mode:   'slider',
      slider_min:  parseFloat(document.getElementById('sliderMin').value)  || 0,
      slider_max:  parseFloat(document.getElementById('sliderMax').value)  || 255,
      slider_step: parseFloat(document.getElementById('sliderStep').value) || 1,
    });
  } else {
    socket.emit('add_button', {
      button_id:   button_id,
      topic:       topic,
      label:       label,
      device_type: deviceType,
      lamp_mode:   'schalter',
      payload_on:  document.getElementById('btnPayloadOn').value,
      payload_off: document.getElementById('btnPayloadOff').value,
    });
  }
  closeModal();
};

socket.on('init_button', function(d) {
  try { createButton(d); } catch(e) {}
});

socket.on('button_state', function(d) {
  var el = document.getElementById(d.button_id);
  if (!el) { return; }
  el.className = el.className.replace(/state-\S+/g, '').trim();
  el.className += ' ' + (d.active ? 'state-active' : 'state-inactive');

  /* Slider-Wert aktualisieren */
  if (typeof d.slider_value !== 'undefined') {
    var rangeEl = document.getElementById(d.button_id + '_range');
    var valEl   = document.getElementById(d.button_id + '_val');
    if (rangeEl) { rangeEl.value = d.slider_value; }
    if (valEl)   { valEl.innerHTML = Math.round(d.slider_value); }
  }
});

socket.on('remove_button', function(d) {
  var el = document.getElementById(d.button_id);
  if (el) { el.parentNode.removeChild(el); }
});

/* createButton erwartet ein Konfig-Objekt wie vom Server */
function createButton(d) {
  if (document.getElementById(d.button_id)) { return; }

  var icon       = DEVICE_ICONS[d.device_type] || '\uD83D\uDD18';
  var isSlider   = (d.lamp_mode === 'slider');
  var isDisplay  = (d.widget_type === 'display');
  var stateClass = d.active ? 'state-active' : 'state-inactive';
  var extraClass = (!isSlider && !isDisplay) ? ' is-toggle' : '';

  var div = document.createElement('div');
  div.className = 'btn-widget ' + stateClass + extraClass;
  div.id = d.button_id;

  /* Losch-Button */
  var delBtn = document.createElement('button');
  delBtn.className = 'btn-del';
  delBtn.innerHTML = 'X';
  (function(bid) {
    delBtn.onclick = function(e) {
      e.stopPropagation();
      socket.emit('remove_button', {button_id: bid});
    };
  }(d.button_id));

  /* Icon */
  var iconEl = document.createElement('span');
  iconEl.className = 'btn-icon';
  iconEl.innerHTML = icon;

  /* Bezeichnung */
  var labelEl = document.createElement('div');
  labelEl.className = 'btn-label';
  labelEl.innerHTML = d.label;

  div.appendChild(delBtn);
  div.appendChild(iconEl);
  div.appendChild(labelEl);

  if (isSlider) {
    /* --- Slider-Widget --- */
    var sliderWrap = document.createElement('div');
    sliderWrap.className = 'btn-slider-wrap';

    var rangeEl = document.createElement('input');
    rangeEl.type      = 'range';
    rangeEl.className = 'btn-range';
    rangeEl.id        = d.button_id + '_range';
    rangeEl.min       = String(d.slider_min);
    rangeEl.max       = String(d.slider_max);
    rangeEl.step      = String(d.slider_step);
    rangeEl.value     = String(typeof d.slider_value !== 'undefined'
                                ? d.slider_value : d.slider_min);

    var valEl = document.createElement('div');
    valEl.className = 'btn-slider-val';
    valEl.id        = d.button_id + '_val';
    valEl.innerHTML = Math.round(rangeEl.value);

    /* Live-Anzeige */
    rangeEl.oninput = function() {
      valEl.innerHTML = Math.round(rangeEl.value);
    };

    /* Senden beim Loslassen */
    (function(bid, rEl, vEl) {
      function onEnd() {
        socket.emit('slider_change', {
          button_id: bid,
          value: parseFloat(rEl.value)
        });
      }
      rEl.onchange  = onEnd;  /* iOS Safari */
      rEl.onmouseup = onEnd;
      rEl.ontouchend = onEnd;
    }(d.button_id, rangeEl, valEl));

    /* Klick auf Widget selbst nicht weiterleiten */
    div.onclick = function(e) { e.stopPropagation(); };

    sliderWrap.appendChild(rangeEl);
    sliderWrap.appendChild(valEl);
    div.appendChild(sliderWrap);

  } else if (!isDisplay) {
    /* --- Toggle-Schaltflaeche --- */
    (function(bid) {
      div.onclick = function() {
        socket.emit('toggle_button', {button_id: bid});
      };
    }(d.button_id));
  }

  document.getElementById('buttons').appendChild(div);
}
</script>
</body>
</html>
"""

@app.route("/")
def index():
    return render_template_string(HTML)

if __name__ == "__main__":
    socketio.run(app, host="0.0.0.0", port=5001, allow_unsafe_werkzeug=True)