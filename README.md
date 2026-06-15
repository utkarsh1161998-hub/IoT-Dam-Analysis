import json
import time
import random
import logging
from datetime import datetime
import paho.mqtt.client as mqtt
import numpy as np

# Configure Logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# --- CONFIGURATION CONSTANTS ---
MQTT_BROKER = "192.168.1.50"  # Control room local broker IP
MQTT_PORT = 1883
MQTT_TOPIC_TELEMETRY = "dam/edge/node_01/telemetry"
MQTT_TOPIC_ALERTS = "dam/edge/node_01/alerts"

# Statistical baselines derived from historical HST model profiles
# Format: (mean_expected_value, standard_deviation)
BASELINE_PORE_PRESSURE = (45.2, 2.1)   # kPa
BASELINE_TURBIDITY = (2.5, 0.4)        # NTU

def connect_mqtt():
    """Initializes and connects the MQTT client."""
    client = mqtt.Client(client_id="Dam_Edge_Gateway_01")
    try:
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=60)
        logging.info("Successfully connected to Central MQTT Broker.")
        return client
    except Exception as e:
        logging.error(f"MQTT Connection failed: {e}. Running in offline edge-storage mode.")
        return None

def read_hardware_registers():
    """
    Simulates reading raw industrial data from localized Modbus RTU / RS485 registers.
    In a real deployment, replace this with pymodbus or serial interface reads.
    """
    # Simulate a nominal state with occasional simulated micro-anomalies
    reservoir_level = round(random.uniform(115.0, 122.5), 2)  # Meters above sea level
    
    # Induce a structural flaw simulation 5% of the time for script demonstration
    if random.random() > 0.95:
        pore_pressure = round(random.uniform(52.0, 58.0), 2)  # Spiking pressure
        seepage_turbidity = round(random.uniform(4.0, 6.5), 2) # Clouding water
    else:
        pore_pressure = round(random.uniform(43.0, 47.5), 2)
        seepage_turbidity = round(random.uniform(2.1, 2.9), 2)
        
    return {
        "timestamp": datetime.utcnow().isoformat(),
        "reservoir_level_m": reservoir_level,
        "pore_pressure_kpa": pore_pressure,
        "seepage_turbidity_ntu": seepage_turbidity
    }

def analyze_edge_anomalies(data):
    """
    Applies Real-Time Outlier Detection against historical HST variance standards.
    Flags data if values deviate by more than 3 standard deviations (99.7% confidence).
    """
    alerts = []
    
    # 1. Pore Pressure Analysis
    pp_mean, pp_std = BASELINE_PORE_PRESSURE
    pp_z_score = (data["pore_pressure_kpa"] - pp_mean) / pp_std
    if abs(pp_z_score) > 3.0:
        alerts.append({
            "param": "pore_pressure_kpa",
            "severity": "CRITICAL",
            "message": f"Pore pressure anomaly detected (Z-Score: {pp_z_score:.2f}). Potential structural loading or piping failure."
        })
        
    # 2. Turbidity Seepage Analysis
    turb_mean, turb_std = BASELINE_TURBIDITY
    turb_z_score = (data["seepage_turbidity_ntu"] - turb_mean) / turb_std
    if turb_z_score > 3.0:
        alerts.append({
            "param": "seepage_turbidity_ntu",
            "severity": "CRITICAL",
            "message": f"High erosion turbidity detected (Z-Score: {turb_z_score:.2f}). Internal sediment piping suspected."
        })
        
    # 3. Water Level Absolute Threshold Safeguard
    if data["reservoir_level_m"] > 122.0:
        alerts.append({
            "param": "reservoir_level_m",
            "severity": "WARNING",
            "message": f"Reservoir level at structural spillway capacity: {data['reservoir_level_m']}m."
        })
        
    return alerts

def main():
    mqtt_client = connect_mqtt()
    if mqtt_client:
        mqtt_client.loop_start()

    logging.info("Dam Edge Health Analytics Engine successfully started.")
    
    try:
        while True:
            # 1. Gather industrial sensory array telemetry
            sensor_payload = read_hardware_registers()
            
            # 2. Perform localized statistical anomaly screening
            detected_alerts = analyze_edge_anomalies(sensor_payload)
            
            # 3. Formulate output and dispatch streams
            payload_string = json.dumps(sensor_payload)
            logging.info(f"Telemetry Readout: Level={sensor_payload['reservoir_level_m']}m, Pressure={sensor_payload['pore_pressure_kpa']}kPa")
            
            if mqtt_client and mqtt_client.is_connected():
                # Publish normal telemetry data packet
                mqtt_client.publish(MQTT_TOPIC_TELEMETRY, payload_string, qos=1)
                
                # If anomalies pass filtering criteria, elevate network priority immediately
                for alert in detected_alerts:
                    alert_payload = json.dumps({**sensor_payload, **alert})
                    mqtt_client.publish(MQTT_TOPIC_ALERTS, alert_payload, qos=2) # QoS 2 guarantees delivery
                    logging.warning(f"ALERT TRIGGERED [{alert['severity']}]: {alert['message']}")
            else:
                # Local fallback logging if physical field lines are severed
                if detected_alerts:
                    print(f"--- EDGE OVERRIDE CRITICAL ALERTS (LOCAL STORAGE) ---")
                    for alert in detected_alerts:
                        logging.critical(f"LOCAL ONLY: {alert['message']}")
            
            # Set polling cycle interval (e.g., sample once every 5 seconds for simulation)
            time.sleep(5)
            
    except KeyboardInterrupt:
        logging.info("Monitoring terminated manually by supervisor terminal.")
    finally:
        if mqtt_client:
            mqtt_client.loop_stop()
            mqtt_client.disconnect()

if __name__ == "__main__":
    main()
