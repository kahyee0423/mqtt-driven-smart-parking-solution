import json
import os
from datetime import datetime
import paho.mqtt.client as mqtt
from fastapi import FastAPI
from contextlib import asynccontextmanager

MQTT_BROKER = "localhost"
MQTT_PORT = 1883
TOPIC_REQUEST = "parking/request"
TOPIC_RESPONSE = "parking/response"
DATA_FILE = "parking_data.json"

class Car:
    def __init__(self, plate, vehicle_type,entry_time=None):
        self.plate = plate
        self.vehicle_type = vehicle_type
        if entry_time:
            self.entry_time = entry_time
        else:
            self.entry_time = datetime.now()

class ParkingLot:
    def __init__(self, capacity=10):
        self.capacity = capacity
        self.spots = [None] * capacity
        self.total_revenue = 0.0  
        self.duration_stats = {
            "short": 0,
            "medium": 0,
            "long": 0
        }
        self.vip_plates = []
        self.load_data()
    
    def save_data(self):
        spots_data = []
        for car in self.spots:
            if car is None:
                spots_data.append(None)
            else:
                spots_data.append({
                    "plate": car.plate,
                    "vehicle_type": car.vehicle_type,
                    "entry_time": car.entry_time.isoformat() 
                })
        
        data_to_save = {
            "revenue": self.total_revenue,
            "duration_stats": self.duration_stats,
            "vip_plates": self.vip_plates,
            "spots": spots_data
        }
        
        try:
            with open(DATA_FILE, "w") as f:
                json.dump(data_to_save, f, indent=4)
            print("[SYSTEM] Data saved.")
        except Exception as e:
            print(f"[ERROR] Could not save data: {e}")

    def load_data(self):
        if not os.path.exists(DATA_FILE):
            return 

        try:
            with open(DATA_FILE, "r") as f:
                data = json.load(f)

            if isinstance(data, list):
                loaded_list = data
                self.total_revenue = 0.0
            else:
                self.total_revenue = data.get("revenue", 0.0)
                self.duration_stats = data.get("duration_stats", {"short":0, "medium":0, "long":0})
                raw_vips = data.get("vip_plates", [])
                self.vip_plates = list(set(raw_vips))
                loaded_list = data.get("spots", [])
        
            for index, item in enumerate(loaded_list):
                if index < self.capacity and item is not None:
                    t = datetime.fromisoformat(item["entry_time"])
                    self.spots[index] = Car(item["plate"], item["vehicle_type"], t)
            
            print(f"[SYSTEM] Data loaded. Current Revenue: RM{self.total_revenue:.2f}")
        except Exception as e:
            print(f"[ERROR] Corrupt save file, starting fresh. {e}")

    def register_vip(self, plate):
        clean_plate = plate.upper().strip()
        if plate not in self.vip_plates:
            self.vip_plates.append(plate)
            self.save_data()
            print(f"[VIP] Added {plate} to VIP list.")
            return True, f"Car {plate} registered as VIP"
        return False, f"Car {plate} is already VIP"
    
    def delete_vip(self, plate):
        if plate in self.vip_plates:
            self.vip_plates.remove(plate)
            self.save_data()
            print(f"[VIP] Removed {plate} from VIP list.")
            return True, f"Car {plate} removed from VIP"
        return False, f"Car {plate} not found in VIP list"

    def enter_car(self, plate, vehicle_type, is_vip=False):
        if self.is_plate_inside(plate):
            return None, "Car already inside"
        
        if plate in self.vip_plates:
            is_vip = True
            print(f"[INFO] {plate} recognized as VIP.")

        try:
            for i, spot in enumerate(self.spots):
                if spot is None:
                    if i < 2 and not is_vip:
                        continue 

                    self.spots[i] = Car(plate, vehicle_type)
                    self.save_data()
                    print(f"[ENTER] {plate} at Spot {i} (VIP: {is_vip})")
                    return i, None
            
            return None, "Parking Lot Full (or restricted to VIP only)"
        except ValueError:
            return None, "Error"

    def exit_car(self, spot_index):
        if 0 <= spot_index < self.capacity and self.spots[spot_index]:
            car = self.spots[spot_index]
            duration = datetime.now() - car.entry_time

            hours = duration.total_seconds() / 3600
            if hours < 1:
                self.duration_stats["short"] += 1
            elif 1 <= hours < 3:
                self.duration_stats["medium"] += 1
            else:
                self.duration_stats["long"] += 1

            rate = 1.0 if car.vehicle_type.lower() == "car" else 0.5
            fee = round(hours * rate, 2)

            self.total_revenue += fee 

            print(f"[EXIT] {car.plate} from Spot {spot_index}. Fee = RM {fee:.2f}")
            self.spots[spot_index] = None
            self.save_data()
            return fee, car.plate, self.duration_stats

        return None
    
    def is_plate_inside(self, plate):
        return any(car and car.plate == plate for car in self.spots)
    
    def find_spot_by_plate(self, plate_to_find):
        for index, car in enumerate(self.spots):
            if car is not None and car.plate == plate_to_find:
                return index
        return None
    
    def status(self):
        result = []
        for i, car in enumerate(self.spots):
            if car:
                result.append({
                    "spot": i,
                    "occupied": True,
                    "plate": car.plate,
                    "vehicle_type": car.vehicle_type,
                    "entry_time": car.entry_time.isoformat()
                })
            else:
                result.append({
                    "spot": i,
                    "occupied": False
                })
        return result


parking_lot = ParkingLot()


# Subclass MQTT Client to implement new callback API version
class MQTTClient(mqtt.Client):
    def __init__(self, *args, **kwargs):
        # specify protocol explicitly
        super().__init__(protocol=mqtt.MQTTv311, *args, **kwargs)

    def on_message(self, client, userdata, msg):
        try:
            # Decode payload to string
            payload_str = msg.payload.decode('utf-8')

            # Check if payload is empty before parsing
            if not payload_str or payload_str.strip() == "":
                # Ignore empty messages silently
                return 

            # 3. Parse JSON
            data = json.loads(payload_str)
            action = data.get("action")
            response = {}

            def get_full_state():
                vips = parking_lot.vip_plates
                clean_unique_vips = sorted(list(set(vips)))
                return {
                    "revenue": round(parking_lot.total_revenue, 2),
                    "spots": parking_lot.status(),
                    "duration_stats": parking_lot.duration_stats,
                    "vip_list": clean_unique_vips
                }
            
            if action == "delete_vip":
                plate = data.get("plate")
                if plate:
                    success, msg_text = parking_lot.delete_vip(plate)
                    response = {
                        "status": "success" if success else "error",
                        "message": msg_text,
                        "event": "vip_deleted",
                        **get_full_state() 
                    }
                else:
                    response = {"status": "error", "message": "No plate provided"}
            
            elif action == "register_vip":
                plate = data.get("plate")
                if plate:
                    success, msg_text = parking_lot.register_vip(plate)
                    response = {
                        "status": "success" if success else "error",
                        "message": msg_text,
                        "event": "vip_registered",
                        "plate": plate,
                        **get_full_state()
                    }
                else:
                    response = {"status": "error", "message": "No plate provided"}

            elif action == "enter":
                plate = data.get("plate")

                if not plate:
                    response = {"status": "error", "message": "Missing plate number"}
                else:
                    v_type = data.get("vehicle_type", "car")
                    is_vip = data.get("is_vip", False) 
                    
                    spot, error = parking_lot.enter_car(plate, v_type, is_vip)

                    if error:
                        response = {"status": "error", "message": error}
                    else:
                        response = {
                            "status": "success",
                            "event": "enter",
                            "plate": plate,
                            "spot": spot,
                            "vehicle_type": v_type,
                            **get_full_state()
                        }

            elif action == "exit":
                if data.get("spot") is None:
                    response = {
                        "status": "error",
                        "message": "Missing spot number"
                    }
                else:
                    spot = int(data.get("spot"))
                    result = parking_lot.exit_car(spot)

                    if result is None:
                        response = {
                            "status": "error",
                            "message": "Spot empty or invalid"
                        }
                    else:
                        fee, plate, stats = result

                        response = {
                            "status": "success",
                            "event": "exit",
                            "plate": plate,
                            "spot": spot,
                            "fee": f"RM{fee:.2f}",
                            "raw_fee": fee,
                            **get_full_state()
                        }

            elif action == "exit_plate":
                plate_input = data.get("plate")
                spot_index = parking_lot.find_spot_by_plate(plate_input)

                if spot_index is None:
                    response = {
                        "status": "error",
                        "message": f"Car {plate_input} not found"
                    }
                else:
                    result = parking_lot.exit_car(spot_index)
                    
                    if result is None:
                        response = {"status": "error", "message": "Error processing exit"}
                    else:
                        fee, plate, stats = result
                        response = {
                            "status": "success",
                            "event": "exit",
                            "plate": plate,
                            "spot": spot_index,
                            "fee": f"RM{fee:.2f}",
                            "raw_fee": fee,
                            **get_full_state()
                        }

            elif action == "status":
                response = {
                    "status": "success",
                    "capacity": parking_lot.capacity,
                    **get_full_state()
                }

            else:
                response = {"status": "error", "message": "Invalid action"}

            # Publish response back to Node-RED
            client.publish(TOPIC_RESPONSE, json.dumps(response))

        except json.JSONDecodeError:
            print(f"Invalid JSON received: {msg.payload}")
        except Exception as e:
            print(f"System Error: {str(e)}")
            client.publish(TOPIC_RESPONSE, json.dumps({"status": "error", "message": str(e)}))


mqtt_client = MQTTClient()

@asynccontextmanager
async def lifespan(app: FastAPI):
    print("Starting MQTT client")
    mqtt_client.connect(MQTT_BROKER, MQTT_PORT)
    mqtt_client.subscribe(TOPIC_REQUEST)
    mqtt_client.loop_start()
    yield
    print("Shutting down MQTT client")
    mqtt_client.loop_stop()
    mqtt_client.disconnect()


app = FastAPI(lifespan=lifespan)


@app.get("/")
def home():
    return {"msg": "MQTT Parking System running"}