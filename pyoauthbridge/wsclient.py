import websocket
import threading
import struct
import json
from datetime import datetime
import time


# --- Shared WebSocket Variables ---
websock = None
websock_open = False
websock_lock = threading.Lock()

# Track current live subscriptions to avoid duplicate sends
active_subscriptions = set()  # e.g., { "123456_1", "987654_2" }
subscribed_callbacks = {}     # e.g., { "123456_1": callback_fn }
# Map: "exchange_token_key" => callback function


# --- WebSocket Event Handlers ---

def on_open(ws):
    global websock_open
    websock_open = True
    print("🟢 WebSocket connected.")

    # Start heartbeat thread
    def heartbeat():
        global websock_open
        while websock_open:
            try:
                ws.send("ping") # Confirmed format per Tradelab docs
                print(f"💓 Sent heartbeat | websock_open={websock_open}") 
                time.sleep(10)
            except Exception as e:
                print("⚠️ Heartbeat error:", e)
                websock_open = False  # Mark connection as broken  
                break  # Stop heartbeat loop
                
    threading.Thread(target=heartbeat, daemon=True).start()

    # ✅ Re-subscribe to all tickers after reconnect
    def re_subscribe_all():
        print("🔄 Re-subscribing to active tickers after reconnect...")
        time.sleep(2)  # 🔁 Debounce before starting re-subscriptions

        for key in list(active_subscriptions):  # keys are token_exchange
            try:
                token, exchange_code = map(int, key.split("_"))
                subscribe_ticker(exchange_code, token, subscribed_callbacks.get(key))
                print(f"✅ Re-subscribed to {key} after reconnect.")
                time.sleep(0.1)  # 🔁 Small delay between subscriptions
            except Exception as e:
                print(f"❌ Failed to re-subscribe to {key} after reconnect:", e)
    time.sleep(1)
    threading.Thread(target=re_subscribe_all, daemon=True).start()


def on_close(ws, close_status_code, close_msg):
    global websock_open
    websock_open = False
    print("🔴 WebSocket closed.")

    # Attempt to reconnect after delay
    def reconnect():
        print("🔄 Attempting to reconnect WebSocket in 5 seconds...")
        time.sleep(5)
        try:
            from backend.ws_recorder import shared_conn  # ✅ Safe import inside thread
            shared_conn.run_socket()
        except Exception as e:
            print("❌ Reconnection failed:", e)

    threading.Thread(target=reconnect, daemon=True).start()

def on_error(ws, error):
    print("❌ WebSocket error:", error)


def on_message(ws, message):
    print("🟡 on_message() triggered. Raw length:", len(message))
    print("[on_message] HEX:", message.hex())
    print("[on_message] Received message")

    mode = struct.unpack(">b", message[0:1])[0]

    print(f"[on_message] mode = {mode}")
    print(f"[on_message] raw message = {message}")
    print("[on_message] Subscribed callbacks keys:", list(subscribed_callbacks.keys()))
    
    if mode == 1:
        tick = decode_detailed_market_data(message)
        print("📨 Decoded tick:", tick)
        print("[decode] Message length:", len(message))
        print("📨 Raw tick received:", tick)

        key = f"{int(tick['instrument_token'])}_{int(tick['exchange_code'])}"

        # print(f"[on_message] Constructed key: '{key}'")
        # print(f"[on_message] Available callback keys: {list(subscribed_callbacks.keys())}")
        print(f"[on_message] Constructed key repr: {repr(key)}")
        print(f"[on_message] Available keys repr: {[repr(k) for k in subscribed_callbacks.keys()]}")

        print(f"[on_message] Constructed key = '{key}' from token = {tick['instrument_token']}, exchange = {tick['exchange_code']}")
        callback = subscribed_callbacks.get(key)
        print(f"[on_message] FULL subscribed_callbacks dict: {subscribed_callbacks}")


        if not callback:
            print(f"[on_message] No callback found for key: {key}")
        else:
            print(f"[on_message] Callback found for key: {key},invoking...")
            callback(tick)


# --- Decoding ---

def decode_detailed_market_data(packet_buffer):
    return {
        "mode": struct.unpack(">b", packet_buffer[0:1])[0],
        "exchange_code": struct.unpack(">b", packet_buffer[1:2])[0],
        "instrument_token": struct.unpack(">I", packet_buffer[2:6])[0],
        "last_traded_price": struct.unpack(">I", packet_buffer[6:10])[0] ,
        "last_traded_quantity": struct.unpack(">I", packet_buffer[14:18])[0],
        "timestamp": datetime.now().strftime("%d-%m-%Y %H:%M:%S")
    }

# --- Connection Logic ---

def connect(base_url, client_id, token):
    websocket.enableTrace(False)
    websocket_url = f"{base_url.replace('https://', 'wss://')}/ws/v1/feeds?login_id={client_id}&access_token={token}"
    print("Connecting to:", websocket_url)

    ws = websocket.WebSocketApp(
        websocket_url,
        on_open=on_open,
        on_close=on_close,
        on_error=on_error,
        on_message=on_message
    )
    return ws

def start_websocket(client_id, token, base_url):
    global websock
    with websock_lock:
        if websock is not None:
            print("🔄 WebSocket already running.")
            return

        ws = connect(base_url, client_id, token)

        websock = ws
        thread = threading.Thread(target=ws.run_forever, daemon=True)
        thread.start()

# --- Status ---

def is_socket_open():
    global websock_open
    return websock_open

def close_websocket():
    global websock
    if websock:
        try:
            websock.close()
            print("🛑 WebSocket closed by client.")
        except Exception as e:
            print("❌ Error while closing WebSocket:", e)
        websock = None

# --- Subscriptions ---

def subscribe_ticker(exchange_code, token, callback=None):
    
    global websock, active_subscriptions

    retries = 5
    while retries > 0:
        if not websock or not websock_open:
            print(f"⚠️ WebSocket not connected. Retry in 1s... ({6 - retries}/5)")
            time.sleep(1)
            retries -= 1
        else:
            break

    if not websock or not websock_open:
        print("❌ WebSocket still not ready. Giving up subscription.")
        return False
    
    key = f"{int(token)}_{int(exchange_code)}"

    if key in active_subscriptions:
        print(f"🔁 Already subscribed to {key}")
        return True  # No need to re-subscribe
    
    subscribed_callbacks[key] = callback
    print(f"[subscribe_ticker] Registered {key}")
    
    sub_packet = {
        "a": "subscribe",
        "v": [[exchange_code, token]],  # ✅ Fix this
        "m": "marketdata"
    }

    print("📤 Sending subscribe packet:", json.dumps(sub_packet))

    try:
        websock.send(json.dumps(sub_packet))
        active_subscriptions.add(key)  # ✅ Mark as subscribed
        print(f"📩 Subscribed to token {token} on exchange {exchange_code}")
        return True
    except Exception as e:
        print(f"❌ Failed to subscribe to {key}:", e)
        return False


def unsubscribe_ticker(exchange_code, token):
    global websock, active_subscriptions

    if not websock or not websock_open:
        print("⚠️ WebSocket not connected. Cannot unsubscribe.")
        return
    
    key = f"{int(token)}_{int(exchange_code)}"
    subscribed_callbacks.pop(key, None)

    if key not in active_subscriptions:
        print(f"⛔ Not subscribed to {key}, skipping unsubscribe.")
        return

    unsub_packet = {
        "a": "unsubscribe",
        "v": [[exchange_code, token]],  # ✅ Fix this
        "m": "marketdata"
    }

    
    try:
        websock.send(json.dumps(unsub_packet))
        active_subscriptions.discard(key)  # ✅ Mark as unsubscribed
        print(f"📴 Unsubscribed token {token} from exchange {exchange_code}")
    except Exception as e:
        print(f"[ERROR] Failed to unsubscribe from {key}: {e}")
    

