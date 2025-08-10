import time
from .wsclient import (
    start_websocket,
    close_websocket,
    is_socket_open,
    subscribe_ticker,
    unsubscribe_ticker,
)
from collections import defaultdict
from queue import Queue, Empty


class Connect:
    def __init__(self, client_id, client_secret, redirect_uri, base_url):
        self.client_id = client_id
        self.client_secret = client_secret
        self.redirect_uri = redirect_uri
        self.base_url = base_url
        self.access_token = None
        self.instrument_token = None
        self.exchange_code = None
        self.tick_queues = defaultdict(Queue)


    def set_access_token(self, token):
        self.access_token = token

    def run_socket(self):
        """
        Starts the shared WebSocket if not already running.
        This will call wsclient.start_websocket(), which manages a global connection.
        """
        start_websocket(self.client_id, self.access_token, self.base_url)

        # Wait until connected
        for _ in range(10):
            if is_socket_open():
                time.sleep(0.5)  # brief buffer
                return True
            time.sleep(0.5)

        print("❌ WebSocket failed to connect.")
        return False

    def subscribe_detailed_marketdata(self, instrument_info):
        """
        Subscribe to live detailed market data for this token.
        instrument_info = {
            "exchangeCode": int,
            "instrumentToken": int
        }
        """
        self.instrument_token = instrument_info["instrumentToken"]
        self.exchange_code = instrument_info["exchangeCode"]

        subscribe_ticker(
            self.exchange_code,
            self.instrument_token,
            callback=self._on_tick_received
        )

    def unsubscribe_detailed_marketdata(self):
        """Unsubscribe from this token's live feed"""
        if self.instrument_token and self.exchange_code:
            unsubscribe_ticker(self.exchange_code, self.instrument_token)


    def _on_tick_received(self, data):
        print("[Connect] Tick received:", data)

        # Generate the key used to identify the instrument's tick queue
        key = f"{int(data['instrument_token'])}_{int(data['exchange_code'])}"

        # Push tick into the correct queue
        if key not in self.tick_queues:
            self.tick_queues[key] = Queue()

        self.tick_queues[key].put(data)

    
    def read_detailed_marketdata(self, ticker_key, timeout=10):
        

        q = self.tick_queues.get(ticker_key)
        
        if not q:
            print(f"[read_detailed_marketdata] No queue found for key {ticker_key}")
            return None
        print(f"[DEBUG] Queue size for {ticker_key} = {q.qsize()}")

        try:
            return q.get(timeout=timeout)
        except Empty:
            print(f"[read_detailed_marketdata] No tick received for {ticker_key} in {timeout}s")
            return None



    def close_socket(self):
        """Manually close the shared WebSocket (not recommended mid-run)"""
        print("🛑 Attempting to close shared WebSocket...")
        close_websocket()


#------------------------------------------------
#For testing
#------------------------------------------------
#
#
# if __name__ == "__main__":
#     client_id = "*******-TEST"
#     client_secret = "****************BLTBYJn10gYLYIWJqpOcn9zEYI96SJRzZ1"
#     redirect_url = "http://127.0.0.1:*****"
#     base_url = "https://***********.in"
#     conn = Connect(client_id, client_secret, redirect_url, base_url)
#     access_token = conn.get_access_token()
#
#     ##Run api
#     # payload={
#     #     "client_id": "***********"
#     # }
#     # res = conn.fetch_profile(payload)
#     # print(res)
#
#     ##Run Socket
#
#     conn.run_socket("marketdata", {
#         'exchangeCode': 1,
#         'instrumentToken': 3045
#     })

