#!/usr/bin/env python3
"""
start_viewer.py — Launch pottery viewer with server

Starts the backend server and opens the HTML viewer in the browser.
"""

import subprocess
import threading
import time
import webbrowser
from pathlib import Path

def start_server():
    """Start the pot server"""
    server_script = Path(__file__).parent / 'pot_server.py'
    subprocess.run(['python3', str(server_script)])

def main():
    print("🏺 Starting Pottery Viewer")
    print("=" * 40)
    print("1. Starting backend server...")

    # Start server in background thread
    server_thread = threading.Thread(target=start_server, daemon=True)
    server_thread.start()

    # Wait a moment for server to start
    time.sleep(2)

    print("2. Opening viewer in browser...")
    webbrowser.open('http://localhost:8888/viewer')

    print("\n✓ Pottery viewer is ready!")
    print("- Use the web interface to browse pottery")
    print("- Fix Pot/Bad Pot buttons will update the manifest")
    print("- Press Ctrl+C to stop the server")
    print()

    try:
        # Keep main thread alive
        server_thread.join()
    except KeyboardInterrupt:
        print("\n🛑 Shutting down pottery viewer")

if __name__ == '__main__':
    main()