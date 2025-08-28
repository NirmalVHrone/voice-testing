import http.server
import socketserver
import webbrowser
import os
from urllib.parse import urlparse

# Configuration
PORT = 8002
HOST = "localhost"
FILE_TO_OPEN = "push-to-talk.html"

# Create the server
handler = http.server.SimpleHTTPRequestHandler
httpd = socketserver.TCPServer((HOST, PORT), handler)

# Print startup message
full_url = f"http://{HOST}:{PORT}/{FILE_TO_OPEN}"
print(f"Starting server at {full_url}")

# Open the browser
webbrowser.open(full_url)

# Start the server
try:
    print("Server running... Press Ctrl+C to stop")
    httpd.serve_forever()
except KeyboardInterrupt:
    print("\nServer stopped")
    httpd.server_close()
