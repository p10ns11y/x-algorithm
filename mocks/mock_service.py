#!/usr/bin/env python3
"""
Basic mock gRPC service that responds to any request with a generic response.
This allows the system to start up without real implementations of external services.
"""

import os
import grpc
from concurrent import futures
import time

class MockService:
    def __init__(self, service_name):
        self.service_name = service_name

    def __getattr__(self, name):
        # Return a mock method for any gRPC method call
        def mock_method(request, context):
            print(f"Mock {self.service_name}: Received {name} request: {request}")
            # Return a basic response - in real implementation this would be properly typed
            return {"status": "ok", "service": self.service_name, "method": name}
        return mock_method

def serve():
    service_name = os.getenv('SERVICE_NAME', 'mock')
    port = os.getenv('PORT', '50055')

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    mock_service = MockService(service_name)

    # In a real implementation, you'd add specific service bindings here
    # For now, we'll just start the server to allow connections

    server.add_insecure_port(f'[::]:{port}')
    server.start()
    print(f"Mock {service_name} service started on port {port}")

    try:
        while True:
            time.sleep(86400)  # Sleep for a day
    except KeyboardInterrupt:
        server.stop(0)

if __name__ == '__main__':
    serve()
