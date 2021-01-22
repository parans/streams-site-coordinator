# Parent project for the Vantage Streams Site Coordinator

Coordinates stream ingest workers and provides a facade to the customer site's cloud objects.  Reads Stream definitions and listens for Stream change requests from Main Coordinator and/or API service and defines work requests for Ingest Workers.  Accepts status updates from Ingest Workers and communicates with Streams State Service to persist them.

Project layout:
- common: code common to the project
- client: client API stubs
- service: the actual service
