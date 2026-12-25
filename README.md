# fabric-event-streams

This repository is designed to help you explore and learn about Microsoft Fabric Eventstream. It provides hands-on examples and resources. Whether you're new to Microsoft Fabric Eventstream or looking to deepen your understanding, you'll find valuable insights and tools here.

Fabric Eventstream is a streaming service in Fabric that enables users to ingest, process, and route data streams within Fabric using a no-code experience.

To learn more about Fabric Eventstream, visit [Microsoft Fabric event streams - overview]( https://learn.microsoft.com/fabric/real-time-intelligence/event-streams/overview)

## What's Inside

This repository is organized into different sections to help you navigate through various samples and resources easily.

### API Templates

This folder contains templates for defining Eventstream items in the API body, allowing users to create and manage Eventstream items within a Fabric workspace through the Fabric REST API.

### Use Case

This folder contains end to end examples of sending data to an eventstream.

### Custom Stream Connector

This folder contains a starter kit for building, testing locally and deploying Kafka Connect source connectors as Eventstream custom stream connectors, including a local environment that emulates the Eventstream runtime and instructions for AI coding agents. It also contains a complete example built with the kit: a connector that streams earthquakes from the public USGS event service. A sample Fabric partner workload shows how a workload can ship that connector: its item creates a custom stream connector with the package preloaded, and an eventstream, KQL database and Real-Time dashboard that use it.

### References

This folder contains supplementary materials and reference documents relevant to Microsoft Fabric Eventstream. Includes items such as the Certificate Authority (CA) list and other supporting documentation.