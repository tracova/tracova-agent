# Changelog

Versions follow [Semantic Versioning](https://semver.org). Below 1.0, a minor version may rename a setting or a metric; it is then listed under **Changed**.

## 0.1.0 (unreleased)

The first version.

- The server: CPU, memory, disks, network and load
- Its containers: CPU, memory, restarts and health
- Postgres, Redis and Kafka
- Health checks of private addresses
- `/metrics` pages of your applications, limited to the metrics you name
- What your containers write, when `LOGS=on`: level, message and trace, limited per container
