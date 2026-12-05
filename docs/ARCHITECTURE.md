# StreamBridge Architecture

StreamBridge applies **Hexagonal Architecture (Ports & Adapters)** across 10 backend TypeScript workspaces:

```
apps/fabric-api & apps/fabric-chaos
   └── @streambridge/client
          └── @streambridge/fabric-services
                 ├── @streambridge/kinesis-engine      ──► ports, core
                 ├── @streambridge/eventbridge-engine  ──► ports, core
                 ├── @streambridge/pipe-engine         ──► kinesis-engine, eventbridge-engine, ports, core
                 └── @streambridge/ports               ──► core
```
