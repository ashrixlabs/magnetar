```mermaid
flowchart TB
    subgraph EDGE["Customer Environment"]
        C["Go Edge Connector"]
        FS["Filesystem / NAS"]
        FS --> C
    end

    subgraph CONTROL["Control Plane"]
        M["Go Management Plane"]
    end

    subgraph INGESTION["Ingestion Plane"]
        G["Go Ingestion Gateway"]
        S["Job Scheduler / Recovery"]
    end

    subgraph STORAGE["Storage Layer"]
        PG[("PostgreSQL")]
        OBJ[("MinIO / S3")]
        Q[("Qdrant")]
    end

    subgraph PROCESSING["Processing Layer"]
        W["Python Workers"]
        D["Docling"]
        E["FastEmbed"]
        W --> D --> E
    end

    C --> M
    C --> G
    G --> OBJ
    G --> PG
    S <--> PG
    W <--> PG
    W --> OBJ
    W --> Q
```