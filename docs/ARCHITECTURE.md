# V2 architecture

The Mac runs Airflow and can run Spark locally. CloudFormation starts a short-lived EC2 worker for approved cloud jobs. The worker reads source objects and writes Delta in a private S3 bucket. The Vercel deployment serves a versioned bundle of validated aggregates.

## Overall system

```mermaid
flowchart LR
    BTS["BTS monthly ZIP archive"] --> AF["Airflow on the Mac"]
    AF --> ST["Validate and stage changed sources"]
    ST --> EC2["Temporary EC2 Spark job"]
    EC2 <--> S3[("Private S3 Delta lakehouse")]
    EC2 --> OUT["Validated releases and run reports"]
    OUT --> PUB["Verify JSON and promote"]
    PUB --> V["Next.js dashboard on Vercel Hobby"]
    ST --> LOC["Local Spark and local Delta"]
    LOC --> PRE["Local release preview"]
```

## Medallion tables

```mermaid
flowchart TD
    RAW["Monthly source CSV"] --> B["Bronze flights and ingestion audit"]
    B --> S["Silver typed flights"]
    B --> Q["Quarantine and per-source quality"]
    S --> G["Gold reliability, causes, hours, airports and routes"]
    S --> R["Gold route hours and causes"]
    G --> X["Five core CSVs"]
    R --> X2["Two route detail CSVs"]
    X --> M["Release manifest and JSON aggregates"]
    X2 --> M["Release manifest and JSON aggregates"]
```

## Monthly refresh

```mermaid
flowchart TD
    F["Fingerprint each reporting month"] --> C{"Checksum differs or processing is incomplete?"}
    C -- No --> S["Keep the successful release"]
    C -- Yes --> P["Replace only those month partitions"]
    P --> V["Reconcile counts and build exports"]
    V --> N["Record successful table versions"]
    V -. Failure .-> T["Preserve the prior release and retry the affected months"]
```

## Airflow tasks

```mermaid
flowchart LR
    D["Discover and validate sources"] --> C{"Detect changes"}
    C -- Updated months or pending release --> P["Process or fetch prior output"]
    P --> V["Verify release assets"]
    V --> R["Deploy if approved"]
    R --> K["Cleanup"]
    C -- No changes or dry run --> K
    P -. Failure .-> K
    V -. Failure .-> K
    K --> A["Record outcome"]
```

## Persistent storage and temporary worker

```mermaid
flowchart TD
    L["Persistent CloudFormation stack"] --> B[("Private S3 Standard bucket")]
    B --> H["Raw files, Delta history and verified releases"]
    P["Approved run ID and candidate manifest"] --> W["Conditional writer lock"]
    W --> T["Temporary CloudFormation worker stack"]
    T --> E["One EC2 instance and encrypted gp3 volume"]
    E --> H
    E --> X["Worker terminates after processing or timeout"]
    X --> Y["Remove worker stack and release its lock"]
```

The persistent bucket has its own deletion protection. Routine cleanup targets the temporary stack and its writer lock. Release records retain source checksums and the versions of the validated tables. [Cloud execution runbook](AWS_RUNBOOK.md)
